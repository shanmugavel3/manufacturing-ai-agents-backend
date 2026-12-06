"""Quality Agent record store: two tables (records, outbox) holding JSON payloads.

Runs on SQLite (a file path) or PostgreSQL (a postgresql:// URL, the same database as the hub). On PostgreSQL the
tables live in their own ``quality`` schema, writers take one advisory lock (the same single-writer behaviour as
SQLite's BEGIN IMMEDIATE), and the few SQLite-only expressions in the queries are translated (see ``postgres_sql``).
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
import threading
import time

POSTGRES_PREFIXES = ("postgres://", "postgresql://", "postgresql+psycopg2://")
WRITE_LOCK = 7007_0001                       # pg_advisory_xact_lock key: one quality writer at a time
POOL_SIZE = 8

_JSON_NUMBER = re.compile(r"COALESCE\(json_extract\(\s*([\w.]+)\s*,\s*'\$\.(\w+)'\s*\)\s*,\s*(\d+)\s*\)")
_JSON_TEXT = re.compile(r"json_extract\(\s*([\w.]+)\s*,\s*'\$\.(\w+)'\s*\)")


def is_postgres(target):
    return isinstance(target, str) and target.strip().startswith(POSTGRES_PREFIXES)


def postgres_sql(sql):
    """Translate the store's SQLite statements: ? placeholders, json_extract, INSERT OR IGNORE.
    Text taken from JSON compares byte by byte (COLLATE "C"), the same as SQLite, whatever the database collation."""
    sql = sql.replace("%", "%%")
    sql = _JSON_NUMBER.sub(lambda m: f"COALESCE(({m[1]}::jsonb->>'{m[2]}')::bigint, {m[3]})", sql)
    sql = _JSON_TEXT.sub(lambda m: f"(({m[1]}::jsonb->>'{m[2]}') COLLATE \"C\")", sql)
    sql = sql.replace("?", "%s")
    if re.match(r"\s*INSERT OR IGNORE", sql, re.I):
        sql = re.sub(r"INSERT OR IGNORE", "INSERT", sql, count=1, flags=re.I).rstrip().rstrip(";") + " ON CONFLICT DO NOTHING"
    return sql


POSTGRES_SCHEMA = """
    CREATE SCHEMA IF NOT EXISTS quality;
    CREATE TABLE IF NOT EXISTS quality.records (
        kind TEXT COLLATE "C" NOT NULL, key TEXT COLLATE "C" NOT NULL, ts TEXT COLLATE "C" NOT NULL,
        payload TEXT NOT NULL, rowid BIGSERIAL, PRIMARY KEY (kind, key)
    );
    CREATE INDEX IF NOT EXISTS record_time ON quality.records(kind, ts);
    CREATE INDEX IF NOT EXISTS inspection_batch ON quality.records(((payload::jsonb->>'batch') COLLATE "C"))
        WHERE kind = 'lot';
    CREATE TABLE IF NOT EXISTS quality.outbox (
        id TEXT COLLATE "C" PRIMARY KEY, recipient TEXT COLLATE "C" NOT NULL, payload TEXT NOT NULL,
        created_at TEXT COLLATE "C" NOT NULL, delivered_at TEXT COLLATE "C"
    );
    CREATE INDEX IF NOT EXISTS pending_delivery ON quality.outbox(delivered_at, created_at);
    CREATE TABLE IF NOT EXISTS quality.store_version (id INT PRIMARY KEY, v BIGINT NOT NULL);
    INSERT INTO quality.store_version VALUES (1, 0) ON CONFLICT DO NOTHING;
"""


class _PostgresConnection:
    """The small part of the sqlite3 connection API the quality code uses: execute() returning a cursor whose rows
    work by column name and by position."""

    # Each query is a network round trip to the database server. A page that looks up many records of one kind one by
    # one (lots, assessments, batches...) would wait for hundreds of round trips, so after a few lookups of the same
    # kind, the whole kind is read once and later lookups are answered from memory.
    # Read transactions share that copy (``shared``) while the store version is unchanged; any write transaction bumps
    # the version, so the next read starts a fresh copy. Write transactions keep a private copy that Store.put updates.
    PRELOAD_AFTER = 2                  # write transactions; reads load a kind into the shared copy on first use
    NEVER_PRELOAD = {"audit", "delivery", "execution"}          # growing logs, read by their own queries
    WRITES = ("INSERT", "UPDATE", "DELETE")

    def __init__(self, connection, shared=None, seed=None, connect=None):
        self.connection = connection
        self._connect = connect          # reads: get a database connection only when a query is really needed
        self.lookups = {}
        self.kinds = shared if shared is not None else {}
        self.is_shared = shared is not None
        self.seed = seed or {}                                    # write transactions: copy kinds from here
        self.dirty = False

    def _preloaded(self, kind):
        """The whole kind as {key: (ts, payload)} once it has been looked up often enough in this transaction."""
        if kind not in self.kinds:
            if kind in self.seed:
                self.kinds[kind] = dict(self.seed[kind])
                return self.kinds[kind]
            self.lookups[kind] = self.lookups.get(kind, 0) + 1
            if kind in self.NEVER_PRELOAD or (not self.is_shared and self.lookups[kind] < self.PRELOAD_AFTER):
                return None
            self.kinds[kind] = {item["key"]: (item["ts"], item["payload"]) for item in
                                self.execute("SELECT key, ts, payload FROM records WHERE kind=?", (kind,))}
        return self.kinds[kind]

    def get_payload(self, kind, key):
        rows = self._preloaded(kind)
        if rows is not None:
            found = rows.get(key)
            return found[1] if found else None
        found = self.execute("SELECT payload FROM records WHERE kind=? AND key=?", (kind, key)).fetchone()
        return found["payload"] if found else None

    def get_row(self, kind, key):
        """(ts, payload text) or None."""
        rows = self._preloaded(kind)
        if rows is not None:
            return rows.get(key)
        found = self.execute("SELECT ts, payload FROM records WHERE kind=? AND key=?", (kind, key)).fetchone()
        return (found["ts"], found["payload"]) if found else None

    def range_payloads(self, kind, since, until):
        """Payloads with since <= ts < until, ordered by ts then key (byte order, like COLLATE "C")."""
        rows = self._preloaded(kind)
        if rows is not None:
            return [payload for key, (ts, payload) in sorted(rows.items(), key=lambda item: (item[1][0], item[0]))
                    if since <= ts < until]
        return [item["payload"] for item in self.execute(
            "SELECT payload FROM records WHERE kind=? AND ts>=? AND ts<? ORDER BY ts, key", (kind, since, until))]

    def remember(self, kind, key, ts, payload_text):
        if self.is_shared:                 # a write inside a read connection: never edit the shared copy in place
            self.kinds.pop(kind, None)
        elif kind in self.kinds:
            self.kinds[kind][key] = (ts, payload_text)

    def execute(self, sql, params=()):
        from psycopg2.extras import DictCursor
        if sql.lstrip()[:6].upper() in self.WRITES:
            self.dirty = True
        if self.connection is None:
            self.connection = self._connect()
        cursor = self.connection.cursor(cursor_factory=DictCursor)
        cursor.execute(postgres_sql(sql), tuple(params))
        return cursor

    def executescript(self, script):
        if self.connection is None:
            self.connection = self._connect()
        with self.connection.cursor() as cursor:
            cursor.execute(script)


def utc_now():
    return datetime.now(timezone.utc)


def timestamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def row(record):
    return record.model_dump(mode="json")


class Conflict(ValueError):
    pass


class Store:
    def __init__(self, path):
        """``path``: a SQLite file path, or a PostgreSQL URL (postgresql://user:password@host/db?sslmode=require)."""
        self.postgres = is_postgres(path)
        if self.postgres:
            self.path = None
            self._open_postgres(path.strip())
            connection = self._pool.getconn()            # schema first: connect() reads quality.store_version
            try:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_advisory_xact_lock(%s)", (WRITE_LOCK,))
                    cursor.execute(POSTGRES_SCHEMA)
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
            finally:
                self._pool.putconn(connection)
            return
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connect(write=True) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS records (
                    kind TEXT NOT NULL, key TEXT NOT NULL, ts TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (kind, key)
                );
                CREATE INDEX IF NOT EXISTS record_time ON records(kind, ts);
                CREATE INDEX IF NOT EXISTS inspection_batch ON records(json_extract(payload, '$.batch'))
                    WHERE kind = 'lot';
                CREATE TABLE IF NOT EXISTS outbox (
                    id TEXT PRIMARY KEY, recipient TEXT NOT NULL, payload TEXT NOT NULL,
                    created_at TEXT NOT NULL, delivered_at TEXT
                );
                CREATE INDEX IF NOT EXISTS pending_delivery ON outbox(delivered_at, created_at);
            """)

    def _open_postgres(self, url):
        from psycopg2.pool import ThreadedConnectionPool
        for prefix in ("postgresql+psycopg2://", "postgres://"):
            if url.startswith(prefix):
                url = "postgresql://" + url[len(prefix):]
        self._pool = ThreadedConnectionPool(1, POOL_SIZE, url, options="-c search_path=quality",
                                            keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3,
                                            connect_timeout=15, application_name="quality-agent-store")
        self._slots = threading.BoundedSemaphore(POOL_SIZE)       # wait for a free connection instead of failing
        self._cache_lock = threading.Lock()
        self._cache_version, self._cache, self._checked_at = None, {}, 0.0

    def close(self):
        """Close pooled PostgreSQL connections (nothing to do for SQLite, which opens one per transaction)."""
        if self.postgres and not self._pool.closed:
            self._pool.closeall()

    def _checkout(self, write):
        """A pooled connection that answered its first statement (the write lock, or reading the store version).
        A connection the server dropped while idle is thrown away and replaced once. Returns (connection, version)."""
        import psycopg2
        for attempt in (1, 2):
            connection = self._pool.getconn()
            try:
                with connection.cursor() as cursor:
                    if write:
                        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (WRITE_LOCK,))
                    cursor.execute("SELECT v FROM store_version WHERE id=1")
                    found = cursor.fetchone()
                return connection, (found[0] if found else None)
            except (psycopg2.OperationalError, psycopg2.InterfaceError):
                self._pool.putconn(connection, close=True)
                if attempt == 2:
                    raise

    # How long a read trusts the last version it saw. Writes made through this Store update the cache at once; a
    # write from another process (an external worker) is seen by reads here at most this many seconds later.
    FRESH_SECONDS = 2.0

    def _note_version(self, version):
        """Called with the cache lock held: the shared copy for ``version`` (a new empty one if it changed)."""
        if version != self._cache_version:
            self._cache_version, self._cache = version, {}
        self._checked_at = time.monotonic()
        return self._cache

    @contextmanager
    def connect(self, write=False):
        if self.postgres:
            with self._slots:
                connection = shared = version = None
                if not write:
                    with self._cache_lock:
                        if self._cache_version is not None and time.monotonic() - self._checked_at < self.FRESH_SECONDS:
                            version, shared = self._cache_version, self._cache
                if version is None:
                    connection, version = self._checkout(write)
                    if version is not None:
                        with self._cache_lock:
                            shared = self._note_version(version)
                broken = False
                db = None
                try:
                    # reads share the cache; writes (under the lock) work on copies and publish them after commit
                    db = _PostgresConnection(connection, None if write else shared, seed=shared if write else None,
                                             connect=lambda: self._checkout(False)[0])
                    yield db
                    new_version = None
                    if db.dirty:
                        with db.connection.cursor() as cursor:
                            cursor.execute("UPDATE store_version SET v = v + 1 WHERE id=1 RETURNING v")
                            new_version = cursor.fetchone()[0]
                    if db.connection is not None:
                        db.connection.commit()
                    if db.dirty:
                        with self._cache_lock:
                            if write and version is not None and new_version == version + 1 and self._cache_version == version:
                                self._cache_version, self._cache = new_version, {**shared, **db.kinds}
                                self._checked_at = time.monotonic()
                            else:
                                self._cache_version, self._cache = None, {}
                except BaseException:
                    if db is not None and db.dirty and not write:
                        with self._cache_lock:
                            self._cache_version, self._cache = None, {}
                    try:
                        if db is not None and db.connection is not None:
                            db.connection.rollback()
                    except Exception:
                        broken = True
                    raise
                finally:
                    used = db.connection if db is not None else connection
                    if used is not None:
                        self._pool.putconn(used, close=broken or bool(used.closed))
            return
        db = sqlite3.connect(self.path, timeout=20)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def get(db, kind, key):
        if isinstance(db, _PostgresConnection):
            text = db.get_payload(kind, key)
            return json.loads(text) if text is not None else None
        record = db.execute("SELECT payload FROM records WHERE kind=? AND key=?", (kind, key)).fetchone()
        return json.loads(record["payload"]) if record else None

    @staticmethod
    def records(db, kind, since=None, until=None):
        if isinstance(db, _PostgresConnection):
            return [json.loads(text) for text in db.range_payloads(
                kind, timestamp(since) if since else "", timestamp(until) if until else "~")]
        return [
            json.loads(record["payload"])
            for record in db.execute(
                "SELECT payload FROM records WHERE kind=? AND ts>=? AND ts<? ORDER BY ts, key",
                (kind, timestamp(since) if since else "", timestamp(until) if until else "~"),
            )
        ]

    @staticmethod
    def put(db, kind, key, event_time, payload, *, current=False, derived=False):
        if isinstance(db, _PostgresConnection):
            found = db.get_row(kind, key)
            previous = {"ts": found[0], "payload": found[1]} if found else None
        else:
            previous = db.execute("SELECT ts, payload FROM records WHERE kind=? AND key=?", (kind, key)).fetchone()
        instant = timestamp(event_time)
        if previous:
            if current and instant < previous["ts"]:
                return False
            if previous["ts"] == instant and json.loads(previous["payload"]) == payload:
                return False
            if not derived and (not current or previous["ts"] == instant):
                raise Conflict(f"Conflicting {kind} record for {key}")
        db.execute(
            """INSERT INTO records VALUES (?, ?, ?, ?)
               ON CONFLICT(kind, key) DO UPDATE SET ts=excluded.ts, payload=excluded.payload""",
            (kind, key, instant, json.dumps(payload)),
        )
        if isinstance(db, _PostgresConnection):
            db.remember(kind, key, instant, json.dumps(payload))
        return True

    @staticmethod
    def enqueue(db, event_id, recipient, event, data, now):
        payload = {"event": event, "recipient": recipient, "data": data}
        return db.execute(
            "INSERT OR IGNORE INTO outbox VALUES (?, ?, ?, ?, NULL)",
            (event_id, recipient, json.dumps(payload), timestamp(now)),
        ).rowcount > 0

    @staticmethod
    def notifications(db, recipient):
        return [
            {"id": entry["id"], **json.loads(entry["payload"]), "created_at": entry["created_at"],
             "delivered_at": entry["delivered_at"], "delivery_status": entry["delivery_status"],
             "attempts": entry["attempts"]}
            for entry in db.execute(
                """SELECT o.*, COALESCE(json_extract(r.payload,'$.status'),
                   CASE WHEN delivered_at IS NULL THEN 'Queued' ELSE 'Delivered' END) AS delivery_status,
                   COALESCE(json_extract(r.payload,'$.attempts'),0) AS attempts
                   FROM outbox o LEFT JOIN records r ON r.kind='delivery' AND r.key=o.id
                   WHERE recipient=? ORDER BY created_at DESC, id LIMIT 250""", (recipient,)
            )
        ]
