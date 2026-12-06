from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3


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

    @contextmanager
    def connect(self, write=False):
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
        record = db.execute("SELECT payload FROM records WHERE kind=? AND key=?", (kind, key)).fetchone()
        return json.loads(record["payload"]) if record else None

    @staticmethod
    def records(db, kind, since=None, until=None):
        return [
            json.loads(record["payload"])
            for record in db.execute(
                "SELECT payload FROM records WHERE kind=? AND ts>=? AND ts<? ORDER BY ts, key",
                (kind, timestamp(since) if since else "", timestamp(until) if until else "~"),
            )
        ]

    @staticmethod
    def put(db, kind, key, event_time, payload, *, current=False, derived=False):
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
