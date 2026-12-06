from contextlib import contextmanager
from datetime import datetime, timezone

from sqlalchemy import create_engine, event
from sqlalchemy.orm import DeclarativeBase, sessionmaker


class Base(DeclarativeBase):
    pass


def utcnow():
    """Naive UTC; every timestamp in the hub schema is stored as naive UTC."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def iso(value):
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.isoformat(timespec="seconds") + "Z"


def parse_time(value):
    if value is None or isinstance(value, datetime):
        if isinstance(value, datetime) and value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    text = str(value).replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


class Database:
    def __init__(self, url):
        self.url = url
        sqlite = url.startswith("sqlite")
        url = url.replace("postgres://", "postgresql+psycopg2://", 1) if url.startswith("postgres://") else url
        if url.startswith("postgresql://"):
            url = "postgresql+psycopg2://" + url[len("postgresql://"):]
        kwargs = {"connect_args": {"check_same_thread": False, "timeout": 30}} if sqlite else {
            "pool_pre_ping": True, "pool_size": 5, "max_overflow": 10, "pool_recycle": 1800}
        self.engine = create_engine(url, future=True, **kwargs)
        self.read_engine = self.engine
        if sqlite:
            # SQLite is single-writer. A deferred transaction that reads and later writes can fail with
            # "database is locked" without waiting, so writer sessions take the lock up front (BEGIN IMMEDIATE)
            # and queue on busy_timeout. Read-only sessions use a second engine with deferred transactions:
            # WAL readers never block and are never blocked. PostgreSQL (docker-compose) needs none of this.
            self.read_engine = create_engine(url, future=True, **kwargs)
            for engine, begin in ((self.engine, "BEGIN IMMEDIATE"), (self.read_engine, "BEGIN")):
                self._sqlite_setup(engine, begin)
        self.Session = sessionmaker(self.engine, expire_on_commit=False, future=True)
        self.ReadSession = sessionmaker(self.read_engine, expire_on_commit=False, future=True)

    @staticmethod
    def _sqlite_setup(engine, begin):
        @event.listens_for(engine, "connect")
        def _pragmas(connection, _record):
            connection.isolation_level = None      # SQLAlchemy emits BEGIN itself (below)
            cursor = connection.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA busy_timeout=60000")
            cursor.close()

        @event.listens_for(engine, "begin")
        def _begin(connection):
            connection.exec_driver_sql(begin)

    def dispose(self):
        self.engine.dispose()
        if self.read_engine is not self.engine:
            self.read_engine.dispose()

    @contextmanager
    def session(self, readonly=False):
        """One transaction: commit on success, roll back on any error. Read-only sessions always roll back."""
        session = (self.ReadSession if readonly else self.Session)()
        try:
            yield session
            if readonly:
                session.rollback()
            else:
                session.commit()
        except BaseException:
            session.rollback()
            raise
        finally:
            session.close()
