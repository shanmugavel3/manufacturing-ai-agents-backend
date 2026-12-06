"""Quality store on PostgreSQL: SQL translation, the shared read cache and its invalidation across processes.

Runs only when HUB_TEST_DATABASE_URL names a throwaway PostgreSQL database (each test empties it).
"""
from datetime import datetime, timedelta, timezone
import unittest

from services.quality.store import Conflict, Store, postgres_sql

from test_hub import TEST_POSTGRES, empty_test_postgres

T0 = datetime(2026, 12, 6, 10, tzinfo=timezone.utc)


class TranslationTests(unittest.TestCase):
    def test_sqlite_statements_become_postgres(self):
        self.assertEqual(postgres_sql("SELECT payload FROM records WHERE kind=? AND key=?"),
                         "SELECT payload FROM records WHERE kind=%s AND key=%s")
        self.assertIn("COALESCE((r.payload::jsonb->>'attempts')::bigint, 0)",
                      postgres_sql("SELECT COALESCE(json_extract(r.payload,'$.attempts'),0)"))
        self.assertIn("((payload::jsonb->>'batch') COLLATE \"C\")", postgres_sql("WHERE json_extract(payload,'$.batch')=?"))
        self.assertTrue(postgres_sql("INSERT OR IGNORE INTO outbox VALUES (?, ?)").endswith("ON CONFLICT DO NOTHING"))


@unittest.skipUnless(TEST_POSTGRES, "set HUB_TEST_DATABASE_URL to run PostgreSQL store tests")
class PostgresStoreTests(unittest.TestCase):
    def setUp(self):
        url = empty_test_postgres()
        self.api, self.worker = Store(url), Store(url)          # two processes sharing one database
        self.api.FRESH_SECONDS = self.worker.FRESH_SECONDS = 0   # check the version on every read (default: 2 s)
        self.addCleanup(self.api.close)
        self.addCleanup(self.worker.close)

    def put(self, store, key, value, minutes=0, kind="batch"):
        with store.connect(write=True) as db:
            store.put(db, kind, key, T0 + timedelta(minutes=minutes), {"batch": key, "value": value}, current=True)

    def read(self, store, key, kind="batch"):
        with store.connect() as db:
            return store.get(db, kind, key), [r["batch"] for r in store.records(db, kind)]

    def test_cache_serves_repeat_reads_and_sees_other_process_writes(self):
        for n in range(5):
            self.put(self.api, f"B{n}", n, minutes=n)
        with self.api.connect() as db:                           # enough lookups to load the kind into the cache
            for n in range(5):
                self.assertEqual(self.api.get(db, "batch", f"B{n}")["value"], n)
        self.assertIn("batch", self.api._cache)
        self.put(self.worker, "B2", 20, minutes=9)               # the other process changes a record
        self.put(self.worker, "B9", 9, minutes=10)               # and adds one
        value, order = self.read(self.api, "B2")
        self.assertEqual(value["value"], 20)
        self.assertEqual(order, ["B0", "B1", "B3", "B4", "B2", "B9"])   # ordered by time, then key

    def test_reads_inside_the_fresh_window_need_no_database_round_trip(self):
        self.api.FRESH_SECONDS = 60
        for n in range(3):
            self.put(self.api, f"B{n}", n)
        self.read(self.api, "B0")                                # loads the kind into the shared copy
        checkouts = []
        original = self.api._checkout
        self.api._checkout = lambda write: checkouts.append(write) or original(write)
        for n in range(3):
            self.assertEqual(self.read(self.api, f"B{n}")[0]["value"], n)
        self.assertEqual(checkouts, [])                          # answered from memory
        self.put(self.api, "B1", 11, minutes=5)                  # a write here updates the copy at once
        self.assertEqual(self.read(self.api, "B1")[0]["value"], 11)

    def test_write_transactions_publish_their_changes_and_rollbacks_leave_no_trace(self):
        for n in range(3):
            self.put(self.api, f"B{n}", n)
        self.read(self.api, "B0"); self.read(self.api, "B1")
        self.put(self.api, "B1", 11, minutes=5)
        self.assertEqual(self.read(self.api, "B1")[0]["value"], 11)
        with self.assertRaises(RuntimeError):
            with self.api.connect(write=True) as db:
                self.api.put(db, "batch", "B1", T0 + timedelta(minutes=6), {"batch": "B1", "value": 99}, current=True)
                raise RuntimeError("abort")
        self.assertEqual(self.read(self.api, "B1")[0]["value"], 11)
        self.assertEqual(self.read(self.worker, "B1")[0]["value"], 11)

    def test_conflicts_and_byte_order_ranges_match_sqlite(self):
        self.put(self.api, "A", 1)
        with self.assertRaises(Conflict):
            with self.api.connect(write=True) as db:
                self.api.put(db, "batch", "A", T0, {"batch": "A", "value": 2})
        with self.api.connect() as db:
            self.assertEqual(len(self.api.records(db, "batch", since=T0 - timedelta(days=1))), 1)
            self.assertEqual(self.api.records(db, "batch", until=T0), [])


if __name__ == "__main__":
    unittest.main()
