import logging
from concurrent.futures import ThreadPoolExecutor
import os
import time
from pathlib import Path
import unittest

import psycopg

from postgres_readmodel import (
    RefreshStatus, claim_listener, get_table_stats, quote_identifier, read_sql,
    refresh_materialized_view,
)


def connect():
    return psycopg.connect(os.environ["KIT_TEST_DSN"], autocommit=True,
                           options="-c statement_timeout=5000")


class Kit(unittest.TestCase):
    def setUp(self):
        self.db = connect()
        self.addCleanup(self.db.close)
        with self.db.transaction():
            self.db.execute(read_sql(Path(__file__).with_name("kit.sql")))
        self.addCleanup(self.db.execute, "DROP SCHEMA rm CASCADE")
        self.db.execute("""INSERT INTO rm.sample VALUES
            (1, 'east', 5, 10), (2, 'east', 5, 20), (3, 'west', 1, 30)""")

    def rows(self, db=None):
        return (db or self.db).execute(
            "SELECT station, reading FROM rm.latest ORDER BY station").fetchall()

    def test_table_stats_and_identifiers(self):
        with self.db.transaction(force_rollback=True):
            name = quote_identifier('sample_1')
            self.assertEqual(name, '"sample_1"')
            self.db.execute(f'CREATE TABLE public.{name} (id integer)')
            self.assertIn(('sample_1', 0, 0, 0.0), get_table_stats(self.db))
        for invalid in ('', '1sample', 'schema.name', 'a"b', 'a; select 1'):
            with self.assertRaises(ValueError):
                quote_identifier(invalid)


    def test_finished_verdict_survives_start_and_rollback(self):
        status = RefreshStatus("refresh_log")
        with self.db.transaction(force_rollback=True):
            status.ensure(self.db)
            status.ensure(self.db)
            def snapshot():
                return self.db.execute("""
                    SELECT last_ok, last_error, last_started_at IS NOT NULL,
                           last_duration_ms, refresh_count FROM refresh_log
                """).fetchone()
            status.started(self.db, "latest")
            self.assertEqual(snapshot(), (False, None, True, None, 0))
            status.finished(self.db, "latest", 10, True)
            status.started(self.db, "latest")
            self.assertEqual(snapshot(), (True, None, True, 10, 1))
            status.finished(self.db, "latest", 11, False, "x" * 1001)
            status.started(self.db, "latest")
            self.assertEqual(snapshot(), (False, "x" * 1000, True, 11, 2))
            with self.db.transaction(force_rollback=True):
                status.finished(self.db, "latest", 12, True)
                self.assertEqual(snapshot(), (True, None, True, 12, 3))
            self.assertEqual(snapshot(), (False, "x" * 1000, True, 11, 2))

    def test_materialized_refresh_modes(self):
        with self.db.transaction(force_rollback=True):
            self.db.execute("CREATE MATERIALIZED VIEW readings AS SELECT * FROM rm.sample")
            self.db.execute("CREATE UNIQUE INDEX ON readings (id)")
            for concurrent, mode in ((True, "concurrent"), (False, "nonconcurrent")):
                self.db.execute("UPDATE rm.sample SET reading=reading+1")
                result = refresh_materialized_view(self.db, "readings", logging.getLogger(),
                                                   concurrently=concurrent)
                self.assertEqual(result, mode)
                self.assertEqual(self.db.execute("TABLE readings EXCEPT TABLE rm.sample").fetchall(), [])

    def test_listener_lock_released_on_disconnect(self):
        log = logging.getLogger()
        with connect() as other:
            self.assertTrue(claim_listener(17, other, log))
            self.assertFalse(claim_listener(17, self.db, log))
        # Closing the client can precede server-side session cleanup. Wait
        # on the same lock with the connection's bounded statement timeout.
        with self.db.transaction():
            self.db.execute("SELECT pg_advisory_xact_lock(17)")
        self.assertTrue(claim_listener(17, self.db, log))

    def test_changes(self):
        q = self.db.execute
        self.assertEqual(q("SELECT count(*) FROM rm.dirty").fetchone(), (2,))
        self.assertEqual(q("SELECT rm.refresh(10)").fetchone(), (2,))
        self.assertEqual(self.rows(), [("east", 20), ("west", 30)])
        q("UPDATE rm.sample SET station='west' WHERE id=2")
        q("SELECT rm.refresh(10)")
        self.assertEqual(self.rows(), [("east", 10), ("west", 20)])
        q("DELETE FROM rm.sample WHERE station='west'")
        q("SELECT rm.refresh(10)")
        self.assertEqual(self.rows(), [("east", 10)])
        self.assertEqual(q("SELECT rm.refresh(10)").fetchone(), (0,))

    def test_workers_and_rollback(self):
        with connect() as other, self.db.transaction(force_rollback=True):
            self.assertEqual(self.db.execute("SELECT rm.refresh(1)").fetchone(), (1,))
            self.assertEqual(other.execute("SELECT rm.refresh(2)").fetchone(), (1,))
            self.assertEqual(self.rows(other), [("west", 30)])
            self.assertEqual(other.execute("SELECT rm.refresh(1)").fetchone(), (0,))
        self.assertEqual(self.rows(), [("west", 30)])
        self.assertEqual(self.db.execute("SELECT rm.refresh(1)").fetchone(), (1,))
        self.assertEqual(self.rows(), [("east", 20), ("west", 30)])

    def test_swap(self):
        q = self.db.execute
        q("SELECT rm.refresh(2)")
        q("UPDATE rm.sample SET reading=reading+1")
        before = self.rows()
        with connect() as reader:
            with self.db.transaction(force_rollback=True):
                self.assertEqual(q("SELECT rm.rebuild()").fetchone(), (2,))
                self.assertEqual(self.rows(reader), before)
                self.assertEqual(self.rows(), [("east", 21), ("west", 31)])
            self.assertEqual(self.rows(), before)
            self.assertEqual(q("SELECT count(*) FROM rm.dirty").fetchone(), (2,))
            q("SELECT rm.rebuild()")
            self.assertEqual(self.rows(reader), [("east", 21), ("west", 31)])
            self.assertEqual(q("SELECT rm.refresh(2)").fetchone(), (0,))
            self.assertEqual(q("SELECT count(*) FROM rm.snapshot").fetchone(), (2,))

    def test_bounds(self):
        for size in (None, 0, -1):
            with self.assertRaises(psycopg.errors.InvalidParameterValue):
                self.db.execute("SELECT rm.refresh(%s::integer)", (size,))

    def wait_for_lock(self, other):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if self.db.execute(
                "SELECT pg_backend_pid() = ANY(pg_blocking_pids(%s))",
                (other.info.backend_pid,),
            ).fetchone()[0]:
                return
            time.sleep(0.01)
        self.fail("expected a database lock wait")

    def test_redirty_during_refresh(self):
        with connect() as writer, ThreadPoolExecutor(1) as pool:
            with self.db.transaction():
                self.db.execute("SELECT rm.refresh(2)")
                pending = pool.submit(writer.execute,
                                      "UPDATE rm.sample SET reading=99 WHERE id=2")
                self.wait_for_lock(writer)
            pending.result(timeout=5)
        self.assertEqual(self.db.execute("SELECT rm.refresh(2)").fetchone(), (1,))
        self.assertEqual(self.rows(), [("east", 99), ("west", 30)])

    def test_rebuild_waits_for_worker(self):
        with connect() as builder, ThreadPoolExecutor(1) as pool:
            with self.db.transaction():
                self.db.execute("SELECT rm.refresh(1)")
                pending = pool.submit(builder.execute, "SELECT rm.rebuild()")
                self.wait_for_lock(builder)
            pending.result(timeout=5)
        self.assertEqual(self.rows(), [("east", 20), ("west", 30)])

    def test_stale_snapshot_rejected(self):
        for query in ("SELECT rm.refresh(1)", "SELECT rm.rebuild()"):
            with self.assertRaises(psycopg.errors.InvalidTransactionState):
                with self.db.transaction():
                    self.db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    self.db.execute(query)


if __name__ == "__main__":
    unittest.main(verbosity=2)
