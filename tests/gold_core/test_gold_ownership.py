"""Two independent local SQL connections exercise Gold's exact conditional UPDATEs."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
import sqlite3
import tempfile
from threading import Barrier
import unittest
from uuid import uuid4

from data_platform.gold import ownership as o


class LocalGuard:
    def __init__(self, path, race=None):
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.race = race

    def sql(self, statement):
        if statement.startswith("DESCRIBE DETAIL"):
            return SimpleNamespace(first=lambda: SimpleNamespace(
                format="delta", properties={"delta.isolationLevel": "Serializable"}, id="test"))
        query = statement.replace("joblens.test.metadata_gold_writer_guard", "guard")
        query = query.replace("current_timestamp()", "CURRENT_TIMESTAMP")
        if "generation=generation+1" in query and self.race:
            self.race.wait(timeout=10)
        rows = self.db.execute(query).fetchall()
        return SimpleNamespace(collect=lambda: [SimpleNamespace(**dict(row)) for row in rows])


class GoldOwnership(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "guard.db"
        self.session = LocalGuard(self.path)
        self.addCleanup(self.session.db.close)
        self.session.db.execute("CREATE TABLE guard(resource, generation, owner, run_id, acquired_at)")
        self.session.db.execute("INSERT INTO guard VALUES ('gold', 0, NULL, NULL, NULL)")
        self.run = str(uuid4())

    def test_two_attempts_one_winner(self):
        race = Barrier(2)
        def attempt():
            session = LocalGuard(self.path, race)
            try:
                return o.acquire(session, self.run)
            except ValueError as exc:
                self.assertIn("Stale", str(exc))
                return None
            finally:
                session.db.close()
        with ThreadPoolExecutor(2) as pool:
            results = [pool.submit(attempt) for _ in range(2)]
            winners = [f.result() for f in results if f.result() is not None]
        self.assertEqual(len(winners), 1)
        self.assertFalse(o.settled(self.session, self.run))
        winners[0].release(self.session)
        self.assertTrue(o.settled(self.session, self.run))

    def test_crash_blocks_reentry_until_confirmed_stop(self):
        with self.assertRaisesRegex(RuntimeError, "lost"):
            with o.exclusive(self.session, self.run) as old:
                o.assert_owner(self.session, self.run)
                raise RuntimeError("lost connection")
        self.assertFalse(o.settled(self.session, self.run))
        with self.assertRaisesRegex(ValueError, "already owned"):
            o.acquire(self.session, self.run)
        with self.assertRaisesRegex(ValueError, "Missing"):
            o.assert_owner(self.session, self.run)
        # Simulate administrative release only after the old executor is gone.
        old.release(self.session)
        with o.exclusive(self.session, self.run) as new:
            self.assertGreater(new.generation, old.generation)
            with self.assertRaisesRegex(ValueError, "Stale"):
                old.release(self.session)
            o.assert_owner(self.session, self.run)
        self.assertTrue(o.settled(self.session, self.run))

    def test_corrupt_or_absent_guard(self):
        self.session.db.execute("INSERT INTO guard SELECT * FROM guard")
        with self.assertRaisesRegex(ValueError, "singleton"):
            o.acquire(self.session, self.run)
        self.session.db.execute("DELETE FROM guard WHERE resource='gold'")
        with self.assertRaisesRegex(ValueError, "singleton"):
            o.acquire(self.session, self.run)

    def test_non_serializable_and_wrong_run(self):
        from unittest.mock import patch
        original = self.session.sql
        def unsupported(sql):
            if sql.startswith("DESCRIBE DETAIL"):
                return SimpleNamespace(first=lambda: SimpleNamespace(
                    format="delta", properties={"delta.isolationLevel": "WriteSerializable"}, id="test"))
            return original(sql)
        with patch.object(self.session, "sql", side_effect=unsupported):
            with self.assertRaisesRegex(ValueError, "serializable"):
                o.acquire(self.session, self.run)
        with o.exclusive(self.session, self.run):
            with self.assertRaisesRegex(ValueError, "Missing"):
                o.assert_owner(self.session, str(uuid4()))
            self.assertTrue(o.settled(self.session, str(uuid4())))
            with self.assertRaisesRegex(ValueError, "already owned"):
                o.acquire(self.session, str(uuid4()))
