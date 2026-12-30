import unittest
from dataclasses import replace

from data_platform.orchestration import state as st
from tests.orchestration.support import SCOPE, World


def row(world, **changes):
    execution = world.execution()
    return replace(st.ExecutionRow(
        execution_id=execution.execution_id, pipeline_name="nightly_snapshot", scope_id=SCOPE,
        logical_date="2026-12-31", label="scheduled", status=st.OPEN, job_run_id="1",
        code_commit="a" * 40, config_sha256="c"), **changes)


class ExecutionRows(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.store = self.world.store

    def test_a_row_round_trips_with_nulls_and_json(self):
        created = self.store.create(row(self.world, plan={"pages": 2, "total": None}))
        self.assertEqual((created.plan, created.generations, created.publication, created.revision),
                         ({"pages": 2, "total": None}, {}, None, 1))
        saved = self.store.save(created, gold_run_id="g", generations={"gold": 3}, error_code=None)
        self.assertEqual((saved.gold_run_id, saved.generations, saved.error_code, saved.revision),
                         ("g", {"gold": 3}, None, 2))
        self.assertEqual(self.store.find_by_run("g"), saved)

    def test_a_second_create_is_refused_and_changes_nothing(self):
        first = self.store.create(row(self.world))
        with self.assertRaises(st.StateConflict):
            self.store.create(row(self.world, status=st.COMPLETE))
        self.assertEqual(self.store.find(first.execution_id), first)

    def test_a_stale_revision_is_refused_and_changes_nothing(self):
        stale = self.store.create(row(self.world))
        current = self.store.save(stale, status=st.FAILED)
        with self.assertRaises(st.StateConflict):
            self.store.save(stale, status=st.COMPLETE)
        self.assertEqual(self.store.find(stale.execution_id), current)

    def test_identity_fields_cannot_be_saved(self):
        created = self.store.create(row(self.world))
        for name in ("execution_id", "scope_id", "logical_date", "config_sha256", "revision", "unknown"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.store.save(created, **{name: "x"})
        with self.assertRaises(ValueError):
            self.store.save(created)

    def test_duplicate_rows_are_an_error_not_a_choice(self):
        created = self.store.create(row(self.world))
        self.world.spark.run("INSERT INTO metadata_pipeline_executions SELECT * FROM metadata_pipeline_executions")
        with self.assertRaises(st.StateConflict):
            self.store.find(created.execution_id)


class AdmissionGuard(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.store = self.world.store

    def test_acquire_and_release(self):
        held = self.store.acquire(self.store.guard(), "e1", "1")
        self.assertEqual((held.generation, held.execution_id, held.job_run_id, held.free), (1, "e1", "1", False))
        self.store.release(held)
        self.assertTrue(self.store.guard().free)
        self.assertEqual(self.store.guard().generation, 2)

    def test_the_loser_of_a_race_is_refused(self):
        seen = self.store.guard()
        winner = self.store.acquire(seen, "e1", "1")
        with self.assertRaises(st.StateConflict):
            self.store.acquire(seen, "e2", "2")
        self.assertEqual(self.store.guard(), winner)

    def test_a_stale_owner_cannot_release_the_next_one(self):
        old = self.store.acquire(self.store.guard(), "e1", "1")
        new = self.store.acquire(old, "e2", "2")  # takeover after proof
        self.store.release(old)                   # generation moved on: nothing to release
        self.assertEqual(self.store.guard(), new)

    def test_missing_foreign_duplicate_or_incomplete_guard_is_an_error(self):
        for statement in ("DELETE FROM metadata_orchestration_guard",
                          "INSERT INTO metadata_orchestration_guard SELECT * FROM metadata_orchestration_guard",
                          "UPDATE metadata_orchestration_guard SET resource='gold'",
                          "UPDATE metadata_orchestration_guard SET execution_id='e'"):
            with self.subTest(statement):
                world = World()
                world.spark.run(statement)
                with self.assertRaises(st.StateConflict):
                    world.store.guard()

    def test_missing_gold_guard_is_an_error_not_a_free_guard(self):
        self.world.spark.run("DELETE FROM metadata_gold_writer_guard")
        with self.assertRaises(st.StateConflict):
            self.store.gold_owner()


class Reviews(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.world.script["bronze"] = [("FAILED", st.CRITICAL_BRONZE_FAILURE)]
        self.world.night()
        self.run_id = self.world.row().bronze_run_id

    def test_a_review_is_recorded_once_admission_is_closed(self):
        self.world.store.record_review(self.run_id, "  source sent duplicates  ")
        self.assertEqual(self.world.store.guard().reviews[self.run_id]["note"], "source sent duplicates")

    def test_a_review_needs_a_note_a_critical_run_and_a_free_guard(self):
        for run_id, note in ((self.run_id, " "), (self.run_id, None), ("unknown", "x")):
            with self.subTest(run_id=run_id, note=note), self.assertRaises(ValueError):
                self.world.store.record_review(run_id, note)
        self.world.store.acquire(self.world.store.guard(), "e", "9")
        with self.assertRaises(st.StateConflict):
            self.world.store.record_review(self.run_id, "x")
        self.assertEqual(self.world.store.guard().reviews, {})


if __name__ == "__main__":
    unittest.main()
