import sqlite3
import unittest
from dataclasses import replace
from datetime import timedelta

from data_platform.orchestration import state as st
from data_platform.orchestration.stages import Refused
from tests.orchestration.support import NOW, SCOPE, World


def row(world, **changes):
    execution = world.execution()
    return replace(st.ExecutionRow(
        execution_id=execution.execution_id, pipeline_name="nightly_snapshot", scope_id=SCOPE,
        logical_date="2026-12-31", label="scheduled", status=st.OPEN, job_run_id="1",
        code_commit="a" * 40, config_sha256="c" * 64, admission_sequence=1), **changes)


class ExecutionRows(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.store = self.world.store

    def test_a_row_round_trips_with_nulls_and_json(self):
        created = self.store.create(row(self.world, plan={"pages": 2, "total": None}))
        self.assertEqual((created.plan, created.generations, created.publication, created.revision),
                         ({"pages": 2, "total": None}, {}, None, 1))
        saved = self.store.save(created, bronze_run_id="b", generations={"bronze": 3}, error_code=None)
        self.assertEqual((saved.bronze_run_id, saved.generations, saved.error_code, saved.revision),
                         ("b", {"bronze": 3}, None, 2))
        self.assertEqual(self.store.find_by_run("b"), saved)

    def test_a_second_create_is_refused_and_changes_nothing(self):
        first = self.store.create(row(self.world))
        with self.assertRaises(st.StateConflict):
            self.store.create(row(self.world, code_commit="b" * 40, admission_sequence=2))
        self.assertEqual(self.store.find(first.execution_id), first)

    def test_a_stale_revision_is_refused_and_changes_nothing(self):
        stale = self.store.create(row(self.world))
        current = self.store.save(stale, status=st.FAILED, error_code="x")
        with self.assertRaises(st.StateConflict):
            self.store.save(stale, status=st.INTERRUPTED, error_code="y")
        self.assertEqual(self.store.find(stale.execution_id), current)

    def test_identity_fields_cannot_be_saved(self):
        created = self.store.create(row(self.world))
        for name in ("execution_id", "scope_id", "logical_date", "config_sha256", "revision",
                     "admission_sequence", "unknown"):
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
        # Replaced by a table without constraints: the store must not rely on them alone.
        for statement in ("DELETE FROM metadata_orchestration_guard",
                          "INSERT INTO metadata_orchestration_guard SELECT * FROM metadata_orchestration_guard",
                          "UPDATE metadata_orchestration_guard SET resource='gold'",
                          "UPDATE metadata_orchestration_guard SET generation=-1",
                          "UPDATE metadata_orchestration_guard SET generation=NULL",
                          "UPDATE metadata_orchestration_guard SET execution_id='e'",
                          "UPDATE metadata_orchestration_guard SET execution_id='e', job_run_id='1'",
                          "UPDATE metadata_orchestration_guard SET execution_id='e', job_run_id='01', acquired_at=1"):
            with self.subTest(statement):
                world = World()
                world.spark.run("ALTER TABLE metadata_orchestration_guard RENAME TO strict")
                world.spark.run("CREATE TABLE metadata_orchestration_guard AS SELECT * FROM strict")
                world.spark.run(statement)
                with self.assertRaises(st.StateConflict):
                    world.store.guard()

    def test_a_damaged_gold_guard_is_an_error_not_a_free_guard(self):
        for statement in ("DELETE FROM metadata_gold_writer_guard",
                          "INSERT INTO metadata_gold_writer_guard SELECT * FROM metadata_gold_writer_guard",
                          "UPDATE metadata_gold_writer_guard SET resource='orchestration'",
                          "UPDATE metadata_gold_writer_guard SET resource=NULL",
                          "UPDATE metadata_gold_writer_guard SET run_id='r'",
                          "UPDATE metadata_gold_writer_guard SET owner='o'",
                          "UPDATE metadata_gold_writer_guard SET owner='o', run_id='r'",
                          "UPDATE metadata_gold_writer_guard SET acquired_at=1",
                          "UPDATE metadata_gold_writer_guard SET generation=NULL"):
            with self.subTest(statement):
                world = World()
                world.spark.run(statement)
                with self.assertRaises(st.StateConflict):
                    world.store.gold_owner()
                self.assertIsInstance(world.night()["open_execution"], st.StateConflict)
                self.assertEqual(world.calls, [])
        self.assertIsNone(self.store.gold_owner())
        self.world.hold_gold("r")
        self.assertEqual(self.store.gold_owner(), "r")

    def test_release_and_hand_back_are_confirmed(self):
        previous = self.store.acquire(self.store.guard(), "e1", "1")
        held = self.store.acquire(previous, "e2", "2")
        self.store.hand_back(held, previous)
        now = self.store.guard()
        self.assertEqual((now.execution_id, now.job_run_id, now.generation), ("e1", "1", 3))
        # A write that matches nothing must not look like success.
        with self.assertRaises(st.StateConflict):
            self.store.release(previous)
        with self.assertRaises(st.StateConflict):
            self.store.hand_back(held, st.Guard(0, "e3", "3", {}))


class Order(unittest.TestCase):
    """Nights are ordered by the guard generation, never by a clock."""

    def test_a_clock_that_runs_backwards_does_not_reorder_nights(self):
        world = World()
        world.script["bronze"] = ["PARTIAL"]
        world.night(job="1")
        world.now = NOW - timedelta(hours=2)  # the worker of the second run has a slow clock
        self.assertEqual(world.night(label="manual", job="2"), {})
        first, second = world.row(), world.row(label="manual")
        created = {r[0]: r[1] for r in world.spark.run("SELECT execution_id, created_at FROM metadata_pipeline_executions")}
        self.assertLess(created[second.execution_id], created[first.execution_id])
        self.assertLess(first.admission_sequence, second.admission_sequence)
        self.assertEqual((world.store.has_later(first), world.store.has_later(second)), (True, False))
        # The older night stays closed although the clock calls it the younger one.
        self.assertIsInstance(world.night(tasks=("ingest_bronze",), generation="1")["ingest_bronze"], Refused)

    def test_a_sequence_that_does_not_grow_is_refused(self):
        world = World()
        world.store.create(row(world, admission_sequence=5))
        for sequence in (5, 4):
            with self.subTest(sequence=sequence), self.assertRaises(st.StateConflict):
                world.store.create(row(world, execution_id=world.execution(label="x").execution_id,
                                       admission_sequence=sequence))
        self.assertEqual(world.spark.run("SELECT count(*) FROM metadata_pipeline_executions")[0][0], 1)


class Constraints(unittest.TestCase):
    """Setup script 17 itself rejects rows that the code must never write."""

    def test_invalid_execution_rows_are_rejected(self):
        world = World()
        world.night()
        bad = ("status='DONE'", "status=NULL", "execution_id='e'", "logical_date='31.12.2026'", "label='A B'",
               "job_run_id='01'", "job_run_id='0'", "job_run_id='x'", "code_commit='abc'", "config_sha256=NULL",
               "admission_sequence=0", "revision=0", "bronze_run_id=NULL", "silver_run_id=NULL", "gold_run_id=NULL",
               "publication_json=NULL", "error_code='x'", "status='FAILED'", "status='INTERRUPTED'")
        for change in bad:
            with self.subTest(change), self.assertRaises(sqlite3.IntegrityError):
                world.spark.run(f"UPDATE metadata_pipeline_executions SET {change}")
        world.spark.run("UPDATE metadata_pipeline_executions SET status='FAILED', error_code='x'")

    def test_invalid_guard_rows_are_rejected(self):
        world = World()
        for change in ("resource='gold'", "resource=NULL", "generation=-1", "generation=NULL", "execution_id='e'",
                       "job_run_id='1'", "acquired_at=1", "execution_id='e', job_run_id='1'",
                       "execution_id='e', job_run_id='01', acquired_at=1"):
            with self.subTest(change), self.assertRaises(sqlite3.IntegrityError):
                world.spark.run(f"UPDATE metadata_orchestration_guard SET {change}")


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

    def test_only_blocking_bronze_runs_of_a_configured_scope_can_be_reviewed(self):
        def add(run_id, source, role, status="FAILED", code=st.CRITICAL_BRONZE_FAILURE):
            self.world.spark.run("INSERT INTO metadata_pipeline_runs VALUES (:r,'p',:s,'GB',:o,:t,:c,1,1)",
                                 r=run_id, s=source, o=role, t=status, c=code)
        add("silver-run", "mock", "silver")  # Silver uses the same error code
        add("gold-run", "mock", "gold")
        add("other-source", "mocksource", "data_engineer")
        add("partial-run", "mock", "data_engineer", "PARTIAL", "incomplete_coverage")
        for run_id in ("silver-run", "gold-run", "other-source", "partial-run", None):
            with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                self.world.store.record_review(run_id, "x")
        self.assertEqual(self.world.store.guard().reviews, {})


class TerminationStatements(unittest.TestCase):
    GOOD = dict(termination_record="ref-1", statement_history="ref-2", operator="on-call", approval="ref-3",
                terminated=True, outstanding_statements=0)

    def test_every_part_of_the_statement_is_required(self):
        store = World().store
        for change in ({"termination_record": " "}, {"statement_history": ""}, {"operator": None}, {"approval": ""},
                       {"terminated": False}, {"terminated": 1}, {"outstanding_statements": 1},
                       {"outstanding_statements": None}, {"outstanding_statements": False}):
            with self.subTest(change), self.assertRaises(ValueError):
                store.record_termination("7", **{**self.GOOD, **change})
        self.assertEqual(store.guard().reviews, {})
        store.record_termination("7", **self.GOOD)
        self.assertEqual(store.termination_statement("7")["statement_history"], "ref-2")
        self.assertIsNone(store.termination_statement("8"))

    def test_only_canonical_job_run_ids_are_accepted(self):
        store = World().store
        for job_run_id in ("0", "007", "+7", "-7", "7 ", " 7", "7\n", "\u0667", "\uff17", "7.0", "", None, 7,
                           "9223372036854775808"):
            with self.subTest(repr(job_run_id)), self.assertRaises(ValueError):
                store.record_termination(job_run_id, **self.GOOD)
        self.assertEqual(store.guard().reviews, {})


if __name__ == "__main__":
    unittest.main()
