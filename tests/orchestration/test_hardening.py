"""Regressions for the defects of the independent review of candidate 398f0bb."""
import unittest
from unittest import mock

from data_platform.orchestration import context, state as st, termination as tm
from data_platform.orchestration.stages import ExecutionIncomplete, Refused, StageFailed
from tests.orchestration.support import SCOPE, World, micros

STATEMENT = dict(termination_record="ref-1", statement_history="ref-2", operator="on-call", approval="ref-3",
                 terminated=True, outstanding_statements=0)


def interrupted(stage="silver", outcome="CRASH"):
    world = World()
    world.script[stage] = [outcome]
    world.night(job="1")
    assert world.row().status == st.INTERRUPTED
    return world, world.tomorrow()


class Takeover(unittest.TestCase):
    def start(self, world, day):
        return world.night(day=day, job="2").get("open_execution")

    def test_nothing_but_complete_proof_moves_ownership(self):
        for job in (tm.TERMINATED, tm.ACTIVE, tm.NOT_FOUND, tm.UNVERIFIED, "SOMETHING"):
            for statements in (tm.SETTLED, tm.OUTSTANDING, tm.UNVERIFIED, None):
                with self.subTest(job=job, statements=statements):
                    world, day = interrupted()
                    world.evidence["1"] = tm.Evidence(job, statements, "x", 1)
                    guard, calls = world.store.guard(), len(world.calls)
                    error = self.start(world, day)
                    if (job, statements) == (tm.TERMINATED, tm.SETTLED):
                        self.assertIsNone(error)
                        continue
                    self.assertIsInstance(error, Refused)
                    self.assertEqual((world.store.guard(), len(world.calls)), (guard, calls))

    def test_a_check_that_fails_or_answers_nonsense_is_no_proof(self):
        for answer in (TimeoutError("timed out"), True, None, "TERMINATED"):
            with self.subTest(answer=answer):
                world, day = interrupted()
                probe = mock.Mock(side_effect=[answer] if isinstance(answer, Exception) else None, return_value=answer)
                object.__setattr__(world.services, "termination", probe)
                self.assertIsInstance(self.start(world, day), Refused)

    def test_an_operator_statement_fills_only_the_gaps_of_the_apis(self):
        for job, statements, accepted in (
                (tm.NOT_FOUND, tm.UNVERIFIED, True), (tm.TERMINATED, tm.UNVERIFIED, True),
                (tm.TERMINATED, tm.OUTSTANDING, False), (tm.ACTIVE, tm.UNVERIFIED, False),
                (tm.UNVERIFIED, tm.UNVERIFIED, False)):  # timeouts, 401, 403, 5xx, unknown states
            with self.subTest(job=job, statements=statements):
                world, day = interrupted()
                ended = micros(world.now) - 1
                world.store.record_termination("1", **STATEMENT)
                world.evidence["1"] = tm.Evidence(job, statements, "x", ended)
                error = self.start(world, day)
                self.assertIsNone(error) if accepted else self.assertIsInstance(error, Refused)

    def test_a_statement_from_before_the_end_of_the_run_is_stale(self):
        world, day = interrupted()
        world.store.record_termination("1", **STATEMENT)
        for ended in (micros(world.now) + 1, None):  # repaired after the statement
            world.evidence["1"] = tm.Evidence(tm.TERMINATED, tm.UNVERIFIED, "x", ended)
            self.assertIsInstance(self.start(world, day), Refused)

    def test_a_statement_about_another_run_does_not_help(self):
        world, day = interrupted()
        with self.assertRaises(st.StateConflict):
            world.store.record_termination("9", **STATEMENT)
        world.evidence["1"] = tm.Evidence(tm.NOT_FOUND, tm.UNVERIFIED, "x")
        self.assertIsInstance(self.start(world, day), Refused)


class RecoveredData(unittest.TestCase):
    def recover(self, stage, outcome):
        world, day = interrupted(stage)
        world.ended, world.script[stage] = {"1"}, [outcome]
        return world, world.night(day=day, job="2")

    def test_only_verified_data_is_called_recovered(self):
        for stage in ("bronze", "silver"):
            for outcome, status, reason in (
                    ("SUCCESS", st.RECOVERED_DATA_ONLY, None), ("PARTIAL", st.FAILED, f"{stage}_partial"),
                    ("BLOCKED", st.FAILED, f"{stage}_blocked"), (("FAILED", "x"), st.FAILED, f"{stage}_failed"),
                    ("UNCHECKED", st.FAILED, f"{stage}_checks_not_proven")):
                with self.subTest(stage=stage, outcome=outcome):
                    world, errors = self.recover(stage, outcome)
                    self.assertEqual((world.row().status, world.row().error_code), (status, reason))
                    self.assertEqual(errors, {})  # an incomplete old night does not stop tonight

    def test_a_failed_check_is_not_recovered_data(self):
        for change in ("UPDATE metadata_data_quality_results SET result_status='FAIL' WHERE check_id='SL-DQ-03'",
                       "UPDATE metadata_data_quality_results SET result_status='ERROR' WHERE check_id='BR-DQ-01'",
                       "DELETE FROM metadata_data_quality_results WHERE check_id='BR-DQ-08'",
                       "INSERT INTO metadata_data_quality_results SELECT * FROM metadata_data_quality_results"):
            with self.subTest(change):
                world = World()
                world.script["gold"] = ["LOST"]
                world.night(job="1")
                world.spark.run(change)
                world.ended = {"1"}
                world.night(day=world.tomorrow(), job="2")
                self.assertEqual(world.row().status, st.FAILED)

    def test_the_mark_comes_after_the_recovery(self):
        world, day = interrupted("silver")
        world.ended, world.script["silver"] = {"1"}, ["CRASH"]
        world.night(day=day, job="2")
        self.assertEqual(world.row().status, st.INTERRUPTED)


class Manifest(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.world.night()
        self.run_id, self.scope = self.world.row().bronze_run_id, context.SCOPES[SCOPE]
        self.plan = {"pages": 2, "total": 21}

    def test_the_whole_plan_must_be_proven(self):
        complete = lambda plan: self.world.store.requests_complete(self.run_id, plan, self.scope)
        self.assertTrue(complete(self.plan))
        for plan in (None, {}, {"pages": 0, "total": 0}, {"pages": -1, "total": 21}, {"pages": True, "total": 21},
                     {"pages": 2.0, "total": 21}, {"pages": 1, "total": 21}, {"pages": 3, "total": 21},
                     {"pages": 2, "total": None}, {"pages": 2, "total": -1}, {"pages": 2, "total": 20}):
            with self.subTest(plan=plan):
                self.assertFalse(complete(plan))
        changes = ("source_id='mocksource'", "source_id=NULL", "scope_id='mock:GB:other'", "scope_id=NULL",
                   "request_status='FAILED'", "request_status='SKIPPED'", "records_received=NULL",
                   "records_received=-1", "request_params='{\"page\": 1}'", "request_params='{\"page\": 3}'",
                   "request_params='{\"page\": 0}'", "request_params='{\"page\": \"2\"}'", "request_params='{}'",
                   "request_params=NULL")
        for change in changes:
            with self.subTest(change=change):
                self.world.spark.run("SAVEPOINT s")
                self.world.spark.run(f"UPDATE metadata_query_manifests SET {change} WHERE records_received=1")
                self.assertFalse(complete(self.plan))
                self.world.spark.run("ROLLBACK TO s")
        self.world.spark.run("INSERT INTO metadata_query_manifests SELECT * FROM metadata_query_manifests LIMIT 1")
        self.assertFalse(complete(self.plan))  # one attempt too many

    def test_an_unusable_plan_starts_nothing(self):
        for pages, total in ((0, 0), (-1, 5), (2, None), (2, -1), ("2", 21), (True, 1)):
            with self.subTest(pages=pages, total=total):
                world = World()
                source = mock.Mock(plan_pages=lambda *args: mock.Mock(pages=pages, total_available=total))
                object.__setattr__(world.services, "adapter", lambda scope, day: source)
                self.assertIsInstance(world.night()["ingest_bronze"], StageFailed)
                self.assertEqual((world.calls, world.row().bronze_run_id, world.row().status), ([], None, st.FAILED))
                self.assertTrue(world.store.guard().free)


class Ownership(unittest.TestCase):
    def test_a_missing_row_never_releases_ownership(self):
        world, day = interrupted("bronze")
        world.ended, world.script["bronze"] = {"1"}, ["CRASH"]
        with self.assertRaises(RuntimeError):
            world.task("open_execution", day=day, job="2")
        self.assertIsNone(world.row(day=day))
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution", day=day, job="2")
        guard = world.store.guard()
        self.assertEqual((guard.execution_id, guard.job_run_id),
                         (world.execution(day=day).execution_id, "2"))

    def test_a_refusal_after_an_unsettled_attempt_keeps_ownership(self):
        world, day = interrupted("bronze")
        world.ended, world.script["bronze"] = {"1"}, ["CRASH"]
        with self.assertRaises(RuntimeError):
            world.task("open_execution", day=day, job="2")
        world.ended = set()  # the retry finds no proof any more
        with self.assertRaises(Refused):
            world.task("open_execution", day=day, job="2")
        self.assertEqual(world.store.guard().job_run_id, "2")

    def test_a_refusal_that_touched_nothing_gives_ownership_back(self):
        world = World()
        world.hold_gold("someone")
        self.assertIsInstance(world.night()["open_execution"], Refused)
        self.assertTrue(world.store.guard().free)  # it was free before
        world, day = interrupted("silver")
        world.ended = {"1"}
        world.hold_gold("someone")
        before = world.store.guard()
        self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
        after = world.store.guard()
        self.assertEqual((after.execution_id, after.job_run_id), (before.execution_id, before.job_run_id))

    def test_a_finished_recovery_with_an_open_review_frees_the_guard(self):
        world, day = interrupted("bronze")
        world.ended, world.script["bronze"] = {"1"}, [("FAILED", st.CRITICAL_BRONZE_FAILURE)]
        self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
        self.assertTrue(world.store.guard().free)  # every run is terminal, and the review needs it
        world.store.record_review(world.row().bronze_run_id, "checked")
        self.assertEqual(world.night(day=day, job="2"), {})

    def test_gold_that_still_holds_its_guard_is_unsettled(self):
        world = World()
        world.script["gold"] = [("FAILED", "GOLD_CRITICAL_DQ")]
        build = world.services.gold

        def held(run_id, **spec):
            world.hold_gold(run_id)
            build(run_id, **spec)
        object.__setattr__(world.services, "gold", held)
        world.night()
        self.assertEqual((world.row().status, world.row().error_code), (st.INTERRUPTED, "gold_ownership_unsettled"))
        self.assertFalse(world.store.guard().free)

    def test_a_closed_night_does_not_release_while_a_run_of_the_scope_is_open(self):
        world = World()
        world.script["bronze"] = ["PARTIAL"]
        world.night()
        world.store.acquire(world.store.guard(), world.row().execution_id, "1")
        world.spark.run("INSERT INTO metadata_pipeline_runs VALUES ('x','p','mock','GB','silver','RUNNING',NULL,1,1)")
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution")
        self.assertFalse(world.store.guard().free)

    def test_the_interrupted_night_itself_continues_without_any_proof(self):
        world, _ = interrupted("silver")
        tasks = ("transform_silver", "build_gold", "rehearse_publication")
        self.assertEqual(world.night(tasks=tasks, job="1"), {})
        self.assertEqual((world.asked, world.row().status), ([], st.COMPLETE))


class RetiredScopes(unittest.TestCase):
    def test_a_retired_or_unknown_scope_cannot_start(self):
        with mock.patch.object(context, "RETIRED_SCOPES", frozenset({SCOPE})):
            with self.assertRaisesRegex(context.ScopeNotConfigured, "retired"):
                World().execution()
        with mock.patch.object(context, "SCOPES", {}), self.assertRaises(context.ScopeNotConfigured):
            World().execution()

    def test_an_unfinished_night_of_a_retired_scope_stops_the_pipeline(self):
        for retired in (True, False):  # listed as retired, or only deleted
            for run_open in (True, False):
                with self.subTest(retired=retired, run_open=run_open):
                    world, day = interrupted("silver", "CRASH" if run_open else "LOST")
                    world.spark.run("UPDATE metadata_pipeline_executions SET scope_id='mock:GB:analyst'")
                    world.ended = {"1"}
                    calls = len(world.calls)
                    with mock.patch.object(context, "RETIRED_SCOPES",
                                           frozenset({"mock:GB:analyst"} if retired else ())):
                        error = world.night(day=day, job="2")["open_execution"]
                    self.assertIsInstance(error, Refused)
                    self.assertIn("retired" if retired else "unknown scope", str(error))
                    self.assertEqual((len(world.calls), world.row().status), (calls, st.INTERRUPTED))
                    self.assertEqual(world.store.guard().job_run_id, "1")


if __name__ == "__main__":
    unittest.main()
