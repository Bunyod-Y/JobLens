import unittest

from data_platform.orchestration import context, state as st
from data_platform.orchestration.stages import (ExecutionIncomplete, Refused, StageFailed,
                                                StageUnfinished)
from tests.orchestration.support import NOW, World, micros

CRITICAL = ("FAILED", st.CRITICAL_BRONZE_FAILURE)


class CompleteNight(unittest.TestCase):
    def setUp(self):
        self.world = World()

    def test_a_night_completes_in_order_and_releases_admission(self):
        self.assertEqual(self.world.night(), {})
        row = self.world.row()
        self.assertEqual([call[0] for call in self.world.calls], ["bronze", "silver", "gold", "publish"])
        self.assertEqual((row.status, row.error_code), (st.COMPLETE, None))
        self.assertEqual([row.run_id(stage) for stage in context.STAGES],
                         [context.stage_run_id(row.execution_id, stage, 0) for stage in context.STAGES])
        self.assertTrue(self.world.store.guard().free)
        self.assertEqual(row.publication["run_id"], row.gold_run_id)

    def test_gold_receives_evidence_from_durable_rows(self):
        self.world.night()
        row, spec = self.world.row(), self.world.called("gold")[0][3]["spec"]
        self.assertEqual(spec, {
            "as_of_at": "2026-12-30T22:00:05.000000Z", "period_start": "2026-12-23",
            "period_end": "2026-12-30", "bronze_run_id": row.bronze_run_id,
            "silver_run_id": row.silver_run_id, "dictionary_version": 1, "source_id": "mock",
            "country_code": "GB", "role_id": "data_engineer", "planned_pages": 2,
            "source_reported_total": 21, "stable_total": True})

    def test_service_configuration(self):
        self.world.night()
        _, _, mode, detail = self.world.called("bronze")[0]
        self.assertEqual((mode, detail["config"]["lookback_days"], detail["config"]["budget_identity"]),
                         ("SCHEDULED", 8, "nightly"))
        self.assertEqual(self.world.called("silver")[0][3]["config"]["dictionary_version"], 1)

    def test_replaying_a_complete_night_writes_nothing(self):
        self.world.night()
        writes, calls = len(self.world.spark.writes()), len(self.world.calls)
        self.assertEqual(self.world.night(job="2"), {})
        self.assertEqual((len(self.world.spark.writes()), len(self.world.calls)), (writes, calls))

    def test_the_plan_is_durable_before_the_service_runs(self):
        self.world.script["bronze"] = ["CRASH"]
        self.world.task("open_execution")
        with self.assertRaises(RuntimeError):
            self.world.task("ingest_bronze")
        self.assertEqual(self.world.row().plan, {
            "run_id": self.world.row().bronze_run_id, "pages": 2, "total": 21, "stable": None})

    def test_a_total_that_moves_during_the_fetch_is_not_stable(self):
        real, plans = self.world.services.adapter, []

        def moving(scope, day):
            source = real(scope, day)
            plan = source.plan_pages
            def changing(*args):
                found = plan(*args)
                plans.append(found)
                found.total_available += len(plans) - 1
                return found
            source.plan_pages = changing
            return source
        object.__setattr__(self.world.services, "adapter", moving)
        self.world.task("open_execution")
        self.world.task("ingest_bronze")
        self.assertIs(self.world.row().plan["stable"], False)

    def test_a_retry_compares_with_the_first_recorded_plan(self):
        self.world.script["bronze"] = ["CRASH"]
        self.world.task("open_execution")
        with self.assertRaises(RuntimeError):
            self.world.task("ingest_bronze")
        first = self.world.row().plan
        real = self.world.services.adapter

        def grown(scope, day):  # the source reports one posting more, now consistently
            source = real(scope, day)
            source.scenario["total_available"] = 22
            return source
        object.__setattr__(self.world.services, "adapter", grown)
        self.world.task("ingest_bronze")
        self.assertEqual(self.world.row().plan, {**first, "stable": False})


class Outcomes(unittest.TestCase):
    def test_every_outcome_stops_the_night_and_fails_the_job(self):
        cases = {"SUCCESS": (None, st.COMPLETE), "PARTIAL": (StageFailed, st.FAILED),
                 "FAILED": (StageFailed, st.FAILED), "BLOCKED": (StageFailed, st.FAILED),
                 "CANCELLED": (StageFailed, st.FAILED), "OPEN": (StageUnfinished, st.INTERRUPTED),
                 "CRASH": (RuntimeError, st.INTERRUPTED), "LOST": (RuntimeError, st.FAILED)}
        tasks = {"bronze": "ingest_bronze", "silver": "transform_silver", "gold": "build_gold"}
        for stage, task in tasks.items():
            for outcome, (error, status) in cases.items():
                with self.subTest(stage=stage, outcome=outcome):
                    world = World()
                    world.script[stage] = [outcome]
                    errors = world.night()
                    self.assertEqual(world.row().status, status)
                    self.assertTrue(world.store.guard().free)
                    if error is None:
                        self.assertEqual(errors, {})
                        continue
                    self.assertIsInstance(errors[task], error)
                    self.assertIsInstance(errors["close_execution"], ExecutionIncomplete)
                    later = list(tasks)[list(tasks).index(stage) + 1:] + ["publish"]
                    self.assertFalse([name for name in later if world.called(name)])

    def test_gold_that_is_not_ready_is_not_published(self):
        world = World()
        world.ready = False
        self.assertIsInstance(world.night()["build_gold"], StageFailed)
        self.assertEqual((world.row().status, world.called("publish")), (st.FAILED, []))

    def test_readiness_lost_before_closing_fails_the_night(self):
        world = World()
        for name in ("open_execution", "ingest_bronze", "transform_silver", "build_gold", "rehearse_publication"):
            world.task(name)
        world.ready = False
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution")
        self.assertEqual(world.row().error_code, "gold_not_ready")

    def test_a_refused_rehearsal_leaves_gold_valid_and_fails_the_night(self):
        world = World()
        world.publication = {"status": "FAILED"}
        self.assertIsInstance(world.night()["rehearse_publication"], StageFailed)
        self.assertEqual((world.row().status, world.row().error_code), (st.FAILED, "publication_not_rehearsed"))
        self.assertEqual(world.store.stage_run(world.row().gold_run_id)["status"], "SUCCESS")
        # Repairing only the rehearsal is enough once the right is restored.
        world.publication["status"] = "PUBLISHED"
        self.assertEqual(world.night(tasks=("rehearse_publication",)), {})
        self.assertEqual((world.row().status, len(world.called("gold"))), (st.COMPLETE, 1))

    def test_a_checkpoint_of_another_run_stops_the_night(self):
        world = World()
        ingest = world.services.ingest
        def moved(*args):
            ingest(*args)
            world.spark.run("UPDATE metadata_checkpoints SET last_successful_run_id='other'")
        object.__setattr__(world.services, "ingest", moved)
        self.assertIsInstance(world.night()["ingest_bronze"], StageFailed)


class RetryAndRepair(unittest.TestCase):
    def setUp(self):
        self.world = World()

    def test_a_retried_stage_continues_the_same_run(self):
        for stage, task in (("bronze", "ingest_bronze"), ("silver", "transform_silver")):
            for outcome in ("CRASH", "LOST", "OPEN"):
                with self.subTest(stage=stage, outcome=outcome):
                    world = World()
                    world.script[stage] = [outcome]
                    world.task("open_execution")
                    if stage == "silver":
                        world.task("ingest_bronze")
                    with self.assertRaises(RuntimeError):
                        world.task(task)
                    world.task(task)
                    self.assertEqual(len({call[1] for call in world.called(stage)}), 1)
                    self.assertEqual(world.night(), {})

    def test_repair_of_a_closed_night_asks_for_admission_again(self):
        self.world.script["silver"] = ["CRASH"]
        self.world.night()
        self.assertEqual(self.world.row().status, st.INTERRUPTED)
        # Lakeflow repairs only the failed tasks: the opening task does not run again.
        errors = self.world.night(tasks=("transform_silver", "build_gold", "rehearse_publication"))
        self.assertEqual((errors, self.world.row().status), ({}, st.COMPLETE))
        self.assertEqual(len(self.world.called("bronze")), 1)

    def test_a_terminal_stage_needs_a_higher_generation(self):
        self.world.script["silver"] = ["FAILED"]
        self.world.night()
        first = self.world.row().silver_run_id
        self.assertIsInstance(self.world.night(tasks=("transform_silver",))["transform_silver"], StageFailed)
        self.assertEqual(len(self.world.called("silver")), 1)
        errors = self.world.night(tasks=("transform_silver", "build_gold", "rehearse_publication"), generation="1")
        row = self.world.row()
        self.assertEqual((errors, row.status), ({}, st.COMPLETE))
        self.assertNotEqual(row.silver_run_id, first)
        self.assertEqual(row.generations, {"bronze": 0, "silver": 1, "gold": 1})
        self.assertEqual(len(self.world.called("bronze")), 1)  # success is never replaced

    def test_a_request_interrupted_by_a_crash_needs_a_new_bronze_run(self):
        self.world.script["bronze"] = ["CRASH_IN_REQUEST"]
        self.world.task("open_execution")
        with self.assertRaises(RuntimeError):
            self.world.task("ingest_bronze")
        # The recovered run ends SUCCESS, but Gold could never accept its request evidence.
        errors = self.world.night(tasks=("ingest_bronze",))
        self.assertIsInstance(errors["ingest_bronze"], StageFailed)
        first = self.world.row().bronze_run_id
        self.assertEqual(self.world.store.stage_run(first)["status"], "SUCCESS")
        self.assertIsInstance(self.world.night(tasks=("ingest_bronze",))["ingest_bronze"], StageFailed)
        self.assertEqual(self.world.called("silver"), [])
        tasks = ("ingest_bronze", "transform_silver", "build_gold", "rehearse_publication")
        self.assertEqual(self.world.night(tasks=tasks, generation="1"), {})
        self.assertNotEqual(self.world.row().bronze_run_id, first)
        self.assertEqual(self.world.called("gold")[0][3]["spec"]["bronze_run_id"], self.world.row().bronze_run_id)

    def test_a_night_closed_before_readiness_could_be_read_completes_in_the_closing_task(self):
        for name in ("open_execution", "ingest_bronze", "transform_silver", "build_gold", "rehearse_publication"):
            self.world.task(name)
        self.world.ready = False
        with self.assertRaises(ExecutionIncomplete):
            self.world.task("close_execution")
        with self.assertRaises(ExecutionIncomplete):  # still not ready: nothing is admitted again
            self.world.task("close_execution")
        self.assertTrue(self.world.store.guard().free)
        self.world.ready = True
        self.assertEqual(self.world.task("close_execution").status, st.COMPLETE)
        self.assertTrue(self.world.store.guard().free)

    def test_gold_that_lost_readiness_asks_for_a_new_label(self):
        self.world.publication = {"status": "FAILED"}
        self.world.night()
        self.world.ready = False
        for task in ("build_gold", "rehearse_publication"):
            with self.subTest(task=task):
                error = self.world.night(tasks=(task,), generation="1")[task]
                self.assertIsInstance(error, StageFailed)
                self.assertIn("new label", str(error))
        self.assertEqual((len(self.world.called("gold")), len(self.world.called("publish"))), (1, 1))

    def test_a_repair_with_another_label_or_date_starts_no_night(self):
        self.world.script["silver"] = ["CRASH"]
        self.world.night()
        old = self.world.row()
        for change in ({"label": "manual"}, {"day": "2026-12-30"}):
            with self.subTest(change):
                error = self.world.night(tasks=("transform_silver",), **change)["transform_silver"]
                self.assertIsInstance(error, Refused)
                self.assertEqual(self.world.row(), old)
        self.assertEqual(self.world.night(tasks=("transform_silver", "build_gold", "rehearse_publication")), {})

    def test_a_crashed_gold_build_waits_for_the_gold_runbook(self):
        self.world.script["gold"] = ["CRASH"]
        self.world.night()
        gold = self.world.row().gold_run_id
        self.world.spark.run("UPDATE metadata_gold_writer_guard SET owner='t', run_id=:r", r=gold)
        self.assertIsInstance(self.world.night(tasks=("build_gold",))["build_gold"], Refused)
        self.assertEqual(len(self.world.called("gold")), 1)
        self.world.spark.run("UPDATE metadata_gold_writer_guard SET owner=NULL, run_id=NULL")
        self.assertEqual(self.world.night(tasks=("build_gold", "rehearse_publication")), {})
        self.assertEqual({call[1] for call in self.world.called("gold")}, {gold})

    def test_changed_configuration_is_refused(self):
        self.world.script["silver"] = ["CRASH"]
        self.world.night()
        self.world.spark.run("UPDATE metadata_pipeline_executions SET config_sha256='old'")
        self.assertIsInstance(self.world.night(tasks=("transform_silver",))["transform_silver"], Refused)

    def test_closing_can_be_retried_after_a_crash_between_verdict_and_release(self):
        for name in ("open_execution", "ingest_bronze", "transform_silver", "build_gold", "rehearse_publication"):
            self.world.task(name)
        def outage(text):
            if "orchestration_guard SET" in text:
                raise RuntimeError("outage")
        self.world.spark.before = outage
        with self.assertRaises(RuntimeError):
            self.world.task("close_execution")
        self.world.spark.before = None
        self.assertEqual(self.world.task("close_execution").status, st.COMPLETE)
        self.assertTrue(self.world.store.guard().free)


class Overlap(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.world.task("open_execution", job="1")

    def test_another_execution_is_refused_while_the_first_runs(self):
        before = self.world.store.guard()
        errors = self.world.night(label="manual", job="2")
        self.assertIsInstance(errors["open_execution"], Refused)
        self.assertIsInstance(errors["close_execution"], ExecutionIncomplete)
        self.assertEqual((self.world.store.guard(), self.world.calls), (before, []))
        self.assertIsNone(self.world.row(label="manual"))
        self.assertEqual(self.world.night(job="1"), {})

    def test_the_same_night_in_a_second_job_run_is_refused(self):
        errors = self.world.night(job="2")
        self.assertIsInstance(errors["open_execution"], Refused)
        self.assertEqual((self.world.row().status, self.world.row().job_run_id), (st.OPEN, "1"))

    def test_admission_moves_on_only_with_proof_that_the_owner_ended(self):
        self.world.ended = None  # the Jobs API cannot answer
        self.assertIsInstance(self.world.night(label="manual", job="2")["open_execution"], Refused)
        self.world.ended = {"1"}
        self.assertEqual(self.world.night(label="manual", job="2"), {})
        self.assertEqual(self.world.row().status, st.RECOVERED_DATA_ONLY)

    def test_the_owner_is_asked_again_after_admission(self):
        self.world.ended = {"1"}
        def repaired(text):  # job run 1 is repaired just before job run 2 takes the guard
            if "orchestration_guard SET generation" in text:
                self.world.spark.before, self.world.ended = None, set()
        self.world.spark.before = repaired
        with self.assertRaises(Refused):
            self.world.task("open_execution", job="2")
        self.assertEqual((self.world.row().job_run_id, self.world.store.guard().free), ("1", True))
        self.assertEqual(self.world.night(job="1"), {})

    def test_a_stage_stops_once_another_execution_was_admitted(self):
        self.world.store.acquire(self.world.store.guard(), "another", "2")
        with self.assertRaises(Refused):
            self.world.task("ingest_bronze", job="1")
        self.assertEqual((self.world.calls, self.world.store.guard().execution_id), ([], "another"))

    def test_a_closed_night_moves_to_a_second_job_run_only_with_proof(self):
        for outcome, generation in (("PARTIAL", "1"), ("CRASH", "0")):
            with self.subTest(outcome=outcome):
                world = World()
                world.script["bronze"] = [outcome]
                world.night(job="1")
                self.assertIsInstance(world.night(job="2", generation=generation)["open_execution"], Refused)
                self.assertEqual(world.row().job_run_id, "1")
                world.ended = {"1"}
                self.assertEqual(world.night(job="2", generation=generation), {})

    def test_a_job_run_databricks_forgot_needs_an_operator_statement(self):
        self.world.ended = None
        with self.assertRaises(ValueError):
            self.world.store.record_job_run_ended("1", " ")
        with self.assertRaises(ValueError):
            self.world.store.record_job_run_ended("x", "gone")
        with self.assertRaises(st.StateConflict):  # held by job run 1, not 5
            self.world.store.record_job_run_ended("5", "gone")
        self.world.store.record_job_run_ended("1", "older than the retention of job runs")
        self.assertEqual(self.world.night(label="manual", job="2"), {})
        self.assertEqual(self.world.row().status, st.RECOVERED_DATA_ONLY)

    def test_a_statement_never_overrules_the_jobs_api(self):
        self.world.store.record_job_run_ended("1", "mistaken")
        self.world.ended = set()  # Databricks says it is still active
        self.assertIsInstance(self.world.night(label="manual", job="2")["open_execution"], Refused)

    def test_a_lost_admission_race_writes_no_execution(self):
        self.world.ended = {"1"}
        def rival(text):
            if "orchestration_guard SET generation" in text:
                self.world.spark.before = None
                self.world.spark.run("UPDATE metadata_orchestration_guard SET generation=generation+1, "
                                     "execution_id='rival', job_run_id='3'")
        self.world.spark.before = rival
        with self.assertRaises(st.StateConflict):
            self.world.task("open_execution", label="manual", job="2")
        self.assertIsNone(self.world.row(label="manual"))
        self.assertEqual(self.world.store.guard().execution_id, "rival")


class EarlierNights(unittest.TestCase):
    def interrupted(self, stage):
        world = World()
        world.script[stage] = ["CRASH"]
        world.night(job="1")
        self.assertEqual(world.row().status, st.INTERRUPTED)
        return world, world.row(), world.tomorrow()

    def test_an_interrupted_bronze_or_silver_run_is_finished_first(self):
        for stage in ("bronze", "silver"):
            with self.subTest(stage=stage):
                world, old, day = self.interrupted(stage)
                world.ended = {"1"}
                calls = len(world.calls)
                self.assertEqual(world.night(day=day, job="2"), {})
                recovered = world.calls[calls]
                self.assertEqual(recovered[:3], (stage, old.run_id(stage), "RECOVERY"))
                if stage == "bronze":  # the original night's postings, not tonight's
                    self.assertEqual(recovered[3]["name"], "nightly-2026-12-31")
                self.assertEqual(world.row().status, st.RECOVERED_DATA_ONLY)
                self.assertEqual(world.row(day=day).status, st.COMPLETE)
                self.assertFalse([c for c in world.called("gold") if c[1] == old.gold_run_id and c[1]])

    def test_nothing_is_recovered_without_proof(self):
        for ended in (set(), None):
            with self.subTest(ended=ended):
                world, old, day = self.interrupted("silver")
                world.ended = ended
                calls = len(world.calls)
                self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
                self.assertEqual((len(world.calls), world.row(), world.asked[-1]), (calls, old, "1"))
                self.assertTrue(world.store.guard().free)

    def test_an_unfinished_gold_build_is_never_taken_over(self):
        for held in (True, False):
            with self.subTest(guard_held=held):
                world, old, day = self.interrupted("gold")
                world.ended = {"1"}
                if held:
                    world.spark.run("UPDATE metadata_gold_writer_guard SET owner='t', run_id=:r", r=old.gold_run_id)
                calls = len(world.calls)
                self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
                self.assertEqual((len(world.calls), world.row()), (calls, old))

    def test_a_run_started_with_another_configuration_is_never_continued(self):
        world, old, day = self.interrupted("bronze")
        world.ended = {"1"}
        world.spark.run("UPDATE metadata_pipeline_executions SET config_sha256='old'")
        calls = len(world.calls)
        self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
        self.assertEqual(len(world.calls), calls)

    def test_a_run_of_unknown_origin_is_never_touched(self):
        world = World()
        world.spark.run("INSERT INTO metadata_pipeline_runs VALUES "
                        "('stranger','x','mock','GB','data_engineer','RUNNING',NULL,NULL,1)")
        self.assertIsInstance(world.night()["open_execution"], Refused)
        self.assertEqual(world.calls, [])

    def test_every_earlier_run_is_checked_before_any_is_continued(self):
        world, old, day = self.interrupted("bronze")
        world.ended = {"1"}
        world.spark.run("INSERT INTO metadata_pipeline_runs VALUES "
                        "('stranger','x','mock','GB','silver','RUNNING',NULL,NULL,:at)", at=micros(NOW) + 10 ** 12)
        calls = len(world.calls)
        self.assertIsInstance(world.night(day=day, job="2")["open_execution"], Refused)
        self.assertEqual(len(world.calls), calls)

    def test_a_recovery_that_does_not_finish_blocks_the_new_night(self):
        world, _, day = self.interrupted("silver")
        world.ended, world.script["silver"] = {"1"}, ["OPEN"]
        self.assertIsInstance(world.night(day=day, job="2")["open_execution"], StageUnfinished)
        self.assertTrue(world.store.guard().free)
        self.assertEqual(world.night(day=day, job="2"), {})

    def test_an_overtaken_night_cannot_be_repaired(self):
        world, _, day = self.interrupted("silver")
        world.ended = {"1"}
        world.night(day=day, job="2")
        self.assertIsInstance(world.night(tasks=("build_gold",), job="1")["build_gold"], Refused)
        self.assertEqual(world.row().status, st.RECOVERED_DATA_ONLY)

    def test_a_failed_night_cannot_be_repaired_after_a_later_one(self):
        world = World()
        world.script["bronze"] = ["PARTIAL"]
        world.night(job="1")
        day = world.tomorrow()
        self.assertEqual(world.night(day=day, job="2"), {})  # incomplete data does not stop the next night
        self.assertEqual(world.asked, [])                    # and needs no recovery
        errors = world.night(tasks=("ingest_bronze",), job="1", generation="1")
        self.assertIsInstance(errors["ingest_bronze"], Refused)
        self.assertEqual(world.row().status, st.FAILED)

    def test_a_missed_night_is_not_backfilled(self):
        world = World()
        self.assertIsInstance(world.night(day="2026-12-29")["open_execution"], context.InvalidParameters)
        self.assertEqual(world.spark.writes(), [])


class CrashAnywhere(unittest.TestCase):
    """The process dies right before or right after each durable write of a night."""

    def crashed(self, number, after):
        world, writes = World(), []

        def kill(text):
            if len(writes) >= number:
                raise RuntimeError("the process is gone")
            if not text.lstrip().startswith("SELECT"):
                writes.append(text)
                if len(writes) == number and not after:
                    raise RuntimeError("the process is gone")
        world.spark.before = kill
        try:
            for name in ("open_execution", "ingest_bronze", "transform_silver", "build_gold",
                         "rehearse_publication", "close_execution"):
                world.task(name)
        except RuntimeError:
            pass
        world.spark.before = None
        return world, len(writes)

    def test_a_repair_or_the_next_night_always_recovers(self):
        world, total = self.crashed(10 ** 6, after=False)
        self.assertEqual(world.row().status, st.COMPLETE)
        self.assertEqual(total, 10)
        every = ("open_execution", "ingest_bronze", "transform_silver", "build_gold", "rehearse_publication")
        for number in range(1, total + 1):
            for after in (False, True):
                with self.subTest(write=number, after=after, by="repair"):
                    world, _ = self.crashed(number, after)
                    self.assertEqual(world.night(tasks=every, job="1"), {})
                    self.assertEqual(world.row().status, st.COMPLETE)
                    self.assertTrue(world.store.guard().free)
                    for stage in context.STAGES:  # never a second run for the same stage
                        self.assertEqual({call[1] for call in world.called(stage)}, {world.row().run_id(stage)})
                with self.subTest(write=number, after=after, by="next night"):
                    world, _ = self.crashed(number, after)
                    world.ended = {"1"}
                    day = world.tomorrow()
                    self.assertEqual(world.night(day=day, job="2"), {})
                    self.assertTrue(world.store.guard().free)
                    old = world.row()
                    self.assertIn(None if old is None else old.status, (None, st.COMPLETE, st.RECOVERED_DATA_ONLY))


class CriticalBronzeFailure(unittest.TestCase):
    def setUp(self):
        self.world = World()
        self.world.script["bronze"] = [CRITICAL]
        self.world.night(job="1")

    def test_later_nights_wait_for_a_review(self):
        day = self.world.tomorrow()
        self.assertIsInstance(self.world.night(day=day, job="2")["open_execution"], Refused)
        self.world.store.record_review(self.world.row().bronze_run_id, "checked")
        self.assertEqual(self.world.night(day=day, job="2"), {})

    def test_the_same_night_waits_too(self):
        errors = self.world.night(tasks=("ingest_bronze",), generation="1")
        self.assertIsInstance(errors["ingest_bronze"], Refused)
        self.world.store.record_review(self.world.row().bronze_run_id, "checked")
        tasks = ("ingest_bronze", "transform_silver", "build_gold", "rehearse_publication")
        self.assertEqual(self.world.night(tasks=tasks, generation="1"), {})

    def test_a_retry_or_repair_inside_an_admitted_night_waits_too(self):
        for crashes, closed in ((3, True), (0, False)):
            with self.subTest(crashes=crashes, closed=closed):
                world = World()
                world.script["bronze"] = ["CRASH"] * crashes + [CRITICAL]
                world.task("open_execution")
                for _ in range(crashes):
                    with self.assertRaises(RuntimeError):
                        world.task("ingest_bronze")
                if closed:
                    with self.assertRaises(ExecutionIncomplete):
                        world.task("close_execution")
                with self.assertRaises(StageFailed):  # the run ends critical in this attempt
                    world.task("ingest_bronze", generation="1" if closed else "0")
                with self.assertRaises(Refused):      # its retry must not start a replacement
                    world.task("ingest_bronze", generation="1")
                self.assertEqual(len({call[1] for call in world.called("bronze")}), 1)
                with self.assertRaises(ExecutionIncomplete):
                    world.task("close_execution", generation="1")
                world.store.record_review(world.row().bronze_run_id, "checked")
                tasks = ("ingest_bronze", "transform_silver", "build_gold", "rehearse_publication")
                self.assertEqual(world.night(tasks=tasks, generation="1"), {})

    def test_a_failure_found_while_recovering_stops_the_new_night(self):
        world = World()
        world.script["bronze"] = ["CRASH", CRITICAL]
        world.night(job="1")
        world.ended = {"1"}
        self.assertIsInstance(world.night(day=world.tomorrow(), job="2")["open_execution"], Refused)
        self.assertTrue(world.store.guard().free)


if __name__ == "__main__":
    unittest.main()
