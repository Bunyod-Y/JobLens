"""The whole campaign against local stand-ins: real orchestrator, publisher, health check and
driver. Only the Databricks layer and the data stages are replaced."""
import builtins
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import timedelta
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest import mock

from data_platform.orchestration import stages, state as st, termination as tm
from data_platform.publishing import delta_adapters as da
from data_platform.publishing.guard import TERMINATION_CONFIRMED
from tests.orchestration.durable_support import DurableWorld
from tests.publishing.delta_support import DeltaError
from tests.publishing_runtime import probes
from tests.runtime_campaign import driver, origins, platform as real, run, steps
from tests.runtime_campaign.test_driver import _init_clean_repo
from tests.runtime_campaign.test_probes import CampaignFakeDelta

COMMIT = "a" * 40  # what the stand-in records as deployed commit
PROBES = {"provision": {"publisher_guard": {"constraints": [1, 2]}}, "compatibility": ["ok"] * 50,
          "logger_hygiene": {"failed_statements": 2, "control_logged": True},
          "unknown_outcome": {"interrupted": True, "landed": False, "condition": None}}


REAL_IMPORTS = """
import ast, sys
root, name, front = sys.argv[1:]
sys.path.insert(0, root)
from tests.runtime_campaign import origins
file = root + "/" + name
tree = ast.parse(open(file, encoding="utf-8").read())
keep = [node for node in tree.body if isinstance(node, (ast.Import, ast.ImportFrom)) or ast.unparse(node).startswith(("sys.", "require_checkout"))]
split = next(i for i, node in enumerate(keep) if "sys.path.insert" in ast.unparse(node)) + 1
run = lambda nodes: exec(compile(ast.Module(nodes, []), file, "exec"), space)
space = {"__file__": file, "__name__": "campaign"}
try:
    with origins.only(root) as finder:
        run(keep[:split])
        if front:
            sys.path.insert(0, front)
        run(keep[split:])
    good, bad = origins.loaded(root)
    assert not bad and any(item.endswith(".fixtures") for item in good), (good, bad)
    print("candidate")
except origins.CheckoutMismatch:
    print("refused")
"""


class LocalPlatform:
    """The interface of DatabricksPlatform over one DurableWorld. Runs a night when asked to wait."""

    def __init__(self, test):
        self.world = DurableWorld(test)
        self.definition = {"tasks": sorted(stages.TASKS), "commits": [COMMIT], "paused": True, "alerts": 1, "active_runs": 0}
        self.nights, self.results, self.proof, self.production, self.started = {}, {}, True, {}, []
        self.history = [
            {"task": task, "text": "MERGE ... quality_result_id", "start_ms": 1, "end_ms": 2}
            for task in ("ingest_bronze", "transform_silver")] + [
            {"task": "build_gold", "text": "DESCRIBE HISTORY {name}", "start_ms": 10 + number // 8, "end_ms": 12 + number // 8}
            for number in range(26)]
        self.repairs, self.broken_repair = [], False
        self.log, self.pause = "health OK", lambda seconds: None
        self.closed, self.keys, self.stop_in_wait = False, {}, None

    def spark(self):
        return self.world.spark

    second = spark
    answers = True

    def reachable(self):
        return self.answers

    def now(self):
        return self.world.now

    def close(self):
        self.closed = True

    def job(self):
        return dict(self.definition)

    def apply(self, statement):
        if "VOLUME" not in statement and "operational_health" not in statement:
            self.world.spark.setup(statement) if "CREATE" in statement else None

    def constraints(self, table):
        return list(probes.EXPECTED_CONSTRAINTS[table.split("metadata_")[1]])

    def volume_exists(self):
        return True

    def together(self, action):
        return [dict(worker=worker, execution=worker, won=worker == "A", unlisted_conflicts=[]) for worker in "AB"]

    def interrupted(self, action):
        raise AssertionError("the probe is replaced")

    # ----- nights --------------------------------------------------------------------------

    def start_night(self, night, key):
        if key in self.keys:
            return self.keys[key]
        run_id = self.keys[key] = str(len(self.nights) + 1)
        self.nights[run_id] = dict(day=night["logical_date"], label=night["label"], job=run_id)
        self.started.append(night["label"].split("-")[0])
        self.interrupt_here(("started", run_id))
        return run_id

    def finish(self, run_id, tasks=None):
        with redirect_stdout(io.StringIO()):
            errors = self.world.night(tasks=tasks, **self.nights[run_id])
        first = next(iter(errors.values()), None)
        failed = list(errors)
        self.results[run_id] = {"result": "FAILED" if errors else "SUCCESS", "failed": failed,
                                "error": f"{type(first).__name__}: {first}" if first else ""}
        self.world.now += timedelta(minutes=1)

    def result(self, run_id):
        return self.results[run_id]["result"] if run_id in self.results else None

    def interrupt_here(self, point):
        """The local process ends once at this point; Databricks goes on."""
        if self.stop_in_wait == point:
            self.stop_in_wait = None
            raise KeyboardInterrupt()

    def wait(self, run_id):
        self.interrupt_here(("before", run_id))
        if run_id not in self.results:
            self.finish(run_id)
        self.interrupt_here(("after", run_id))
        return self.results[run_id]

    def wait_for_task(self, run_id, key):
        for name in stages.TASKS:
            if name == key:
                self.world.script["silver"] = ["CRASH"]
                try:
                    self.world.task(name, **self.nights[run_id])
                except RuntimeError:
                    return
            self.world.task(name, **self.nights[run_id])

    def cancel(self, run_id):
        self.interrupt_here(("cancel", run_id))
        self.results[run_id] = {"result": "CANCELED", "failed": [], "error": ""}
        if self.proof:
            self.world.ended.add(run_id)
        else:
            self.world.evidence[run_id] = tm.Evidence(tm.TERMINATED, tm.UNVERIFIED,
                                                      "a running statement cannot be attributed", 1)
        self.interrupt_here(("cancelled", run_id))

    def repair(self, run_id):
        del self.results[run_id]
        self.nights[run_id]["job"] = run_id
        self.repairs.append(run_id)
        if self.broken_repair:
            self.results[run_id] = {"result": "FAILED", "failed": ["transform_silver"], "error": "x"}
        else:
            self.finish(run_id, tasks=("transform_silver", "build_gold", "rehearse_publication"))
        self.interrupt_here(("repair", run_id))

    def repair_count(self, run_id):
        return self.repairs.count(run_id)

    def seconds(self, run_id):
        return 1100

    def output(self, run_id):
        return self.log

    def statements(self, run_id):
        return self.history

    def latest_health(self):
        return self.world.latest.read_text(encoding="utf-8")

    def status(self):
        return "CRITICAL", "OK schedule PAUSED; CRITICAL no live snapshot"


class CampaignCase(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name) / "repo"
        self.root.mkdir()
        self.receipts = Path(folder.name) / "receipts"
        self.commit = _init_clean_repo(self.root)
        self.campaign = probes.allocate()
        self.config = driver.CampaignConfig(self.campaign, self.receipts, "joblens.test", "TEST",
                                            driver.approval_phrase(self.campaign), self.root)
        self.platform = LocalPlatform(self)
        for name, value in PROBES.items():
            self.replace(probes, name, lambda *_, value=value, **__: value)
        self.replace(probes, "preflight", lambda spark: {"pipeline_executions.exists": True})
        self.replace(probes, "ready", lambda spark: None)
        self.replace(probes, "arm", lambda spark, campaign, kind: {"kind": kind})
        self.replace(probes, "judge", lambda spark, armed, outcomes: {
            "kind": armed["kind"], "winner": "A", "loser_error": "X", "loser_conflicts": []})
        self.replace(steps, "production_state", lambda spark: [
            {"target": name, "rows": self.platform.production.get(name, 0)} for name in steps.PRODUCTION])
        self.approved = steps.Steps._approved_checkout
        self.replace(steps.Steps, "_approved_checkout", lambda self: 1)  # the modules are not in the temporary checkout
        self.replace(steps.Steps, "integration_scripts", lambda self: {"test_bronze_ingestion": "35/35"})

    def replace(self, owner, name, value):
        patch = mock.patch.object(owner, name, value)
        patch.start()
        self.addCleanup(patch.stop)

    def run_campaign(self, **options):
        handlers = steps.Steps(self.platform, self.config, COMMIT, alert_confirmed=True).handlers()
        return driver.run_campaign(self.config, handlers, **options)

    def summary(self, name):
        return driver.read_summary(self.config, name)

    def receipt(self, name):
        spec = next(spec for spec in driver.STEPS if spec.name == name)
        return json.loads(driver.receipt_path(self.receipts, self.campaign, spec).read_text(encoding="utf-8"))


class WholeCampaign(CampaignCase):
    def test_all_steps_with_a_successful_takeover_need_four_job_runs(self):
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at, len(report.executed_steps)), ("PASS", None, 16))
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled", "takeover"])
        takeover, second = self.summary("cancelled_takeover"), self.summary("night_two")
        self.assertEqual((takeover["outcome"], second["repaired"]), ("TAKEN_OVER", False))
        self.assertEqual(second["job_run"], takeover["takeover"]["job_run"])
        self.assertEqual(self.summary("probes_contention")["races"], 18)
        self.assertEqual(self.summary("revocation")["purge_pending"], True)
        self.assertEqual(self.receipt("cancelled_takeover")["not_checked"], [])

    def test_a_refused_takeover_is_safe_and_the_repaired_run_becomes_the_second_night(self):
        self.platform.proof = False
        self.assertEqual(self.run_campaign().status, "PASS")
        takeover, second = self.summary("cancelled_takeover"), self.summary("night_two")
        self.assertEqual((takeover["outcome"], takeover["reason"], second["repaired"]),
                         ("REFUSED_SAFELY", "a running statement cannot be attributed", True))
        self.assertEqual(second["job_run"], takeover["cancelled"]["job_run"])
        self.assertEqual(self.receipt("cancelled_takeover")["not_checked"], ["a successful automatic takeover"])

    def test_a_process_that_ends_inside_a_night_finds_its_run_again(self):
        for proof, points in ((True, [(point, run_id) for run_id in "1234" for point in ("started", "before", "after")
                                      if run_id != "3" or point == "started"] + [("cancel", "3"), ("cancelled", "3")]),
                              (False, [("cancelled", "3"), ("after", "4"), ("repair", "3"), ("after", "3")])):
            for point in points:
                with self.subTest(proof=proof, point=point):
                    self.setUp()
                    self.platform.proof, self.platform.stop_in_wait = proof, point
                    with self.assertRaises(KeyboardInterrupt):
                        self.run_campaign()
                    report = self.run_campaign()
                    self.assertEqual((report.status, report.stopped_at), ("PASS", None))
                    self.assertEqual(self.platform.started, ["one", "conflict", "cancelled", "takeover"])
                    self.assertEqual(self.platform.repairs, [] if proof else ["3"])
                    self.assertEqual(self.summary("night_two")["repaired"], not proof)

    def test_the_run_of_a_takeover_is_found_again_when_only_its_start_reached_databricks(self):
        self.platform.stop_in_wait = ("started", "4")
        with self.assertRaises(KeyboardInterrupt):
            self.run_campaign()
        self.platform.finish("4")  # it completes and moves the pointer before the command is repeated
        self.assertEqual(self.run_campaign().status, "PASS")
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled", "takeover"])

    def test_a_failed_repair_is_reported_and_not_repeated_after_an_interruption(self):
        self.platform.proof, self.platform.broken_repair, self.platform.stop_in_wait = False, True, ("repair", "3")
        with self.assertRaises(KeyboardInterrupt):
            self.run_campaign()
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at, self.platform.repairs), ("FAIL", "night_two", ["3"]))

    def test_the_same_command_twice_does_not_pass_its_stop(self):
        for name, started in (("probes_unknown_outcome", 0), ("revocation", 4)):
            for _ in range(2):
                self.assertEqual(self.run_campaign(stop_after=name).status, "PASS")
                self.assertEqual(len(self.platform.started), started)
        self.assertFalse(list(self.receipts.glob("*integration_scripts*")))

    def test_a_computer_that_slept_does_not_fail_a_night(self):
        """The local clock counts the sleep. The job run says how long it really took."""
        clock = [0.0]
        wait = self.platform.wait

        def slept(run_id):
            clock[0] += 3 * 3600
            return wait(run_id)
        self.platform.wait = slept
        self.assertEqual(self.run_campaign(timer=lambda: clock[0]).status, "PASS")
        self.assertEqual([self.receipt(name)["elapsed_seconds"] for name in ("night_one", "cancelled_takeover")],
                         [1100, 2200])

    def test_a_night_that_was_too_slow_still_fails(self):
        self.platform.seconds = lambda run_id: 1801
        report = self.run_campaign()
        self.assertEqual((report.stopped_at, self.receipt("night_one")["error_code"]),
                         ("night_one", "STEP_TIMEOUT_EXCEEDED"))

    def ready_for_rollback(self):
        self.assertEqual(self.run_campaign(stop_after="night_two").status, "PASS")

    def test_a_rollback_that_was_done_before_the_receipt_is_accepted(self):
        self.ready_for_rollback()
        with mock.patch.object(steps.Steps, "_guards_free", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.run_campaign()
        self.assertEqual(self.run_campaign().status, "PASS")
        self.assertEqual(self.summary("rollback")["states"], ["PUBLISHED", "SUPERSEDED"])

    def test_an_interrupted_rollback_or_revocation_pauses_until_the_operator_acted(self):
        for name in ("rollback", "revocation"):
            for number in range(2, 7):  # the first write is the acquisition of the guard
                with self.subTest(step=name, write=number):
                    self.setUp()
                    self.ready_for_rollback()
                    if name == "revocation":
                        self.run_campaign(stop_after="rollback")
                    spark = self.platform.world.spark
                    spark.count, spark.fault = 0, {number: "interrupt"}
                    with self.assertRaises(KeyboardInterrupt):
                        self.run_campaign()
                    spark.fault = {}
                    report = self.run_campaign()
                    self.assertEqual((report.status, report.stopped_at), ("PAUSED", name))
                    self.assertIn("section 7", report.pause_reason)
                    guard = da.open_delta_control(spark).guard
                    state = guard.inspect()
                    guard.force_release(generation=state["generation"], token=state["owner"]["token"],
                                        holder=state["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)
                    self.assertEqual(self.run_campaign().status, "PASS")

    def test_a_rollback_needs_the_second_snapshot_to_be_live(self):
        self.ready_for_rollback()
        first = self.summary("night_one")["snapshot"]
        steps.Steps(self.platform, self.config, COMMIT)._publisher().rollback(first, reason="somebody else")
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at), ("FAIL", "rollback"))

    def test_the_command_without_the_confirmation_pauses_and_loses_nothing(self):
        handlers = steps.Steps(self.platform, self.config, COMMIT, alert_confirmed=False).handlers()
        report = driver.run_campaign(self.config, handlers)
        self.assertEqual((report.status, report.stopped_at, len(report.executed_steps)), ("PAUSED", "test_alert", 13))
        report = self.run_campaign()
        self.assertEqual((report.status, len(report.executed_steps)), ("PASS", 3))

    def test_a_campaign_continues_from_its_receipts_in_a_new_process(self):
        for name in ("probes_unknown_outcome", "failed_night", "cancelled_takeover", "revocation"):
            report = self.run_campaign(stop_after=name)
            self.assertEqual((report.status, report.executed_steps[-1]), ("PASS", name))
        self.assertEqual(self.run_campaign().status, "PASS")
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled", "takeover"])

    def test_every_step_has_a_handler_and_the_budget_is_documented(self):
        self.assertEqual(set(steps.Steps(None, self.config, COMMIT).handlers()), {spec.name for spec in driver.STEPS})
        self.assertEqual([spec.order for spec in driver.STEPS], list(range(1, 17)))
        manifest = (Path(__file__).resolve().parents[2] / "docs" / "phase_9_runtime_manifest.md").read_text("utf-8")
        for spec in driver.STEPS:
            self.assertRegex(manifest, rf"\| {spec.order} \| `{spec.name}` \| {spec.max_duration_seconds // 60} ")


class Expectations(CampaignCase):
    """A step fails when the thing it is there for is not true."""

    def stops(self, name, code="ValueError", status="FAIL"):
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at, self.receipt(name)["error_code"]), (status, name, code))

    def test_preflight(self):
        good = dict(self.platform.definition)
        for change in ({"commits": ["b" * 40]}, {"paused": False}, {"tasks": ["x"]}, {"active_runs": 1}, {"commits": []},
                       {"alerts": 0}):
            self.platform.definition = {**good, **change}
            with self.subTest(change=change), self.assertRaises(ValueError):
                steps.Steps(self.platform, self.config, COMMIT).preflight()
        self.platform.definition = good
        self.platform.world.hold_gold("x")
        with self.assertRaises(ValueError):
            steps.Steps(self.platform, self.config, COMMIT).preflight()

    def test_an_unlisted_conflict_blocks(self):
        self.platform.together = lambda action: [
            dict(worker="A", won=True, unlisted_conflicts=[]), dict(worker="B", won=False, unlisted_conflicts=["DELTA_NEW"])]
        self.stops("probes_contention", "UNLISTED_DELTA_CONFLICT", "BLOCKED")

    def test_an_unlisted_name_raised_by_one_session_reaches_the_receipt_with_the_verdicts(self):
        """As probes.contend raises it, beside an ordinary failure of the other session."""
        def together(action):
            if len(judged) < 4:
                return [dict(worker=worker, unlisted_conflicts=[]) for worker in "AB"]
            found = real.DatabricksPlatform("TEST", NS())
            found._sessions = [spark, spark]
            return found.together(action)
        spark, judged, original = CampaignFakeDelta(), [], probes.judge
        self.replace(probes, "judge", lambda *args: judged.append(1) or original(*args))
        self.replace(probes, "contend", mock.Mock(side_effect=[
            TimeoutError(), probes.UnlistedConflict(["DELTA_NEW", "DELTA_NEW"])]))
        self.platform.together = together
        self.stops("probes_contention", "UNLISTED_DELTA_CONFLICT", "BLOCKED")
        receipt = self.receipt("probes_contention")
        self.assertEqual((receipt["unlisted_conflicts"], receipt["summary"]["races"], len(receipt["summary"]["verdicts"])),
                         (["DELTA_NEW"], 4, 4))

    def test_a_failed_race_keeps_the_verdicts_before_it(self):
        """Wherever the race fails: while it is armed, while it runs, or when it is judged."""
        for name in ("arm", "judge", "together"):
            with self.subTest(fails=name):
                self.setUp()
                owner = self.platform if name == "together" else probes
                real_call, calls = getattr(owner, name), []

                def broken(*args):
                    calls.append(1)
                    if len(calls) == 5:
                        raise RuntimeError("broken")
                    return real_call(*args)
                self.replace(owner, name, broken)
                self.stops("probes_contention", "RuntimeError")
                receipt = self.receipt("probes_contention")
                self.assertEqual((receipt["summary"]["races"], len(receipt["summary"]["verdicts"])), (4, 4))
                self.assertEqual(receipt["summary"]["kind"], probes.RACES[1])

    def test_a_cancellation_that_left_nothing_to_take_over_stops(self):
        def ended(run_id, key):
            for name in stages.TASKS:  # the whole night ended before the cancellation arrived
                self.platform.world.task(name, **self.platform.nights[run_id])
        self.platform.wait_for_task = ended
        self.platform.pause = lambda seconds: self.platform.results.setdefault(
            "3", {"result": "SUCCESS", "failed": [], "error": ""})
        self.platform.cancel = lambda run_id: None
        self.stops("cancelled_takeover")
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled"])

    def test_a_cancellation_before_the_first_silver_write_stops(self):
        """The job run is cancelled, but Silver has no open run, so nothing would be proven."""
        def early(run_id, key):
            for name in ("open_execution", "ingest_bronze"):
                self.platform.world.task(name, **self.platform.nights[run_id])
            self.platform.results[run_id] = {"result": "CANCELED", "failed": [], "error": ""}
        self.platform.wait_for_task = early
        self.stops("cancelled_takeover")
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled"])

    def test_quality_results_must_be_batched_and_gold_reads_parallel(self):
        good = list(self.platform.history)
        serial = [{**item, "start_ms": number * 10, "end_ms": number * 10 + 5} for number, item in enumerate(good)]
        for history in ([*good, good[0]], good[1:], serial, good[:9]):
            self.platform.history = history
            with self.subTest(length=len(history)), self.assertRaises(ValueError):
                steps.Steps(self.platform, self.config, COMMIT)._run_evidence({"job_run": "1"})
        self.platform.history = [{**item, "text": ""} for item in good]
        self.assertEqual(len(steps.Steps(self.platform, self.config, COMMIT)._run_evidence({"job_run": "1"})[1]), 1)
        self.platform.log = ""  # an output that cannot be read proves nothing about its content
        self.assertEqual(len(steps.Steps(self.platform, self.config, COMMIT)._run_evidence({"job_run": "1"})[1]), 2)

    def test_private_text_in_the_task_output_stops(self):
        self.platform.log = "... " + steps.PRIVATE[0]
        self.stops("night_one")
        self.assertNotIn(steps.PRIVATE[0], json.dumps(self.receipt("night_one")))

    def test_a_night_with_a_partly_recorded_health_stops(self):
        self.platform.latest_health = lambda: "{}"
        self.stops("night_one")

    def test_a_changed_snapshot_after_the_failed_night_stops(self):
        finish = self.platform.finish

        def damage(run_id, tasks=None):
            finish(run_id, tasks)
            if self.platform.started[-1] == "conflict":
                control = da.open_delta_control(self.platform.world.spark)
                version = control.storage.read("data/current.json").version
                control.storage.delete("data/current.json", expected_version=version)
        self.platform.finish = damage
        self.stops("failed_night")

    def test_a_takeover_without_proof_or_with_other_identities_stops(self):
        night = self.platform.world.night

        def changed(**options):
            errors = night(**options)
            if options.get("label", "").startswith("takeover"):
                self.platform.world.spark.run(
                    "UPDATE metadata_pipeline_executions SET silver_run_id = 'other' WHERE label LIKE 'cancelled%'")
            return errors
        self.platform.world.night = changed
        self.stops("cancelled_takeover")

    def test_a_changed_production_table_blocks(self):
        real_run = self.platform.status

        def status():
            self.platform.production = {"joblens.silver.job_skills": 1}
            return real_run()
        self.platform.status = status
        self.stops("compare_phase_8", "PRODUCTION_CHANGED", "BLOCKED")
        self.assertEqual(self.receipt("compare_phase_8")["summary"], {"changed": ["joblens.silver.job_skills"]})

    def test_an_unconfirmed_alert_pauses_and_a_missing_one_stops(self):
        for confirmed, alerts, failure in ((False, 1, driver.StepPaused), (True, 0, ValueError)):
            self.platform.definition["alerts"] = alerts
            campaign = steps.Steps(self.platform, self.config, COMMIT, confirmed)
            campaign._before = lambda name: {"job_run": "2"}
            with self.assertRaises(failure):
                campaign.test_alert()


class Production(unittest.TestCase):
    def spark(self, failure):
        def sql(text):
            if "gold." in text:
                raise failure
            row = {"id": "i", "version": 3, "n": 0}
            return NS(collect=lambda: [row])
        return NS(sql=mock.Mock(side_effect=sql))

    def test_all_21_targets_are_read_and_nothing_is_written(self):
        spark = self.spark(DeltaError("TABLE_OR_VIEW_NOT_FOUND"))
        found = steps.production_state(spark)
        self.assertEqual((len(found), sum(item.get("state") == "ABSENT" for item in found)), (21, 7))
        driver.check_receipt_safe(found)
        self.assertTrue(all(call.args[0].startswith(("DESCRIBE", "SELECT")) for call in spark.sql.call_args_list))

    def test_an_unreadable_target_is_not_an_absent_one(self):
        for failure in (DeltaError("INSUFFICIENT_PERMISSIONS"), TimeoutError()):
            with self.assertRaises(ValueError):
                steps.production_state(self.spark(failure))


class Scripts(CampaignCase):
    def setUp(self):
        self.original, self.names = steps.Steps.integration_scripts, steps.SCRIPTS
        super().setUp()
        self.replace(steps.Steps, "_approved_checkout", self.approved)
        self.replace(origins, "GUARDED", ("qa_app", "qa_tests"))
        self.addCleanup(self.forget)
        self.replace(steps, "SCRIPTS", {"tests/a.py": 35, "tests/b.py": 2})
        (self.root / "tests").mkdir(exist_ok=True)

    def scripts(self, first, second="print('SUMMARY: 2/2 PASS')"):
        for name, text in (("a", first), ("b", second)):
            (self.root / "tests" / f"{name}.py").write_text(text, encoding="utf-8")
        for path in self.receipts.glob("*_state_script_*.json"):  # every call is a new commit
            path.unlink()
        return self.original(steps.Steps(self.platform, self.config, self.commit_all()))

    def commit_all(self):
        for command in (["add", "-A"], ["commit", "-q", "--allow-empty", "-m", "x"]):
            subprocess.check_call(["git", "-C", str(self.root), *command], stderr=subprocess.DEVNULL)
        return subprocess.check_output(["git", "-C", str(self.root), "rev-parse", "HEAD"], text=True).strip()

    def forget(self):
        for name in [name for name in sys.modules if name.split(".")[0] in ("qa_app", "qa_tests")]:
            del sys.modules[name]

    def project(self, folder, mark):
        """A checkout like ours: one regular package, and test folders without __init__.py."""
        for name in ("qa_app/__init__.py", "qa_app/core.py", "qa_tests/silver/fixtures.py", "qa_tests/bronze/fixtures.py"):
            path = Path(folder) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"import builtins; builtins.qa_seen.append(({mark!r}, __name__))\n", encoding="utf-8")

    def stale(self):
        """The candidate and an older checkout that is on the path before it."""
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.project(self.root, "candidate")
        self.project(folder.name, "stale")
        builtins.qa_seen = []
        self.addCleanup(lambda: vars(builtins).pop("qa_seen", None))
        before = list(sys.path)
        self.addCleanup(lambda: sys.path.__setitem__(slice(None), before))
        sys.path.insert(0, str(self.root))
        return folder.name

    IMPORTS = "import qa_app.core, qa_tests.silver.fixtures\nprint('SUMMARY: 35/35 PASS')\n"

    def test_modules_of_the_candidate_are_accepted_and_counted(self):
        self.stale()
        found = self.scripts(self.IMPORTS)
        self.assertEqual(found["modules_from_the_checkout"], 5)
        self.assertEqual({mark for mark, _ in builtins.qa_seen}, {"candidate"})

    def test_an_older_checkout_on_the_path_is_refused_before_its_code_runs(self):
        for early in ("", "import qa_app.core\n", "import qa_tests.bronze.fixtures\n"):
            for swallow in (False, True):
                with self.subTest(loaded_before=early, swallowed=swallow):
                    self.forget()
                    old = self.stale()
                    code = self.IMPORTS if not swallow else (
                        "try:\n    import qa_tests.silver.fixtures\nexcept Exception:\n    pass\nprint('SUMMARY: 35/35 PASS')\n")
                    with self.assertRaises(origins.CheckoutMismatch) as caught:
                        self.scripts(f"import sys\n{early}sys.path.insert(0, {old!r})\n{code}")
                    self.assertNotIn("stale", {mark for mark, _ in builtins.qa_seen})
                    self.assertNotIn(old, str(caught.exception))
                    self.assertFalse([item for item in sys.meta_path if isinstance(item, origins._Finder)])

    def test_a_foreign_module_that_is_already_loaded_stops_before_the_first_script(self):
        old = self.stale()
        sys.path.insert(0, old)
        import qa_tests.silver.fixtures  # noqa: F401  (from the older checkout)
        sys.path.remove(old)
        with self.assertRaises(origins.CheckoutMismatch), origins.only(self.root):
            self.fail("the block was entered")
        started = len(builtins.qa_seen)
        with self.assertRaises(origins.CheckoutMismatch):
            self.scripts("import builtins; builtins.qa_seen.append('ran'); print('SUMMARY: 35/35 PASS')")
        self.assertEqual(len(builtins.qa_seen), started)

    def test_another_commit_or_a_changed_file_stops(self):
        self.scripts("print('SUMMARY: 35/35 PASS')")
        with self.assertRaisesRegex(origins.CheckoutMismatch, "campaign commit"):
            self.original(steps.Steps(self.platform, self.config, "b" * 40))
        with self.assertRaises(origins.CheckoutMismatch):  # changed while the scripts ran
            self.scripts(f"open({str(self.root / 'new.py')!r}, 'w').close(); print('SUMMARY: 35/35 PASS')")

    def test_the_receipt_names_the_reason_and_no_folder(self):
        old = self.stale()
        (self.root / "tests" / "a.py").write_text(f"import sys\nsys.path.insert(0, {old!r})\n{self.IMPORTS}")
        commit = self.commit_all()
        handlers = {spec.name: lambda _: {"summary": {}} for spec in driver.STEPS}
        handlers["integration_scripts"] = lambda _: self.original(steps.Steps(self.platform, self.config, commit))
        report = driver.run_campaign(self.config, handlers)
        self.assertEqual((report.status, report.stopped_at), ("FAIL", "integration_scripts"))
        receipt = self.receipt("integration_scripts")
        self.assertEqual((receipt["error_code"], receipt["summary"]), ("CHECKOUT_MISMATCH", {}))
        self.assertNotIn(Path(old).name, json.dumps(receipt))

    def test_the_imports_of_the_real_scripts_come_from_this_checkout_only(self):
        """The import lines of all five scripts run in a new process, with and without an older
        checkout in front of the path. The rest of the scripts needs a workspace. Started
        directly, a script also refuses modules that were loaded before it."""
        root = Path(__file__).resolve().parents[2]
        with tempfile.TemporaryDirectory() as old:
            for kind in ("bronze", "silver"):
                path = Path(old) / "tests" / kind / "fixtures.py"
                path.parent.mkdir(parents=True)
                path.write_text("raise SystemExit('old code ran')", encoding="utf-8")
            for name in self.names:
                for front in ("", old):
                    with self.subTest(script=name, older_checkout=bool(front)):
                        done = subprocess.run([sys.executable, "-B", "-c", REAL_IMPORTS, str(root), name, front],
                                              capture_output=True, text=True, cwd=root)
                        self.assertEqual((done.returncode, done.stdout.strip()),
                                         (0, "refused" if front else "candidate"), done.stderr[-600:])
            for kind in ("bronze", "silver"):
                (Path(old) / "tests" / kind / "fixtures.py").write_text("MOCK_SOURCE = ''", encoding="utf-8")
            for name in self.names:
                with self.subTest(script=name, started="directly"):
                    # Without a session class the script cannot start Spark if the check is missing.
                    code = ("import pyspark.sql, runpy, sys; pyspark.sql.SparkSession = None; sys.path.insert(0, sys.argv[1]); __import__(sys.argv[2]); "
                            "sys.path.pop(0); runpy.run_path(sys.argv[3], run_name='direct')")
                    module = f"tests.{name.split('/')[1]}.fixtures"
                    done = subprocess.run([sys.executable, "-B", "-c", code, old, module, str(root / name)],
                                          capture_output=True, text=True, cwd=root)
                    self.assertEqual((done.returncode, done.stdout), (1, ""))
                    self.assertIn(f"CheckoutMismatch: not from the checkout of this script: {module}", done.stderr)

    def test_results_are_counted_and_the_path_is_restored(self):
        import sys
        before = list(sys.path)
        found = self.scripts("import sys; sys.path.insert(0, 'X'); print('x\\nSUMMARY: 35/35 PASS')")
        self.assertEqual((found, sys.path), ({"a": "35/35", "b": "2/2", "modules_from_the_checkout": 0}, before))

    def test_silver_is_settled_right_before_the_script_that_counts_all_new_rows(self):
        order, status = [], {"status": "SUCCESS"}
        service = NS(run_silver_processing=lambda config: order.append(("silver", config)) or status)
        fixtures = NS(seed_silver_infrastructure=lambda tag: order.append("seeded"), silver_config=lambda: "synthetic")
        self.replace(builtins, "print", lambda *text, real_print=print, **options: (
            order.append(text[0]) if str(text[0]).startswith("ran") else real_print(*text, **options)))
        self.replace(steps, "COUNTS_ALL_NEW_ROWS", "tests/b.py")
        with mock.patch.dict(sys.modules, {"data_platform.silver.silver_service": service, "tests.silver": NS(fixtures=fixtures)}):
            self.scripts("print('ran a'); print('SUMMARY: 35/35 PASS')", "print('ran b'); print('SUMMARY: 2/2 PASS')")
            self.assertEqual(order, ["ran a", "seeded", ("silver", "synthetic"), "ran b"])
            order.clear()
            status["status"] = "BLOCKED"
            with self.assertRaises(driver.StepBlocked) as caught:
                self.scripts("print('ran a'); print('SUMMARY: 35/35 PASS')", "print('ran b'); print('SUMMARY: 2/2 PASS')")
        self.assertEqual((caught.exception.code, caught.exception.summary),
                         ("SILVER_BACKLOG_NOT_SETTLED", {"a": "35/35", "silver_status": "BLOCKED"}))
        self.assertNotIn("ran b", order)

    def test_a_passed_script_is_not_repeated_after_an_interruption(self):
        with self.assertRaises(KeyboardInterrupt):
            self.scripts("print('SUMMARY: 35/35 PASS')", "raise KeyboardInterrupt")
        commit = json.loads(next(self.receipts.glob("*_state_script_a.json")).read_text())["commit"]
        ran = []
        self.replace(steps.runpy, "run_path", lambda path, run_name: ran.append(Path(path).name) or print("SUMMARY: 2/2 PASS"))
        found = self.original(steps.Steps(self.platform, self.config, commit))
        self.assertEqual((ran, found["a"], found["b"]), (["b.py"], "35/35", "2/2"))

    def test_the_script_that_counts_all_rows_is_the_first_silver_script(self):
        names = list(self.names)
        self.assertEqual(names.index(steps.COUNTS_ALL_NEW_ROWS), 2)
        self.assertTrue(all("bronze" in name for name in names[:2]) and all("silver" in name for name in names[2:]))
        text = (Path(__file__).resolve().parents[2] / steps.COUNTS_ALL_NEW_ROWS).read_text(encoding="utf-8")
        self.assertIn('res["metrics"]["records_inserted"] == 29', text)

    def test_failures_and_unfinished_scripts_stop(self):
        with self.assertRaises(driver.StepBlocked) as caught:
            self.scripts("print('SUMMARY: 34/35 PASS')")
        self.assertEqual(caught.exception.summary, {"a": "34/35"})
        with self.assertRaises(ValueError):
            self.scripts("print('stopped')")
        with self.assertRaises(driver.StepBlocked):  # results are missing
            self.scripts("print('SUMMARY: 34/34 PASS')")

    def test_the_five_deferred_scripts_exist(self):
        root = Path(__file__).resolve().parents[2]
        self.assertEqual(len(self.names), 5)
        for name in self.names:
            text = (root / name).read_text(encoding="utf-8")
            self.assertIn("SUMMARY: {passed}/{len(RESULTS)} PASS", text)
            self.assertEqual(len(set(re.findall(r'record\("([A-Z]+-\w+)"', text))), self.names[name])
            self.assertNotIn("unittest", text)  # it needs a workspace, not a test runner
        for path in (root / "tests").rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            self.assertNotRegex(text, r"sys\.path\.insert\(0, .{0,3}/Workspace", path.name)


class NewProbes(unittest.TestCase):
    def setUp(self):
        self.spark, self.campaign = CampaignFakeDelta(), probes.allocate()
        for name, value in (("ready", lambda spark: None),):
            patch = mock.patch.object(probes, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        probes.provision(self.spark, self.campaign)

    def leaking(self, silent=True):
        """A session that logs its parameters like PySpark does."""
        logger = da._Silence._loggers()[0]
        real_sql = self.spark.sql

        def sql(text, args=None):
            if "no_such_column" in text:
                logger.error("failed with %s", args)
                raise DeltaError("UNRESOLVED_COLUMN")
            return real_sql(text, args)
        return mock.patch.object(self.spark, "sql", sql)

    def test_logger_hygiene_passes_and_notices_a_leak(self):
        with self.leaking():
            self.assertEqual(probes.logger_hygiene(self.spark, self.campaign),
                             {"failed_statements": 2, "control_logged": True})
            with mock.patch.object(da._silence, "begin"), mock.patch.object(da._silence, "end"), \
                    self.assertRaises(ValueError):
                probes.logger_hygiene(self.spark, self.campaign)

    def interrupted(self, landing):
        """The client loses the statement. It lands now, later or never. "failed" means that
        it failed on its own, before anybody interrupted it."""
        def run(action):
            real_sql, lost = self.spark.sql, []

            def sql(text, args=None):
                if "range(0" in text:
                    lost.append((text.split(" AND (SELECT")[0], args))
                    if landing == "now":
                        real_sql(*lost[0])
                    raise DeltaError("OPERATION_CANCELED")
                return real_sql(text, args)
            with mock.patch.object(self.spark, "sql", sql):
                try:
                    action()
                except Exception as failure:
                    self.lost = lost[0]
                    return failure, landing != "failed"
        return run

    def outcome(self, landing, pause=lambda seconds: None):
        return probes.unknown_outcome(self.spark, self.spark, self.campaign, self.interrupted(landing), pause)

    def test_an_interrupted_write_is_unknown_whether_it_lands_or_not(self):
        for landing, landed in (("never", False), ("now", True)):
            self.assertEqual(self.outcome(landing),
                             {"interrupted": True, "landed": landed, "condition": "OPERATION_CANCELED"})

    def test_a_statement_that_failed_on_its_own_proves_nothing(self):
        with self.assertRaisesRegex(ValueError, "before it was interrupted"):
            self.outcome("failed")

    def test_a_statement_that_lands_after_a_newer_write_changes_nothing(self):
        pauses = []

        def pause(seconds):
            pauses.append(seconds)
            if len(pauses) == 13:  # after the newer pointer was written
                self.spark.sql(*self.lost)
        self.assertEqual(self.outcome("late", pause)["landed"], False)
        self.assertGreater(len(pauses), 13)

    def test_a_write_that_ignores_versions_is_noticed(self):
        pauses = []

        def pause(seconds):
            pauses.append(seconds)
            if len(pauses) == 13:
                self.spark.sql(self.lost[0].replace(" AND version = :expected", ""), self.lost[1])
        with self.assertRaises(ValueError):
            self.outcome("late", pause)

    def test_a_statement_that_finished_first_is_reported_as_such(self):
        self.assertEqual(probes.unknown_outcome(self.spark, self.spark, self.campaign, lambda action: (None, False)),
                         {"interrupted": False, "landed": False})


class Databricks(unittest.TestCase):
    """What can be checked of the thin layer without a workspace."""

    def platform(self, **jobs):
        client = NS(jobs=NS(list=lambda name: [NS(job_id=5)], **jobs))
        found = real.DatabricksPlatform("TEST", client)
        found.pause = lambda seconds: None
        return found

    def task(self, key, state="TERMINATED", result="SUCCESS", attempt=0, start=1, run_id=1):
        return NS(task_key=key, attempt_number=attempt, start_time=start, run_id=run_id,
                  state=NS(life_cycle_state=NS(value=state), result_state=NS(value=result)))

    def job_run(self, *tasks, result="SUCCESS", state="TERMINATED", job_id=5):
        return NS(job_id=job_id, tasks=list(tasks), start_time=1000, end_time=61000, repair_history=[],
                  state=NS(life_cycle_state=NS(value=state), result_state=NS(value=result)))

    def test_waiting_reports_the_last_attempt_of_every_task(self):
        run_ = self.job_run(self.task("a", result="FAILED"), self.task("a", attempt=1, start=5),
                            self.task("b", result="FAILED", start=9, run_id=7), result="FAILED")
        found = self.platform(get_run=lambda **_: run_, get_run_output=lambda run_id: NS(error=f"error {run_id}"))
        self.assertEqual(found.wait("3"), {"result": "FAILED", "failed": ["b"], "error": "error 7"})
        self.assertEqual(found.seconds("3"), 60)

    def test_runs_of_other_jobs_and_strange_ids_are_refused(self):
        found = self.platform(get_run=lambda **_: self.job_run(job_id=6), cancel_run=mock.Mock())
        for run_id, failure in (("3", RuntimeError), ("0", ValueError), ("x", ValueError)):
            with self.assertRaises(failure):
                found.cancel(run_id)
        found._client.jobs.cancel_run.assert_not_called()

    def test_a_task_that_already_ended_is_not_cancelled(self):
        found = self.platform(get_run=lambda **_: self.job_run(self.task("transform_silver")))
        with self.assertRaises(RuntimeError):
            found.wait_for_task("3", "transform_silver")

    def test_the_job_definition_is_read_and_never_changed(self):
        settings = NS(tasks=[NS(task_key="a", spark_python_task=NS(parameters=["a", "--code-commit=abc"]))],
                      schedule=NS(pause_status=NS(value="PAUSED")), email_notifications=NS(on_failure=["x"]))
        found = self.platform(get=lambda job_id: NS(settings=settings), list_runs=lambda **_: iter(()))
        self.assertEqual(found.job(), {"tasks": ["a"], "commits": ["abc"], "paused": True, "alerts": 1, "active_runs": 0})
        source = Path(real.__file__).read_text(encoding="utf-8")
        for call in ("jobs.update", "jobs.reset", "jobs.create", "jobs.delete", "warehouses", "DROP ", "TRUNCATE"):
            self.assertNotIn(call, source)

    def test_two_sessions_run_at_the_same_time_and_a_failure_is_passed_on(self):
        import threading
        found, barrier = self.platform(), threading.Barrier(2)
        found._sessions = [NS(name="one"), NS(name="two")]
        seen = found.together(lambda spark, worker, session: (barrier.wait(20), spark.name, worker, session)[1:])
        self.assertEqual([item[:2] for item in seen], [("one", "A"), ("two", "B")])
        self.assertNotEqual(seen[0][2], seen[1][2])
        with self.assertRaises(KeyError):
            found.together(lambda spark, worker, session: {}[worker])

    def test_an_interrupted_statement_returns_its_failure(self):
        import threading
        stopped = threading.Event()
        found = self.platform()
        found._sessions = [NS(addTag=mock.Mock(), removeTag=mock.Mock(), interruptTag=lambda tag: stopped.set() or ["op"])]

        def action():
            stopped.wait(20)
            raise ValueError("interrupted")
        failure, confirmed = found.interrupted(action, seconds=0.05)
        self.assertEqual((type(failure), confirmed), (ValueError, True))
        self.assertEqual(found.interrupted(lambda: None, seconds=5), (None, False))
        failure, confirmed = found.interrupted(lambda: 1 / 0, seconds=5)
        self.assertEqual((type(failure), confirmed), (ZeroDivisionError, False))
        stopped.clear()
        found._sessions[0].interruptTag = lambda tag: stopped.set()  # nothing was running
        self.assertEqual(found.interrupted(action, seconds=0.05)[1], False)

    def test_a_run_that_has_not_ended_pauses_and_repairs_are_counted(self):
        run_ = self.job_run(self.task("a", state="RUNNING"), state="RUNNING", result=None)
        found = self.platform(get_run=lambda **_: run_)
        with mock.patch.object(real, "LONGEST_SECONDS", 0.01), mock.patch.object(real, "POLL_SECONDS", 0):
            for action in (lambda: found.wait("3"), lambda: found.wait_for_task("3", "b")):
                with self.assertRaises(driver.StepPaused):
                    action()
        kind = lambda value, start, end: NS(id=start, type=NS(value=value), start_time=start, end_time=end)
        run_.repair_history = [kind("ORIGINAL", 1000, 61000), kind("REPAIR", 900000, 930000)]
        self.assertEqual((found.repair_count("3"), found.seconds("3")), (1, 30))
        run_.repair_history = run_.repair_history[:1]
        self.assertEqual((found.repair_count("3"), found.seconds("3")), (0, 60))

    def test_sessions_are_renewed_after_a_wait_and_a_dead_one_does_no_harm(self):
        found = self.platform(get_run=lambda **_: self.job_run(self.task("a")))
        sessions = [NS(stop=mock.Mock(side_effect=RuntimeError("SESSION_CLOSED"))), NS(stop=mock.Mock())]
        found._sessions = list(sessions)
        found.wait("3")
        self.assertEqual((found._sessions, [item.stop.call_count for item in sessions]), ([], [1, 1]))

    def test_a_start_has_a_key_and_the_result_is_read_without_waiting(self):
        start = mock.Mock(return_value=NS(run_id=8))
        found = self.platform(run_now=start, get_run=lambda **_: self.job_run(state="RUNNING", result=None))
        self.assertEqual(found.start_night({"logical_date": "2026-12-31", "label": "one-1"}, "k"), 8)
        self.assertEqual(start.call_args.kwargs["idempotency_token"], "k")
        self.assertIsNone(found.result("8"))
        # A run in which a task failed, as Phase 8 recorded it.
        found._client.jobs.get_run = lambda **_: self.job_run(
            self.task("transform_silver", state="SKIPPED", result="UPSTREAM_FAILED"), state="INTERNAL_ERROR", result="FAILED")
        self.assertEqual(found.result("8"), "FAILED")
        with self.assertRaises(RuntimeError):
            found.wait_for_task("8", "transform_silver")


class Command(CampaignCase):
    def test_the_documented_command_leaves_the_checkout_clean(self):
        """Without -B Python writes __pycache__ first, and the campaign then refuses to start."""
        manifest = Path(run.ROOT, "docs", "phase_9_runtime_manifest.md").read_text(encoding="utf-8")
        for text in (manifest, run.__doc__):
            self.assertRegex(text, r"python -B -m tests\.runtime_campaign\.run")
            self.assertIn("UTC0", text)
            self.assertNotRegex(text, r"python -m tests\.runtime_campaign")

    def test_nothing_is_opened_without_approval_and_a_clean_checkout(self):
        arguments = ["--profile", "TEST", "--campaign", self.campaign, "--receipts", str(self.receipts)]
        with mock.patch.object(run, "ROOT", self.root), mock.patch.object(real, "DatabricksPlatform") as opened:
            with self.assertRaises(driver.CampaignRefused):
                run.main([*arguments, "--approval", "yes"])
            (self.root / "new.txt").write_text("x")
            with self.assertRaises(driver.CampaignRefused):
                run.main([*arguments, "--approval", self.config.approval_text])
        opened.assert_not_called()

    def test_a_local_time_zone_other_than_utc_is_refused(self):
        arguments = ["--profile", "TEST", "--campaign", self.campaign, "--receipts", str(self.receipts),
                     "--approval", self.config.approval_text]
        with mock.patch.object(run, "ROOT", self.root), mock.patch.object(run, "local_offset", lambda: 18000), \
                mock.patch.object(real, "DatabricksPlatform") as opened, self.assertRaisesRegex(driver.CampaignRefused, "TZ=UTC0"):
            run.main(arguments)
        opened.assert_not_called()
        root = Path(__file__).resolve().parents[2]
        for zone, offset in (("UTC0", "0"), ("XYZ-5", "18000"), ("ABC0DEF", "3600")):
            done = subprocess.run([sys.executable, "-B", "-c", "from tests.runtime_campaign import run; print(run.local_offset())"],
                                  cwd=root, capture_output=True, text=True, env={**os.environ, "TZ": zone})
            self.assertEqual(done.stdout.strip(), offset, (zone, done.stderr[-300:]))

    def test_a_session_can_stop_after_a_step(self):
        self.platform.definition["commits"] = [self.commit]
        self.replace(run, "local_offset", lambda: 0)
        with mock.patch.object(run, "ROOT", self.root), redirect_stdout(io.StringIO()) as output:
            self.assertEqual(run.main(["--profile", "TEST", "--campaign", self.campaign, "--receipts", str(self.receipts),
                                       "--approval", self.config.approval_text, "--stop-after", "apply_scripts"],
                                      self.platform), 0)
        self.assertIn("PASS: 0 earlier and 2 new steps", output.getvalue())
        self.assertTrue(self.platform.closed)


if __name__ == "__main__":
    unittest.main()
