"""Offline WP2 drills. Real store, guard adapters, termination verifier and publisher."""
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from datetime import timedelta
from io import StringIO
from itertools import product
import json
import logging
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from data_platform.orchestration import stages, termination as tm
from tests.orchestration import durable_support as durable
from tests.orchestration.support import NOW, SCOPE, micros
from tests.orchestration.test_termination import (Client, NotFound, job_run as make_run, part, sdk, statement)
from tools import ops_recover as ops


class Row(dict):
    __getattr__ = dict.__getitem__


class Spark(durable.NightSpark):
    def __init__(self, publication=True):
        super().__init__(publication)
        self.conf = NS(set=Mock())
        self.stop = Mock()
        self.sent = []
        self.failure = None
        self.used = False

    def sql(self, text, args=None):
        if text.startswith("DESCRIBE DETAIL") and "gold_writer_guard" in text:
            rows = [Row(format="delta", properties={"delta.isolationLevel": "Serializable"}, id="test")]
        else:
            write = not text.lstrip().startswith(("SELECT", "DESCRIBE DETAIL"))
            if write:
                self.sent.append(text)
            fault = write and self.failure
            if fault:
                self.used = True
                if fault == "interrupt":
                    raise KeyboardInterrupt()
                if fault == "before":
                    self.lost.append((text, args))
                else:
                    super().sql(text, args)
                for name in ("SQLQueryContextLogger", "DataFrameQueryContextLogger"):
                    logging.getLogger(name).error("%s %s", text, args)
                raise RuntimeError(f"{text} {args}")
            rows = [Row(row) for row in super().sql(text, args).collect()]
        return NS(collect=lambda: rows, first=lambda: rows[0])


INSPECT = ["inspect", "--start-compute"]
TERM = ["record", "termination", "--job-run", "7", "--termination-record", "end",
        "--statement-history", "history", "--operator", "role", "--driver-approval", "approved", "--start-compute"]
RELEASE = ["release", "gold", "--job-run", "7", "--generation", "1", "--start-compute"]
GOLD = "RELEASE GOLD GENERATION 1 JOB RUN 7"
PUBLISHER = "RELEASE PUBLISHER GENERATION 1 JOB RUN 7"
RECORD = "RECORD TERMINATION 7"


# The scripted stages take six minutes. Inspect after the run ends.
START = micros(NOW + timedelta(hours=10, minutes=-1)) // 1000
END = START + 10 * 60_000


def job_run(**kwargs):
    run = make_run(start=START, end=END, **kwargs)
    for task, key in zip(run.tasks, ("build_gold", "rehearse_publication"), strict=True):
        task.task_key, task.start_time, task.end_time = key, START, END
    return run


def repair(key=42):
    item = part(end=END)
    item.id, item.type, item.start_time = key, "REPAIR", END - 1000
    return item


class Recovery(unittest.TestCase):
    def setUp(self):
        self.enterContext(redirect_stdout(StringIO()))
        self.enterContext(redirect_stderr(StringIO()))
        self.enterContext(patch.dict(sys.modules, sdk()))
        self.enterContext(patch.object(durable, "NightSpark", Spark))
        self.enterContext(patch.object(ops, "client_for", lambda profile: self.client))
        self.connect = self.enterContext(patch.object(ops, "connect", side_effect=lambda profile: self.spark))
        self.enterContext(patch.object(ops, "now", lambda: self.w.now + timedelta(minutes=10)))
        verify = tm.verify
        self.enterContext(patch.object(tm, "verify", lambda number, client: verify(
            number, client=client, clock=lambda: ops.now().timestamp(), sleep=lambda _: None)))
        self.fresh()

    def fresh(self):
        self.w = durable.DurableWorld(self)
        self.w.now += timedelta(hours=10)
        self.spark = self.w.spark
        self.client = Client(job_run())
        self.jobs = self.client.jobs
        self.jobs.list = lambda name: [NS(job_id=5)]
        self.schedule = NS(pause_status="PAUSED", timezone_id="Asia/Tashkent", quartz_cron_expression="0 0 3 * * ?")
        self.jobs.get = lambda job_id: NS(settings=NS(schedule=self.schedule))
        self.jobs.list_runs = lambda **kw: []
        self.folder = self.w.folder / "receipts"
        self.folder.mkdir()
        self.secret = uuid4().hex

    def call(self, args, code=0, approval=None, folder=None, writes=0, incomplete=False):
        argv = ["--profile", "test", *args]
        if approval is not None:
            argv += ["--execute", "--approval", approval, "--receipts", str(folder or self.folder)]
        self.spark.sent.clear()
        before = set(self.folder.iterdir())
        output = StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            actual = ops.main(argv)
        text = output.getvalue()
        self.assertNotIn(self.secret, text)
        self.assertEqual(actual, code, text)
        self.assertEqual(len(self.spark.sent), writes, text)
        created = set(self.folder.iterdir()) - before
        self.assertEqual(len(created), writes, text)
        if created:
            data = created.pop().read_text()
            self.assertNotIn(self.secret, data)
            self.receipt = json.loads(data)
            self.assertEqual(self.receipt["result"], "unknown" if code == 2 or incomplete else
                             "recorded" if args[0] == "record" else "released")
        if args == INSPECT:
            self.assertEqual(text.count("Next step:"), 1, text)
        return text

    def inspect(self, expected, code=0):
        text = self.call(INSPECT, code)
        step = text.split("Next step:")[1]
        self.assertIn(expected, step, text)
        if "databricks jobs" in step:
            self.assertIn("PowerShell 7", step)
            payload = json.loads(step.split("--json '")[1].split("'")[0])
            self.assertIs(type(payload.get("run_id", payload.get("job_id"))), int)
            self.assertTrue(all(type(v) is str for v in payload["job_parameters"].values()))
        return step

    def refuse(self, reason, args=RELEASE, approval=GOLD, folder=None):
        self.assertIn(reason, self.call(args, 1, approval, folder))

    def hold(self, kind="gold"):
        if kind == "gold":
            self.w.script["gold"] = ["CRASH"]
            self.assertIn("build_gold", self.w.night(job="7"))
            self.w.hold_gold(self.w.row().gold_run_id)
            self.spark.run("UPDATE metadata_gold_writer_guard SET owner=:v, acquired_at=:a",
                           v=self.secret, a=micros(self.w.now))
        else:
            self.spark.fault = {2: "kill after"}
            with self.assertRaises(durable.Killed):
                self.w.night(job="7")
            self.assertEqual(self.spark.count, 2)
            self.spark.dead, self.spark.fault = False, {}
            self.secret = self.w.publisher()["owner"]
            self.assertTrue(self.secret)

    def test_00_complete_proof_releases(self):
        self.hold()
        self.assertIn("mandatory", self.call(RELEASE, approval=GOLD, writes=1))
        self.assertIsNone(self.w.store.gold_owner())
        self.assertEqual(self.receipt["evidence"]["statements"], "SETTLED")
        self.spark.conf.set.assert_called_once_with("spark.sql.session.timeZone", "UTC")
        self.spark.stop.assert_called_once()
        self.connect.assert_called_once_with("test")

    def test_usage_isolation_and_evidence(self):
        for args in ([], ["inspect"], RELEASE[:-1], TERM[:-1], RELEASE + ["--exec"]):
            self.refuse("usage", args, None)
        with patch.object(ops.inputs, "isolated", side_effect=ValueError):
            self.refuse("ValueError")
        args = ["evidence", "--job-run", "7"]
        self.assertIn("TERMINATED SETTLED every statement", self.call(args))
        self.client.pages = [[]]
        self.assertIn("UNVERIFIED", self.call(args, 1))
        self.connect.assert_not_called()

    def test_jobs_refusals_before_compute(self):
        other = job_run()
        other.job_id = 6
        for args, approval in ((RELEASE, GOLD), (TERM, RECORD)):
            with patch.object(self.jobs, "list", return_value=[NS(job_id=5)] * 2):
                self.refuse("ambiguous", args, approval)
            with patch.object(self.jobs, "list_runs", return_value=[job_run()]):
                self.refuse("active job run", args, approval)
            for run, pages, point in ((other, [[]], "other job"), (TimeoutError(), [[]], "TimeoutError"),
                                      (job_run(current="RUNNING"), [[]], "ACTIVE"),
                                      (job_run(), [[statement("RUNNING", task="71")]], "OUTSTANDING")):
                self.client.run, self.client.pages = run, pages
                self.refuse(point, args, approval)
        self.connect.assert_not_called()

    def test_binding_and_order(self):
        self.refuse("guard free")
        self.hold()
        self.refuse("wrong generation", [*RELEASE[:5], "2", "--start-compute"])
        self.spark.run("UPDATE metadata_gold_writer_guard SET run_id=:id", id=str(uuid4()))
        self.refuse(ops.PAUSE)
        self.inspect(ops.PAUSE)
        row = self.w.row()
        self.spark.run("UPDATE metadata_gold_writer_guard SET run_id=:id", id=row.gold_run_id)
        row = self.w.store.save(row, job_run_id="8")
        self.refuse("another job run")
        row = self.w.store.save(row, status="FAILED", job_run_id="7")
        self.refuse("finished night")
        row = self.w.store.save(row, status="INTERRUPTED")
        self.w.store.create(replace(row, execution_id=self.w.execution(label="later").execution_id, label="later", admission_sequence=4, gold_run_id=None))
        self.refuse("later night")
        self.inspect(ops.PAUSE)

    def test_manual_publisher(self):
        ops.delta.DeltaPublisherGuard(self.spark).acquire("reconcile")
        self.refuse(ops.PAUSE, ["release", "publisher", *RELEASE[2:]], PUBLISHER)
        self.inspect(ops.PAUSE)

    def test_operator_proof_missing_stale_fresh_and_404(self):
        for gone in (False, True):
            self.fresh()
            self.hold()
            self.client.pages = [[statement(task="71")]]
            self.client.run = NotFound() if gone else job_run(tasks=[part(71), part(72, result="FAILED")])
            self.refuse("end not proven")
            self.inspect("termination with Driver approval")
            if not gone:
                with patch.object(self.w.store, "_now_us", return_value=END * 1000 - 1):
                    self.w.store._state(self.w.store.guard(), "job_run:7", {})
                self.refuse("end not proven")
            self.call(TERM)
            self.call(TERM, approval=RECORD, writes=1)
            self.assertIn("No statement", self.call(TERM, approval=RECORD))
            self.inspect("Call the Driver" if gone else "mandatory")
            self.call(RELEASE, approval=GOLD, writes=1)

    def test_parity_with_require_ended(self):
        for job, statements, end, stamp in product(
                (tm.ACTIVE, tm.UNVERIFIED, tm.NOT_FOUND, tm.TERMINATED),
                (tm.OUTSTANDING, tm.SETTLED, tm.UNVERIFIED), (None, 20), (None, 19, 20, 21)):
            answer = tm.Evidence(job, statements, "test", end)
            entry = None if stamp is None else {"at_us": stamp}
            store = NS(termination_statement=lambda number: entry)
            try:
                stages._require_ended(store, NS(termination=lambda *a, **kw: answer), self.w.execution(), "7", "")
                allowed = True
            except stages.Refused:
                allowed = False
            self.assertEqual(ops.proven(answer, entry), allowed, (answer, entry))

    def review(self):
        self.w.script["bronze"] = [("FAILED", "critical_dq_failure")]
        self.w.night(job="7")
        key = self.w.row().bronze_run_id
        return ["record", "review", "--run", key, "--note", "checked", "--start-compute"], "RECORD REVIEW " + key

    def checkout(self):
        root = self.w.folder / "checkout"
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        return root

    def test_execute_gates_and_races(self):
        for mode in ("gold", "termination", "review"):
            self.fresh()
            if mode == "review":
                args, approval = self.review()
            else:
                self.hold()
                args, approval = (TERM, RECORD) if mode == "termination" else (RELEASE, GOLD)
                if mode == "termination":
                    self.client.pages = [[]]
            self.refuse("approval", args + ["--execute", "--receipts", str(self.folder)], None)
            self.refuse("approval", args, approval.lower())
            self.refuse("receipts inside", args, approval, self.checkout())
            self.refuse("receipts folder", args + ["--execute"], None)
            with patch.object(ops, "now", return_value=NOW.replace(hour=0) + timedelta(days=2)):
                self.refuse("quiet time", args, approval)
            with patch.object(self.jobs, "list_runs", side_effect=[[], [job_run()]]):
                self.refuse("active run before write", args, approval)
            if mode != "review":
                changed = job_run(repairs=[repair()])
                with patch.object(self.jobs, "get_run", side_effect=[self.client.run] * (
                        4 if mode == "termination" else 2) + [changed]):
                    self.refuse("repair changed", args, approval)
            def change(*unused):
                table = "gold_writer_guard" if mode == "gold" else "orchestration_guard"
                self.spark.run(f"UPDATE metadata_{table} SET generation=generation+1")
                return self.folder
            with patch.object(ops, "receipt_folder", change):
                self.refuse("guard changed", args, approval)

    def test_record_preconditions(self):
        self.assertIn("No statement", self.call(TERM, approval=RECORD))
        self.client.pages = [[]]
        self.refuse("not named", TERM, RECORD)
        args, approval = self.review()
        self.inspect("record review")
        self.refuse("blank review", [*args[:-2], " ", "--start-compute"], approval)
        guard = self.w.store.acquire(self.w.store.guard(), self.w.execution().execution_id, "8")
        self.refuse("admission held", args, approval)
        self.refuse("another job run admitted", TERM, RECORD)
        self.w.store.release(guard)
        self.call(args)
        self.call(args, approval=approval, writes=1)
        self.refuse("not an unreviewed", args, approval)

    def test_write_faults_and_no_secret_in_errors_logs_or_receipts(self):
        for kind, fault in product(("gold", "publisher", "termination", "review"), ("after", "before", "late")):
            with self.subTest(kind=kind, fault=fault):
                self.fresh()
                if kind == "review":
                    args, approval = self.review()
                elif kind == "termination":
                    self.hold()
                    self.client.pages = [[]]
                    args, approval = TERM, RECORD
                else:
                    self.hold(kind)
                    args = ["release", kind, *RELEASE[2:]]
                    approval = GOLD if kind == "gold" else PUBLISHER
                self.spark.failure = "after" if fault == "after" else "before"
                code = 0 if kind == "publisher" and fault == "after" else 2
                loggers = [logging.getLogger(k) for k in ("SQLQueryContextLogger", "DataFrameQueryContextLogger")]
                with patch.object(ops.delta._silence, "_loggers", return_value=loggers), self.assertNoLogs():
                    result = self.call(args, code, approval, writes=1)
                self.assertTrue(self.spark.used)
                if code:
                    self.assertIn("outcome unknown: run inspect, do not repeat", result)
                self.spark.failure = None
                if fault == "late":
                    self.assertEqual(len(self.spark.lost), 1)
                    self.w.land()
                if kind in ("publisher", "gold"):
                    self.assertEqual(ops.read_guard(self.spark, kind).holder is None, fault != "before")


    def test_empty_active_outage_and_unfinished(self):
        self.inspect("Call the Driver")
        self.jobs.list_runs = lambda **kw: [job_run()]
        self.inspect(ops.WAIT)
        self.jobs.list_runs = Mock(side_effect=TimeoutError)
        self.inspect(ops.WAIT, 1)
        self.jobs.list_runs = lambda **kw: []
        self.w.task("open_execution", job="7")
        self.client.run = TimeoutError()
        self.inspect(ops.WAIT, 1)
        self.client.run = job_run()
        self.client.pages = [[statement("RUNNING", task="71")]]
        self.inspect(ops.WAIT)
        self.client.pages = [[]]
        self.inspect("Waiting helps only")
        self.client.run = NotFound()
        self.inspect("termination with Driver approval")
        self.call(TERM, approval=RECORD, writes=1)
        self.inspect("run-now")

    def test_admission_without_row_and_recovered(self):
        for day in ("2026-12-31", "2026-12-28"):
            self.fresh()
            execution = self.w.execution(day=day, label="manual", job="7")
            self.w.store.acquire(self.w.store.guard(), execution.execution_id, "7")
            self.client.run.job_parameters = [NS(name=k, value=v) for k, v in dict(
                scope=SCOPE, logical_date=day, label="manual", generation="4").items()]
            self.client.pages = [[]]
            if day == "2026-12-31":
                self.assertIn('"generation":"4"', self.inspect("repair-run"))
                self.client.run = NotFound()
            self.inspect("termination with Driver approval")
            self.call(TERM, approval=RECORD, writes=1)
            self.inspect("run-now")
        self.fresh()
        row = self.w.task("open_execution", job="7")
        self.w.task("ingest_bronze", job="7")
        self.w.store.save(self.w.row(), status="RECOVERED_DATA_ONLY")
        self.inspect(ops.PAUSE)

    def test_live_missed_start_expired_and_admission_precedence(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.inspect("Nothing to do")
        self.schedule.pause_status = "UNPAUSED"
        self.inspect("Nothing to do")
        self.w.now += timedelta(hours=24)
        self.assertIn('"label":"scheduled"', self.inspect("run-now"))
        self.jobs.list_runs = lambda **kw: [] if kw.get("active_only") else [NS(trigger="PERIODIC")]
        self.inspect("Nothing to do")
        self.w.now += timedelta(hours=7)
        self.inspect("Nothing blocks")
        self.w.store.save(self.w.row(), status="FAILED", error_code="publication_not_live")
        self.inspect("Do not repair")
        self.w.store.acquire(self.w.store.guard(), self.w.execution(day="2027-01-01").execution_id, "7")
        self.client.run.job_parameters = [NS(name=k, value=v) for k, v in dict(
            scope=SCOPE, logical_date="2027-01-01", label="scheduled", generation="0").items()]
        self.inspect("repair-run")

    def test_failed_stage_manifest_and_gold_not_ready(self):
        self.w.script["silver"] = ["BLOCKED"]
        self.w.night(job="7", generation="3")
        self.assertIn('"generation":"4"', self.inspect("Fix the cause"))
        self.fresh()
        self.w.ready = False
        self.w.night(job="7")
        self.assertIn("Repair once", self.inspect("gold_not_ready"))
        self.client.run.repair_history = [repair()]
        self.assertIn("run-now", self.inspect("gold_not_ready"))
        self.client.run.repair_history = []
        self.spark.run("DELETE FROM metadata_query_manifests")
        self.assertIn('"generation":"1"', self.inspect("Fix the cause"))

    def test_gold_without_guard_or_owner(self):
        self.hold()
        self.call(RELEASE, approval=GOLD, writes=1)
        self.inspect("repair-run")
        self.client.run.repair_history = [repair()]
        self.client.run.repair_history[0].start_time = micros(self.w.now) // 1000
        self.inspect(ops.PAUSE)
        self.client.run = NotFound()
        self.inspect(ops.PAUSE)
        self.w.store.save(self.w.row(), gold_run_id=None)
        self.inspect(ops.PAUSE)

    def test_generation_and_repair_history_after_gold(self):
        self.hold()
        self.client.run.repair_history = [repair(41), repair(42)]
        self.assertIn('"latest_repair_id":42', self.inspect('"generation":"0"'))
        self.spark.run("UPDATE metadata_pipeline_runs SET status='FAILED' WHERE role_id='gold'")
        self.assertIn('"generation":"1"', self.inspect("Fix the cause"))
        self.assertIn('"generation":"1"', self.call(RELEASE, approval=GOLD, writes=1))

    def test_future_end_and_blank_reference(self):
        self.hold()
        self.client.pages = [[]]
        with patch.object(ops, "now", return_value=NOW):
            self.refuse("end in future", TERM, RECORD)
        self.refuse("blank termination", [*TERM[:-2], " ", "--start-compute"], RECORD)

    def test_publication_gone_and_expired(self):
        self.hold("publisher")
        self.client.run = NotFound()
        self.inspect("termination with Driver approval")
        self.call(TERM, approval=RECORD, writes=1)
        self.assertIn("Do not repair", self.inspect("release publisher"))
        self.client.run = job_run()
        self.w.now += timedelta(hours=31)
        self.assertIn("Do not repair", self.inspect("release publisher"))

    def test_dead_end_then_authorized_takeover(self):
        self.hold("publisher")
        self.call(["release", "publisher", *RELEASE[2:]], approval=PUBLISHER, writes=1)
        self.w.now += timedelta(hours=31)
        self.client.pages = [[]]
        self.w.evidence["7"] = tm.verify("7", client=self.client)
        next_night = dict(day="2027-01-01", label="fresh", job="8")
        self.assertIsInstance(self.w.night(**next_night)["open_execution"], stages.Refused)
        self.inspect("termination with Driver approval")
        self.call(TERM, approval=RECORD, writes=1)
        self.assertIn("Do not repair", self.inspect("run-now"))
        self.assertEqual(self.w.night(**next_night), {})
        self.assertEqual(self.w.row(**next_night).status, "COMPLETE")

    def test_interruption_drills(self):
        for kind, takeover in (("publisher", False), ("publisher", True), ("gold", False)):
            with self.subTest(kind=kind, takeover=takeover):
                self.fresh()
                self.hold(kind)
                self.w.ended.add("7")
                self.w.now += timedelta(hours=24)
                later = dict(day="2027-01-01", job="8")
                error = self.w.night(**later)["open_execution"]
                self.assertIsInstance(error, stages.Refused)
                self.assertIn("guard is held", str(error))
                self.inspect("release " + kind)
                command = ["release", kind, *RELEASE[2:]]
                self.assertIn("Dry run", self.call(command))
                self.assertIn('"generation":"0"', self.call(
                    command, approval=GOLD if kind == "gold" else PUBLISHER, writes=1))
                if takeover:
                    self.assertEqual(self.w.night(**later), {})
                    self.assertEqual(self.w.row(**later).status, "COMPLETE")
                    self.assertEqual(self.w.row().status, "RECOVERED_DATA_ONLY")
                else:
                    tasks = ["rehearse_publication"]
                    if kind == "gold":
                        tasks.insert(0, "build_gold")
                    self.assertEqual(self.w.night(tasks=tasks, job="7"), {})
                    self.assertEqual(self.w.row().status, "COMPLETE")

    def test_inconsistent_jobs_reads_never_reach_compute(self):
        self.client.pages = [[]]
        for args, approval in ((RELEASE, GOLD), (TERM, RECORD)):
            for change in (TimeoutError(), NotFound(), job_run(repairs=[repair()])):
                with patch.object(self.jobs, "get_run", side_effect=[
                        job_run(), job_run(), change, job_run()]):
                    self.refuse("Jobs answer changed", args, approval)
        self.connect.assert_not_called()

    def test_session_stops_before_verification_even_on_failure(self):
        self.hold()
        original = tm.verify

        def verify(*args, **kwargs):
            self.spark.stop.assert_called_once()
            return original(*args, **kwargs)

        with patch.object(tm, "verify", verify):
            self.inspect("mandatory")
        self.spark.stop.reset_mock()
        self.spark.conf.set.side_effect = RuntimeError(self.secret)
        self.inspect(ops.PAUSE, 1)
        self.spark.stop.assert_called_once()

    def test_receipt_collision_and_link_to_checkout(self):
        self.hold()
        root = self.checkout()
        with patch.object(ops.Path, "resolve", return_value=root):
            self.refuse("receipts inside")
        with patch.object(ops, "uuid4", return_value=NS(hex="existing")):
            path = self.folder / "existing.json"
            path.write_text("preserved")
            self.refuse("cannot prepare receipt")
            self.assertEqual(path.read_text(), "preserved")

    def test_404_must_stay_gone_and_final_state_must_stay_terminal(self):
        self.hold()
        self.client.run = NotFound()
        self.call(TERM, approval=RECORD, writes=1)
        for first, last in ((NotFound(), job_run()), (job_run(), job_run(current="RUNNING"))):
            with patch.object(self.jobs, "get_run", side_effect=[first, first, last]):
                self.refuse("run or repair changed")

    def test_changed_or_ambiguous_ownership(self):
        self.hold()
        self.spark.run("UPDATE metadata_gold_writer_guard SET owner=:owner", owner="bad'owner")
        self.refuse("invalid Gold owner")
        self.spark.run("UPDATE metadata_gold_writer_guard SET owner=:owner", owner=self.secret)
        self.w.store.create(replace(self.w.row(), execution_id=self.w.execution(label="other").execution_id,
                                    label="other", admission_sequence=3))
        self.refuse(ops.PAUSE)

    def test_record_without_admission_requires_unfinished_night_until_write(self):
        self.hold()
        self.client.pages = [[]]
        self.w.store.release(self.w.store.guard())
        original = ops.receipt_folder

        def settle(*args):
            self.spark.run("UPDATE metadata_pipeline_executions SET status='FAILED'")
            return original(*args)

        with patch.object(ops, "receipt_folder", settle):
            self.refuse("unfinished night changed", TERM, RECORD)

    def test_statement_running_overrides_operator_proof(self):
        self.hold()
        self.client.pages = [[]]
        self.call(TERM, approval=RECORD, writes=1)
        self.client.pages = [[statement("RUNNING", task="71")]]
        self.refuse("OUTSTANDING")
        self.refuse("OUTSTANDING", TERM, RECORD)
        self.inspect(ops.WAIT)

    def test_quiet_boundaries(self):
        for minute, blocked in ((-1, False), (0, True), (89, True), (90, False)):
            when = NOW.replace(hour=0, minute=0, second=0) + timedelta(minutes=minute)
            with patch.object(ops, "now", return_value=when):
                if blocked:
                    with self.assertRaises(ops.Refusal):
                        ops.quiet_check()
                else:
                    ops.quiet_check()

    def test_missed_start_uses_new_label_if_scheduled_exists(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.w.now += timedelta(hours=24)
        self.schedule.pause_status = "UNPAUSED"
        self.w.store.create(replace(self.w.row(), execution_id=self.w.execution(day="2027-01-01").execution_id,
                                    logical_date="2027-01-01", status="FAILED", error_code="failed",
                                    admission_sequence=2))
        self.w.store.create(replace(self.w.row(), execution_id=self.w.execution(label="later").execution_id,
                                    label="later", admission_sequence=3))
        self.assertIn('"label":"recovery-', self.inspect("run-now"))

    def test_complete_failed_admission_and_invalid_parameters(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.w.store.acquire(self.w.store.guard(), self.w.row().execution_id, "7")
        self.client.run.job_parameters = []
        self.inspect("repair-run")
        self.client.run.job_parameters = [NS(name=k, value=v) for k, v in ops.parameters(self.w.row(), 0).items()]
        self.inspect("repair-run")
        self.w.store.save(self.w.row(), status="FAILED", error_code="publication_not_live")
        self.inspect("repair-run")

    def test_scope_change_and_unreadable_schedule(self):
        self.hold()
        self.spark.run("UPDATE metadata_pipeline_executions SET config_sha256=:digest", digest="0" * 64)
        self.refuse("scope changed")
        self.inspect(ops.PAUSE)
        self.schedule.pause_status = "UNPAUSED"
        self.schedule.timezone_id = "UTC"
        self.inspect(ops.PAUSE)

    def test_terminal_dead_snapshot_has_no_owner_to_take_over(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.w.store.save(self.w.row(), status="FAILED", error_code="publication_not_live")
        self.w.now += timedelta(hours=31)
        self.client.pages = [[]]
        self.assertIn("Do not repair", self.inspect("run-now"))
        self.refuse("not named", TERM, RECORD)

    def test_guard_younger_than_proof(self):
        for kind, gone in product(("gold", "publisher"), (False, True)):
            with self.subTest(kind=kind, gone=gone):
                self.fresh()
                self.hold(kind)
                guard = ops.read_guard(self.spark, kind)
                self.assertLess(START * 1000, guard.acquired)
                self.assertLess(guard.acquired, END * 1000)
                cutoff = END * 1000
                if gone:
                    self.client.run = NotFound()
                    self.call(TERM, approval=RECORD, writes=1)
                    cutoff = self.w.store.termination_statement("7")["at_us"]
                table = "gold_writer_guard" if kind == "gold" else "publisher_guard"
                args = ["release", kind, "--job-run", "7", "--generation", "2", "--start-compute"]
                approval = f"RELEASE {kind.upper()} GENERATION 2 JOB RUN 7"
                self.spark.run(f"UPDATE metadata_{table} SET generation=2, acquired_at=:a", a=cutoff + 1)
                self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
                self.refuse("guard taken after the run ended. " + ops.PAUSE, args, approval)
                self.spark.run(f"UPDATE metadata_{table} SET acquired_at=:a", a=cutoff)
                self.inspect("release " + kind)
                self.call(args, approval=approval, writes=1)

    def test_platform_failure(self):
        for index in (3, 4, 5, 7, 8, 10):
            with self.subTest(index=index):
                self.fresh()
                if index in (3, 4):
                    self.hold("gold" if index == 3 else "publisher")
                elif index == 5:
                    self.hold("publisher")
                    self.call(["release", "publisher", *RELEASE[2:]], approval=PUBLISHER, writes=1)
                    self.w.now += timedelta(hours=31)
                elif index == 7:
                    self.w.store.acquire(self.w.store.guard(), self.w.execution().execution_id, "7")
                else:
                    self.w.script["silver"] = ["CRASH" if index == 8 else "BLOCKED"]
                    self.w.night(job="7")
                self.client.run = job_run(legacy="INTERNAL_ERROR", result="FAILED",
                                          code="CLUSTER_ERROR", kind="CLOUD_FAILURE")
                if index == 7:
                    self.defaults()
                self.inspect(ops.PAUSE if index in (3, 4, 5) else "repair-run")
                if index == 7:
                    self.w.now += timedelta(days=2)
                    self.inspect(ops.PAUSE)

    def defaults(self):
        self.client.run.job_parameters = [NS(name=k, default=v) for k, v in dict(
            scope=SCOPE, logical_date="{{job.start_time.iso_date}}", label="scheduled", generation="0").items()]

    def test_scheduled_defaults(self):
        self.w.store.acquire(self.w.store.guard(), self.w.execution().execution_id, "7")
        self.defaults()
        self.client.run.start_time = micros(NOW) // 1000
        self.assertIn('"logical_date":"2026-12-31"', self.inspect("repair-run"))
        self.client.run.job_parameters.pop(1)
        self.inspect("repair-run")
        self.client.run.start_time -= 86400000
        self.inspect(ops.PAUSE, 1)
        self.client.run.start_time += 86400000
        self.client.run.job_parameters[0].default = "{{scope}}"
        self.inspect(ops.PAUSE, 1)

    def test_two_published(self):
        self.w.now -= timedelta(days=1)
        self.assertEqual(self.w.night(day="2026-12-30", job="6"), {})
        self.w.now = NOW + timedelta(hours=10)
        self.spark.fault = {self.spark.count + 9: "kill after"}
        with self.assertRaises(durable.Killed):
            self.w.night(job="7")
        self.assertTrue(self.spark.dead)
        self.spark.dead, self.spark.fault = False, {}
        records = ops.delta.DeltaPublicationRegistry(self.spark).list()
        self.assertEqual(sum(r.status == "PUBLISHED" for r in records), 2)
        self.inspect("release publisher")
        self.call(["release", "publisher", "--job-run", "7", "--generation", "2", "--start-compute"],
                  approval="RELEASE PUBLISHER GENERATION 2 JOB RUN 7", writes=1)
        self.w.store.save(self.w.row(), status="COMPLETE")
        self.w.store.release(self.w.store.guard())
        self.inspect(ops.PAUSE)
        self.w.now += timedelta(days=2)
        self.inspect(ops.PAUSE)

    def test_interrupt_after_write(self):
        self.hold()
        with patch.object(ops, "after_release", side_effect=KeyboardInterrupt) as fault:
            text = self.call(RELEASE, approval=GOLD, writes=1)
        fault.assert_called_once()
        self.assertNotIn("Refused", text)
        self.assertIsNone(self.w.store.gold_owner())

    def test_encoding_after_write(self):
        self.hold()
        class AsciiOutput(StringIO):
            def write(self, text):
                text.encode("ascii")
                return super().write(text)

        output = AsciiOutput()
        self.spark.sent.clear()
        with redirect_stdout(output), patch.object(ops, "after_release", return_value="check \u2603"):
            code = ops.main(["--profile", "test", *RELEASE, "--execute", "--approval", GOLD,
                             "--receipts", str(self.folder)])
        self.assertEqual(code, 0)
        self.assertEqual(len(self.spark.sent), 1)
        self.assertNotIn("Refused", output.getvalue())
        self.assertIn(r"\u2603", output.getvalue())

    def test_receipt_completion_failure(self):
        self.hold()
        original = ops.ownership.Claim.release
        before = []

        def release(claim, spark):
            path, = self.folder.glob("*.json")
            before.append(json.loads(path.read_text()))
            original(claim, spark)

        with patch.object(ops.ownership.Claim, "release", release), patch.object(
                Path, "replace", side_effect=OSError(self.secret)) as fault:
            text = self.call(RELEASE, approval=GOLD, writes=1, incomplete=True)
        fault.assert_called_once()
        self.assertEqual(before, [self.receipt])
        self.assertEqual(self.receipt["job_run"], "7")
        self.assertIn("must be completed by hand", text)
        self.assertIn(next(self.folder.glob("*.json")).name, text)
        self.assertNotIn("Refused", text)

    def test_gone_admission_number(self):
        self.w.store.acquire(self.w.store.guard(), self.w.execution().execution_id, "7")
        self.client.run = NotFound()
        text = self.call(INSPECT)
        self.assertIn("Admission job run 7", text)
        self.assertIn("--job-run 7", text.split("Next step:")[1])

    def test_older_job(self):
        self.hold()
        self.client.run.job_id = 6
        text = self.call(INSPECT, 1)
        self.assertIn("different job ID", text)
        self.assertTrue(text.strip().endswith(ops.PAUSE))

    def test_unknown_cron(self):
        self.hold()
        self.schedule.pause_status = "UNPAUSED"
        self.schedule.quartz_cron_expression = "?"
        self.inspect("release gold")
        self.fresh()
        self.assertEqual(self.w.night(job="7"), {})
        self.schedule.pause_status = "UNPAUSED"
        self.schedule.quartz_cron_expression = "?"
        self.inspect(ops.PAUSE)
        self.w.now += timedelta(hours=31)
        self.inspect("Nothing blocks")

    def test_repair_before_gold(self):
        self.w.ready = False
        self.w.night(job="7")
        earlier = repair()
        earlier.start_time = START + 1000
        self.client.run.repair_history = [earlier]
        self.assertIn('"latest_repair_id":42', self.inspect("Repair once"))
        self.client.run.repair_history.append(repair(43))
        self.inspect("persists")

    def test_missed_yesterday(self):
        self.assertEqual(self.w.night(job="7", label="manual"), {})
        self.schedule.pause_status = "UNPAUSED"
        self.w.now += timedelta(hours=12)
        self.inspect("Nothing to do")
        self.spark.run("UPDATE metadata_pipeline_executions SET logical_date='2026-12-30'")
        self.assertIn('"label":"recovery-', self.inspect("run-now"))
        self.w.now += timedelta(hours=3)
        self.assertIn('"label":"scheduled"', self.inspect("run-now"))

    def test_midnight_grace_period(self):
        self.assertEqual(self.w.night(job="7", label="manual"), {})
        self.schedule.pause_status = "UNPAUSED"
        self.schedule.quartz_cron_expression = "0 55 23 * * ?"
        self.w.now = NOW + timedelta(hours=21)
        self.assertIn('"label":"recovery-', self.inspect("run-now"))
        self.spark.run("UPDATE metadata_pipeline_executions SET logical_date='2026-12-30'")
        self.inspect("Nothing to do")

    def test_other_unfinished_proof(self):
        self.w.task("open_execution", job="8")
        self.w.store.release(self.w.store.guard())
        self.w.store.acquire(self.w.store.guard(), self.w.execution(label="other").execution_id, "7")
        self.client.run = {7: NotFound(), 8: NotFound()}
        self.w.store._state(self.w.store.guard(), "job_run:7", {})
        self.inspect(ops.PAUSE)
        self.w.store._state(self.w.store.guard(), "job_run:8", {})
        self.inspect("run-now")

    def test_revoke_same_gold_id(self):
        self.hold("publisher")
        self.spark.run("UPDATE metadata_publisher_guard SET holder=replace(holder, 'publish:', 'revoke:')")
        self.refuse(ops.PAUSE, ["release", "publisher", *RELEASE[2:]], PUBLISHER)
        self.inspect(ops.PAUSE)

    def test_receipts_below_checkout(self):
        self.hold()
        nested = self.checkout() / "reports" / "receipts"
        nested.mkdir(parents=True)
        self.refuse("receipts inside", folder=nested)
        self.client.pages = [[]]
        self.refuse("receipts inside", TERM, RECORD, nested)

    def test_night_changed_before_write(self):
        self.hold()

        def change(*args):
            self.spark.run("UPDATE metadata_pipeline_executions SET revision=revision+1")
            return self.folder

        with patch.object(ops, "receipt_folder", change):
            self.refuse("guard owner changed")

    def test_newest_changed_before_write(self):
        self.hold()

        def change(*args):
            # A different writer admits the later night.
            with patch.object(self.spark, "sent", []):
                self.w.store.create(replace(self.w.row(), execution_id=self.w.execution(label="later").execution_id,
                                            label="later", admission_sequence=3, gold_run_id=None))
            return self.folder

        with patch.object(ops, "receipt_folder", change):
            self.refuse("night changed")

    def test_statement_changed_before_write(self):
        self.hold()
        self.client.run = NotFound()
        self.call(TERM, approval=RECORD, writes=1)

        def change(*args):
            self.spark.run("UPDATE metadata_orchestration_guard SET reviews_json='{}'")
            return self.folder

        with patch.object(ops, "receipt_folder", change):
            self.refuse("termination statement changed")

    def test_ctrl_c_during_write(self):
        for mode in ("gold", "termination", "review"):
            self.fresh()
            if mode == "review":
                args, approval = self.review()
            else:
                self.hold()
                args, approval = (TERM, RECORD) if mode == "termination" else (RELEASE, GOLD)
                if mode == "termination":
                    self.client.pages = [[]]
            self.spark.failure = "interrupt"
            text = self.call(args, 2, approval, writes=1)
            self.assertTrue(self.spark.used)
            self.assertIn("outcome unknown: run inspect, do not repeat", text)
            self.assertNotIn("Refused", text)

    def test_unknown_repair_type(self):
        item = repair()
        item.type = "UNKNOWN"
        self.client.run.repair_history = [item]
        self.refuse("ambiguous repair history")
        self.refuse("ambiguous repair history", TERM, RECORD)
        self.connect.assert_not_called()

    def test_missing_repair_id(self):
        item = repair()
        del item.id
        self.client.run.repair_history = [item]
        self.refuse("missing repair id")
        self.refuse("missing repair id", TERM, RECORD)
        self.connect.assert_not_called()

    def test_dead_before_expiry(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.w.store.save(self.w.row(), status="FAILED", error_code="publication_not_live")
        record, = ops.delta.DeltaPublicationRegistry(self.spark).list()
        self.assertFalse(ops.is_dead(record, ops.now()))
        for status in ("FAILED", "EXPIRED", "REVOKED", "SUPERSEDED"):
            with self.subTest(status=status), patch.object(ops.delta.DeltaPublicationRegistry, "list",
                                                          return_value=[replace(record, status=status)]):
                self.inspect("Do not repair")

    def test_paused_next_day(self):
        self.assertEqual(self.w.night(job="7"), {})
        self.w.now += timedelta(days=1)
        self.inspect("Nothing to do")

    def test_older_guard_behind_settled(self):
        self.hold()
        self.w.store.create(replace(self.w.row(), execution_id=self.w.execution(label="later").execution_id,
                                    label="later", admission_sequence=3, status="FAILED", gold_run_id=None))
        self.inspect(ops.PAUSE)
        self.refuse("later night")

    def test_yesterday_without_row(self):
        self.w.store.acquire(self.w.store.guard(), self.w.execution().execution_id, "7")
        self.defaults()
        self.w.now += timedelta(days=1)
        self.assertIn('"logical_date":"2026-12-31"', self.inspect("repair-run"))

    def test_failed_run_gone(self):
        self.w.script["silver"] = ["BLOCKED"]
        self.w.night(job="7")
        self.client.run = NotFound()
        self.assertIn(self.w.row().error_code, self.inspect("run-now"))

    def test_two_unfinished_gold_runs(self):
        self.hold()
        self.call(RELEASE, approval=GOLD, writes=1)
        self.inspect("repair-run")
        self.spark.run("INSERT INTO metadata_pipeline_runs SELECT :id, pipeline_name, source_id, country_code, "
                       "role_id, status, error_code, dictionary_version, started_at FROM metadata_pipeline_runs "
                       "WHERE role_id='gold'", id=str(uuid4()))
        self.inspect(ops.PAUSE)

    def test_receipt_temporarily_locked(self):
        self.hold()
        replace_file = Path.replace
        attempts = []

        def locked_once(path, target):
            attempts.append(target)
            if len(attempts) == 1:
                raise PermissionError()
            return replace_file(path, target)

        with patch.object(Path, "replace", locked_once):
            text = self.call(RELEASE, approval=GOLD, writes=1)
        self.assertGreaterEqual(len(attempts), 2)
        self.assertEqual(len(set(attempts)), 1)
        self.assertNotIn("by hand", text)

    def test_foreign_guard_then_repair(self):
        for kind in ("gold", "publisher"):
            with self.subTest(kind=kind):
                self.fresh()
                self.hold(kind)
                guard = ops.read_guard(self.spark, kind)
                self.call(["release", kind, *RELEASE[2:]], approval=GOLD if kind == "gold" else PUBLISHER,
                          writes=1)
                table, holder = (("gold_writer_guard", "run_id") if kind == "gold"
                                 else ("publisher_guard", "holder"))
                self.w.now += timedelta(hours=3)
                self.spark.run(f"UPDATE metadata_{table} SET generation=2, owner=:o, {holder}=:h, acquired_at=:a",
                               o=uuid4().hex, h=guard.holder, a=(END + 60000) * 1000)
                args = ["release", kind, "--job-run", "7", "--generation", "2", "--start-compute"]
                approval = f"RELEASE {kind.upper()} GENERATION 2 JOB RUN 7"
                run = self.client.run
                later = repair()
                later.start_time, later.end_time = END + 120000, END + 240000
                run.repair_history = [later]
                run.end_time = later.end_time
                task = part(73, end=later.end_time - 1000)
                task.task_key = "build_gold" if kind == "gold" else "rehearse_publication"
                task.start_time = later.start_time + 1000
                run.tasks.append(task)
                self.client.pages[0] = [*self.client.pages[0], statement(run="7", task="73")]
                self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
                self.refuse("guard taken after the run ended. " + ops.PAUSE, args, approval)
                # An acquisition inside the repair but before its task is still foreign.
                self.spark.run(f"UPDATE metadata_{table} SET acquired_at=:a", a=task.start_time * 1000 - 1)
                self.refuse("guard taken after the run ended", args, approval)
                self.spark.run(f"UPDATE metadata_{table} SET acquired_at=:a", a=task.start_time * 1000)
                self.inspect("release " + kind)
                self.call(args, approval=approval, writes=1)
                self.assertIsNone(ops.read_guard(self.spark, kind).holder)

    def test_missing_or_malformed_attempt(self):
        self.hold()
        task = self.client.run.tasks[0]
        for field, value in (("task_key", "close_execution"), ("start_time", None),
                             ("start_time", float(START)), ("end_time", float(END))):
            with self.subTest(field=field, value=value), patch.object(task, field, value):
                self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
                self.refuse("guard taken after the run ended")

    def test_attempt_changed_before_write(self):
        self.hold()
        for field, value in (("task_key", "another_task"), ("start_time", START + 1), ("end_time", END - 1)):
            changed = job_run()
            setattr(changed.tasks[1], field, value)
            with self.subTest(field=field), patch.object(self.jobs, "get_run", side_effect=[
                    self.client.run, self.client.run, changed]) as lookup:
                self.refuse("run or repair changed")
                self.assertEqual(lookup.call_count, 3)

    def test_gone_guard_time(self):
        for kind in ("gold", "publisher"):
            self.fresh()
            self.hold(kind)
            self.client.run = NotFound()
            table = "gold_writer_guard" if kind == "gold" else "publisher_guard"
            self.spark.run(f"UPDATE metadata_{table} SET acquired_at=acquired_at+123")
            expected = (self.w.now + timedelta(microseconds=123)).isoformat().replace("+00:00", "Z")
            step = self.inspect("record termination")
            self.assertIn(expected, step)
            self.assertIn("record the statement only if the guard was taken by this job run.", step.lower())
            self.call(TERM, approval=RECORD, writes=1)
            args = ["release", kind, *RELEASE[2:]]
            self.assertIn(expected, self.call(args))
            self.call(args, approval=GOLD if kind == "gold" else PUBLISHER, writes=1)
            self.assertEqual(self.receipt["guard_acquired_utc"], expected)

    def test_full_disk_initial_receipt(self):
        self.hold()
        for fragment in ("", '{"utc":'):
            def full_disk(data, stream, **kwargs):
                stream.write(fragment)
                raise OSError(28, "disk full")

            with self.subTest(fragment=fragment), patch.object(ops.json, "dump", side_effect=full_disk) as fault:
                self.refuse("cannot prepare receipt")
                fault.assert_called_once()
                self.assertEqual(list(self.folder.iterdir()), [])
                self.assertIsNotNone(self.w.store.gold_owner())

    def test_unverified_guard_after_end(self):
        self.hold()
        self.client.pages = [[]]
        self.spark.run("UPDATE metadata_gold_writer_guard SET acquired_at=:a", a=END * 1000 + 1)
        self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
        self.refuse("end not proven")
        self.call(TERM, approval=RECORD, writes=1)
        self.assertGreater(self.w.store.termination_statement("7")["at_us"], END * 1000 + 1)
        self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
        self.refuse("guard taken after the run ended")

    def test_reporting_failures_preserve_outcome(self):
        report = ops.report
        for code, fault in ((2, KeyboardInterrupt()), (0, BrokenPipeError())):
            self.fresh()
            self.hold()
            if code:
                self.spark.failure = "interrupt"
            broken = []

            def fail(*parts):
                if self.spark.sent:
                    broken.append(parts[0])
                    raise fault
                report(*parts)

            with patch.object(ops, "report", fail):
                text = self.call(RELEASE, code, GOLD, writes=1)
            self.assertTrue(broken)
            self.assertFalse(any("Refused" in line for line in broken))
            self.assertNotIn("Refused", text)

    def test_receipt_locked_or_interrupted(self):
        for fault, count in ((PermissionError(), 4), (KeyboardInterrupt(), 1)):
            self.fresh()
            self.hold()
            with patch.object(Path, "replace", side_effect=fault) as rename, patch.object(ops.time, "sleep"):
                text = self.call(RELEASE, approval=GOLD, writes=1, incomplete=True)
            self.assertEqual(rename.call_count, count)
            receipt, = self.folder.iterdir()
            self.assertEqual(receipt.suffix, ".json")
            self.assertIn(receipt.name, text)
            self.assertIn("must be completed by hand", text)
            self.assertIsNone(self.w.store.gold_owner())

    def test_admission_generation_and_value_precedence(self):
        self.w.script["silver"] = ["BLOCKED"]
        self.w.night(job="7", generation="3")
        row = self.w.row()
        self.assertEqual(row.status, "FAILED")
        self.w.store.acquire(self.w.store.guard(), row.execution_id, "7")
        self.assertIn('"generation":"4"', self.inspect("Fix the cause"))
        self.fresh()
        self.w.store.acquire(self.w.store.guard(), self.w.execution(label="manual").execution_id, "7")
        self.defaults()
        self.client.run.job_parameters[2].value = "manual"
        self.client.run.job_parameters[3].value = "3"
        self.assertIn('"generation":"3"', self.inspect('"label":"manual"'))

    def test_today_complete_after_missed_yesterday(self):
        self.assertEqual(self.w.night(job="7", label="manual"), {})
        self.schedule.pause_status = "UNPAUSED"
        self.schedule.quartz_cron_expression = "0 0 14 * * ?"
        self.assertIn("scheduled start missing", self.call(INSPECT))
        self.assertEqual(self.inspect("Nothing to do.").strip(), "Nothing to do.")

    def test_cancelled_repair_cannot_cover_foreign_guard(self):
        for kind, invalid in product(("gold", "publisher"), ("skipped", "reversed")):
            self.fresh()
            self.hold(kind)
            table = "gold_writer_guard" if kind == "gold" else "publisher_guard"
            self.w.now += timedelta(hours=4)
            self.spark.run(f"UPDATE metadata_{table} SET generation=2, owner=:o, acquired_at=:a",
                           o=uuid4().hex, a=(END + 3600000) * 1000)
            guard = ops.read_guard(self.spark, kind)
            run = self.client.run
            later = repair()
            later.start_time, later.end_time = END + 7200000, END + 10800000
            run.repair_history = [later]
            run.end_time = later.end_time
            if invalid == "skipped":
                task = part(73, end=later.end_time, legacy="SKIPPED", result="UPSTREAM_CANCELED",
                            code="UPSTREAM_CANCELED")
                task.start_time = 0
            else:
                task = part(73, end=later.end_time - 1000)
                task.start_time = task.end_time + 1
                self.client.pages[0] = [*self.client.pages[0], statement(run="7", task="73")]
            task.task_key = "build_gold" if kind == "gold" else "rehearse_publication"
            run.tasks.append(task)
            with self.subTest(kind=kind, invalid=invalid, action="inspect"):
                self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
            with self.subTest(kind=kind, invalid=invalid, action="release"):
                args = ["release", kind, "--job-run", "7", "--generation", "2", "--start-compute"]
                self.refuse("guard taken after the run ended. " + ops.PAUSE, args,
                            f"RELEASE {kind.upper()} GENERATION 2 JOB RUN 7")
                self.assertEqual(ops.read_guard(self.spark, kind), guard)

    def test_only_attempts_that_started_cover_a_guard(self):
        """Shapes as the Jobs API returns them. The guard is taken at the one instant that a task
        skipped after a failure spans, so its times alone would cover it."""
        skipped = [dict(legacy="SKIPPED", result="UPSTREAM_FAILED", code="SKIPPED"),
                   dict(legacy="SKIPPED", result="UPSTREAM_CANCELED", code="SKIPPED"),
                   dict(legacy="SKIPPED", result="EXCLUDED", code="SKIPPED")]
        ran = [dict(legacy="TERMINATED", result="SUCCESS", code="SUCCESS"),
               dict(legacy="TERMINATED", result="FAILED", code="RUN_EXECUTION_ERROR", kind="CLIENT_ERROR"),
               dict(legacy="TERMINATED", result="CANCELED", code="USER_CANCELED")]
        for kind, (shape, covers) in product(("gold", "publisher"), [(s, False) for s in skipped] + [(s, True) for s in ran]):
            with self.subTest(kind=kind, result=shape["result"]):
                self.fresh()
                self.hold(kind)
                self.w.now += timedelta(hours=4)
                instant = END + 3600000
                table = "gold_writer_guard" if kind == "gold" else "publisher_guard"
                self.spark.run(f"UPDATE metadata_{table} SET generation=2, acquired_at=:a", a=instant * 1000)
                guard, run, later = ops.read_guard(self.spark, kind), self.client.run, repair()
                later.start_time, later.end_time = instant, instant + 60000
                run.repair_history, run.end_time = [later], later.end_time
                task = part(73, end=instant, **shape)
                task.task_key = "build_gold" if kind == "gold" else "rehearse_publication"
                task.start_time = instant  # start and end are equal and not zero
                run.tasks.append(task)
                self.client.pages[0] = [*self.client.pages[0], statement(run="7", task="73")]
                args = ["release", kind, "--job-run", "7", "--generation", "2", "--start-compute"]
                approval = f"RELEASE {kind.upper()} GENERATION 2 JOB RUN 7"
                if covers:
                    self.inspect("release " + kind)
                    self.call(args, approval=approval, writes=1)
                    self.assertIsNone(ops.read_guard(self.spark, kind).holder)
                else:
                    self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
                    self.refuse("guard taken after the run ended. " + ops.PAUSE, args, approval)
                    self.assertEqual(ops.read_guard(self.spark, kind), guard)

    def test_start_zero_never_covers_even_without_a_reason(self):
        for kind, key in (("gold", "build_gold"), ("publisher", "rehearse_publication")):
            with self.subTest(kind=kind):
                self.fresh()
                self.hold(kind)
                task, = [t for t in self.client.run.tasks if t.task_key == key]
                task.start_time = 0  # nothing says that it was skipped
                self.assertTrue(tm._started(task))
                self.assertEqual(self.inspect(ops.PAUSE).strip(), ops.PAUSE)
                self.refuse("guard taken after the run ended", ["release", kind, *RELEASE[2:]],
                            GOLD if kind == "gold" else PUBLISHER)

    def test_a_changed_reason_of_an_attempt_is_a_changed_run(self):
        self.hold()
        changed = job_run()
        changed.tasks[1].state = NS(life_cycle_state="SKIPPED", result_state="UPSTREAM_FAILED")
        with patch.object(self.jobs, "get_run", side_effect=[self.client.run, self.client.run, changed]):
            self.refuse("run or repair changed")
