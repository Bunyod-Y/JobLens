"""The sixteen steps of the runtime campaign. Everything that touches Databricks goes through
``platform`` (see platform.py), so the whole campaign also runs against local stand-ins.

A step raises when its expectation does not hold. The driver then writes the receipt and
stops. Summaries hold counts, states and names only: no evidence references, no posting
content, no addresses. Procedure and budget: docs/phase_9_runtime_manifest.md
"""
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import runpy
import sys
import time

from data_platform.gold import inputs
from data_platform.gold.context import snapshot_id
from data_platform.gold.inputs import require
from data_platform.orchestration import context, stages, state as st
from data_platform.orchestration.state import Store
from data_platform.publishing.authorization import SYNTHETIC_SOURCE_POLICY, Channel
from data_platform.publishing.delta_adapters import open_delta_control
from data_platform.publishing.errors import ObjectExists, ObjectNotFound, PublisherBusy
from data_platform.publishing.publisher import SnapshotPublisher
from tests.publishing_runtime import probes
from tests.runtime_campaign import driver, origins
from tests.runtime_campaign.driver import (
    PHASE_8_NIGHT_SECONDS, STEPS, StepBlocked, StepPaused, read_summary, remember)

SCOPE, POINTER = "mock:GB:data_engineer", "data/current.json"
TASKS = list(stages.TASKS)
PHASE_8_STATEMENTS = 863
# The five scripts that need a workspace and were deferred by package C, with the number of
# results each one records.
SCRIPTS = {"tests/bronze/test_bronze_ingestion.py": 35, "tests/bronze/test_bronze_recovery.py": 2,
           "tests/silver/test_silver_transformations.py": 24, "tests/silver/test_silver_history.py": 9,
           "tests/silver/test_silver_recovery.py": 7}
NOT_REPEATABLE = ("probes_provision", "probes_compatibility", "probes_contention")
COUNTS_ALL_NEW_ROWS = "tests/silver/test_silver_transformations.py"
# The 21 production targets of the Phase 8 baseline.
PRODUCTION = tuple(f"joblens.{name}" for name in (
    "bronze.adzuna_jobs", "bronze.latest_payload_hash", "gold.filter_options", "gold.homepage_metrics",
    "gold.job_explorer", "gold.market_trends", "gold.salary_statistics", "gold.skill_demand", "gold.source_coverage",
    "metadata.checkpoints", "metadata.data_quality_results", "metadata.gold_build_inputs",
    "metadata.gold_writer_guard", "metadata.pipeline_runs", "metadata.posting_observations",
    "metadata.query_manifests", "metadata.snapshot_registry", "quarantine.rejected_postings",
    "silver.job_postings", "silver.job_postings_history", "silver.job_skills"))
PRIVATE = ("phase8-synthetic-fixture-no-external-authorization", "Synthetic posting, not a real vacancy")


def production_state(spark):
    """Identity, version and row count of every production target. Reads only.

    A list and not a mapping: receipts refuse field names such as salary_statistics.
    """
    found = []
    for name in PRODUCTION:
        try:
            detail = spark.sql(f"DESCRIBE DETAIL {name}").collect()[0]
        except Exception as exc:
            require(probes._extract_condition(exc) in ("TABLE_OR_VIEW_NOT_FOUND", "DELTA_MISSING_DELTA_TABLE"),
                    f"{name} cannot be inspected")
            found.append({"target": name, "state": "ABSENT"})
            continue
        version = spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").collect()[0]["version"]
        rows = spark.sql(f"SELECT COUNT(*) AS n FROM {name}").collect()[0]["n"]
        found.append({"target": name, "identity": detail["id"], "version": version, "rows": rows})
    return found


def overlap(statements):
    """Highest number of statements that ran at the same time."""
    events = sorted([(item["start_ms"], 1) for item in statements] + [(item["end_ms"], -1) for item in statements],
                    key=lambda event: (event[0], event[1]))
    level = highest = 0
    for _, change in events:
        level += change
        highest = max(highest, level)
    return highest


class Steps:
    def __init__(self, platform, config, commit, alert_confirmed=False):
        self.platform, self.config, self.commit = platform, config, commit
        self.campaign, self.alert_confirmed, self.waited = config.campaign_id, alert_confirmed, []

    def handlers(self):
        return {spec.name: self._step(spec.name) for spec in STEPS}

    def _step(self, name):
        def run(_):
            self.waited = []  # job runs that this step waited for
            try:
                outcome = getattr(self, name)()
            except StepPaused:
                raise
            except Exception as failure:
                # A verdict needs an answer. Steps 3 to 5 cannot be repeated, so they fail anyway.
                judged = isinstance(failure, StepBlocked) and failure.code != "INTEGRATION_SCRIPT_FAILED"
                if name in NOT_REPEATABLE or judged or self.platform.reachable():
                    raise
                raise StepPaused(f"the Spark session was lost ({type(failure).__name__}); check the connection and the "
                                 "quota, then repeat the command") from failure
            summary, missing = outcome if isinstance(outcome, tuple) else (outcome, [])
            found = {"summary": summary, "not_checked": missing}
            if self.waited:
                found["elapsed_seconds"] = sum(map(self.platform.seconds, self.waited))
            return found
        return run

    # ----- shared helpers ----------------------------------------------------------------

    @property
    def spark(self):
        return self.platform.spark()

    def _before(self, name):
        return read_summary(self.config, name)

    def _execution(self, night):
        return context.parse_execution(scope=SCOPE, logical_date=night["logical_date"], label=night["label"],
                                       generation="0", job_run_id=str(night["job_run"]), code_commit=self.commit)

    def _approved_checkout(self):
        """The files are the campaign commit, and every loaded project module comes from them.
        Returns how many modules that are."""
        root = Path(self.config.repo_root)
        try:
            commit = driver._check_git_clean(root)
        except driver.CampaignRefused as exc:
            raise origins.CheckoutMismatch(str(exc)) from exc
        if commit != self.commit:
            raise origins.CheckoutMismatch("the checkout is not at the campaign commit")
        with origins.only(root):
            return len(origins.loaded(root)[0])

    def _once(self, name, make):
        return remember(self.config, self.commit, name, make)

    def _plan(self, prefix):
        """Date and label of a night, fixed before it starts."""
        return self._once(f"{prefix}_night", lambda: {
            "logical_date": (self.platform.now() + context.SCHEDULE_OFFSET).date().isoformat(),
            "label": f"{prefix}-{self.campaign[:12]}"})

    def _wait(self, run_id):
        self.waited.append(run_id)
        return self.platform.wait(run_id)

    def _start(self, prefix):
        """Start the night, or find its run again after this process was interrupted."""
        night = self._plan(prefix)
        return {**night, **self._once(f"{prefix}_run", lambda: {
            "job_run": str(self.platform.start_night(night, f"{self.campaign}-{prefix}"))})}

    def _live(self):
        """The live pointer and a digest over everything a reader of it loads."""
        control = open_delta_control(self.spark)
        try:
            pointer = control.storage.read(POINTER).data
        except ObjectNotFound:
            return {"snapshot": None, "sha256": None}
        sid = json.loads(pointer)["snapshot_id"]
        files = [pointer] + [control.storage.read(f"data/v/{sid}/{name}.json").data
                             for name in ("manifest", "jobs", "facets")]
        return {"snapshot": sid, "sha256": sha256(b"".join(files)).hexdigest()}

    def _guards_free(self):
        store = Store(self.spark)
        require(store.guard().free and store.gold_owner() is None
                and open_delta_control(self.spark).guard.inspect()["owner"] is None, "A guard is still held")

    def _complete(self, night):
        """All durable evidence of one successful night."""
        execution = self._execution(night)
        row = Store(self.spark).find(execution.execution_id)
        require(row is not None and row.status == st.COMPLETE and row.code_commit == self.commit,
                "The night is not complete")
        sid, live = snapshot_id(row.gold_run_id), self._live()
        record = open_delta_control(self.spark).registry.get(sid)
        require(live["snapshot"] == sid and record is not None and record.status == "PUBLISHED"
                and row.publication["durable"] is True, "The snapshot of the night is not live")
        begin, end = (datetime.fromisoformat(value) for value in (record.published_at, record.expires_at))
        require(end - begin == timedelta(hours=30), "The snapshot does not expire after 30 hours")
        health = self.spark.sql(
            f"SELECT status, report_json FROM {inputs.table('metadata', 'operational_health')} "
            "WHERE execution_id = :id AND job_run_id = :job",
            args={"id": execution.execution_id, "job": row.job_run_id}).collect()
        require(len(health) >= 1, "The health of the night is not recorded")
        require(self.platform.latest_health() in [item["report_json"] for item in health],
                "latest.json does not belong to this night")
        self._guards_free()
        checks = json.loads(health[-1]["report_json"])["checks"]
        return {"execution": execution.execution_id, "snapshot": sid, "live_sha256": live["sha256"],
                "health": health[-1]["status"],
                "health_findings": {item["id"]: item["status"] for item in checks if item["status"] != "OK"}}

    # ----- probes ------------------------------------------------------------------------

    def preflight(self):
        probes.ready(self.spark)
        self._approved_checkout()
        job = self.platform.job()
        require(sorted(job["tasks"]) == sorted(TASKS), "The deployed job has other tasks")  # sorted by the API
        require(job["commits"] == [self.commit], "The deployed job runs another commit")
        require(job["paused"] is True, "The schedule must be paused")
        require(job["active_runs"] == 0, "A run of the job is active")
        require(job["alerts"] > 0, "No failure alert is configured, so step 14 could never pass")
        shared = probes.preflight(self.spark)
        require(all(shared.values()), "Setup script 17 is not applied")
        store = Store(self.spark)
        scope = context.configured_scope(SCOPE)
        require(store.guard().free and store.gold_owner() is None and not store.open_runs(scope)
                and not store.unfinished() and not store.unreviewed_failures(scope), "Earlier work is not settled")
        return {"job_tasks": len(TASKS), "alerts_configured": True,
                "production": production_state(self.spark)}

    def apply_scripts(self):
        for name in ("19_publication_test.sql", "20_operational_health_test.sql"):
            for statement in probes.reviewed(name):
                self.platform.apply(statement)
        state = open_delta_control(self.spark).guard.inspect()  # refuses missing or not Serializable tables
        require(state["owner"] is None, "The publisher guard is held")
        tables = {key: self.platform.constraints(inputs.table("metadata", key)) for key in probes.OWN}
        require(tables == {key: list(names) for key, names in probes.EXPECTED_CONSTRAINTS.items()},
                "A constraint of script 19 is missing")
        require(self.platform.volume_exists(), "The health volume is missing")
        return {"constraints": sum(map(len, tables.values())), "publisher_generation": state["generation"]}

    def probes_provision(self):
        found = probes.provision(self.spark, self.campaign)
        return {"tables": len(found), "constraints": sum(len(item["constraints"]) for item in found.values())}

    def probes_compatibility(self):
        passed = probes.compatibility(self.spark, self.campaign)
        hygiene = probes.logger_hygiene(self.spark, self.campaign)
        return {"checks": len(passed), "logger": hygiene}, (
            [] if hygiene["control_logged"] else ["whether this runtime logs statement parameters at all"])

    def probes_contention(self):
        verdicts, names = [], Counter()
        for kind in probes.RACES:
            for _ in range(3):
                try:
                    armed = probes.arm(self.spark, self.campaign, kind)
                    outcomes = self.platform.together(
                        lambda spark, worker, session: probes.contend(spark, armed, worker, session))
                    unlisted = sorted({name for item in outcomes for name in item["unlisted_conflicts"]})
                    verdict = None if unlisted else probes.judge(self.spark, armed, outcomes)
                except probes.UnlistedConflict as finding:
                    unlisted = finding.names
                except Exception as failure:  # keep what was already proven
                    failure.summary = {"races": len(verdicts), "kind": kind, "verdicts": verdicts}
                    raise
                if unlisted:
                    raise StepBlocked("UNLISTED_DELTA_CONFLICT", unlisted_conflicts=unlisted,
                                      summary={"races": len(verdicts), "kind": kind, "verdicts": verdicts})
                names.update(verdict["loser_conflicts"] or ["none: the condition no longer held"])
                verdicts.append({key: verdict[key] for key in ("kind", "winner", "loser_error", "loser_conflicts")})
        return {"races": len(verdicts), "native_conflicts": dict(names), "verdicts": verdicts}

    def probes_unknown_outcome(self):
        found = probes.unknown_outcome(self.spark, self.platform.second(), self.campaign, self.platform.interrupted,
                                       pause=self.platform.pause)
        if not found["interrupted"]:
            return found, ["an interrupted statement: it finished first"]
        return found, [] if found["condition"] == "OPERATION_CANCELED" else [
            "whether the condition above is what an interrupted statement reports"]

    # ----- nights ------------------------------------------------------------------------

    def _run_evidence(self, night):
        """Batched MERGEs, parallel Gold reads and clean logs of one run. No compute needed."""
        history, missing = self.platform.statements(night["job_run"]), []
        merges = {task: sum("MERGE" in item["text"] and "quality_result_id" in item["text"]
                            for item in history if item["task"] == task) for task in ("ingest_bronze", "transform_silver")}
        sweeps = [item for item in history if item["task"] == "build_gold" and "DESCRIBE HISTORY" in item["text"]]
        if not any(item["text"] for item in history):
            missing.append("batched MERGE and Gold sweeps: the history has no statement text")
        else:
            require(merges == {"ingest_bronze": 1, "transform_silver": 1}, "Quality results were not written in one MERGE")
            require(len(sweeps) >= 2 * len(inputs.dependencies()), "A Gold sweep is incomplete")
            require(overlap(sweeps) > 1, "The Gold metadata reads did not run in parallel")
        output = self.platform.output(night["job_run"])
        require(not any(text in output for text in PRIVATE), "Private content reached the task output")
        if not output:
            missing.append("private text in the task output: the output is empty")
        return {"statements": len(history), "quality_merges": merges, "gold_history_reads": len(sweeps),
                "gold_reads_at_once": overlap(sweeps), "seconds": self.platform.seconds(night["job_run"]),
                "output_characters": len(output)}, missing

    def night_one(self):
        night = self._start("one")
        require(self._wait(night["job_run"])["result"] == "SUCCESS", "The job run failed")
        evidence, missing = self._run_evidence(night)
        return {**night, **self._complete(night), "run": evidence}, missing

    def failed_night(self):
        """A file of the coming snapshot already exists with other content. The publication
        ends FAILED, so everything before it also runs once more under real conditions."""
        first = self._before("night_one")
        before = {"snapshot": first["snapshot"], "sha256": first["live_sha256"]}
        require(self._live() == before, "S1 is not live")
        execution = self._execution({**self._plan("conflict"), "job_run": "1"})  # any run has the same ids
        sid = snapshot_id(context.stage_run_id(execution.execution_id, "gold", 0))
        storage, key = open_delta_control(self.spark).storage, f"data/v/{sid}/jobs.json"
        try:
            storage.create(key, b"{}", cache_control="no-store")
        except ObjectExists:  # this step was interrupted before
            require(storage.read(key).data == b"{}", "The object of the failed night has other content")
        night = self._start("conflict")
        run = self._wait(night["job_run"])
        row = Store(self.spark).find(execution.execution_id)
        record = open_delta_control(self.spark).registry.get(sid)
        require(run["result"] == "FAILED" and run["failed"] == ["rehearse_publication", "close_execution"],
                "The run did not fail in the publication and the closing task")
        require((row.status, row.error_code, record.status) == (st.FAILED, "publication_not_rehearsed", "FAILED"),
                "The failure was not recorded")
        require(self._live() == before, "The previous snapshot changed")
        self._guards_free()
        return {**night, "snapshot": sid, "live_sha256": before["sha256"], "failed_tasks": run["failed"]}

    IDENTITY = ("execution_id", "bronze_run_id", "silver_run_id", "gold_run_id", "generations", "plan", "job_run_id",
                "admission_sequence", "config_sha256")

    def _identity(self, execution):
        row = Store(self.spark).find(execution.execution_id)
        return row, json.loads(json.dumps({name: getattr(row, name, None) for name in self.IDENTITY}))

    def _silver_open(self, execution):
        store = Store(self.spark)
        row = store.find(execution.execution_id)
        run = row and row.silver_run_id and store.stage_run(row.silver_run_id)
        return bool(run) and run["status"] in st.UNFINISHED_RUNS

    def _cancel_in_silver(self, first, execution):
        """Cancel when the durable Silver run is open, so that something is left to take over."""
        run_id = first["job_run"]
        if self.platform.result(run_id) is None:
            self.platform.wait_for_task(run_id, "transform_silver")
            while not self._silver_open(execution) and self.platform.result(run_id) is None:
                self.platform.pause(5)
            self.platform.cancel(run_id)
        store = Store(self.spark)
        row, identity = self._identity(execution)
        require(self.platform.result(run_id) == "CANCELED" and self._silver_open(execution),
                "The night was not cancelled during Silver")
        require(row.status in (st.OPEN, st.INTERRUPTED) and store.guard().execution_id == execution.execution_id,
                "The cancelled night did not keep its ownership")
        return identity

    def cancelled_takeover(self):
        before = self._once("live_before_takeover", self._live)
        first = self._start("cancelled")
        old = self._execution(first)
        left = self._once("cancelled_identity", lambda: self._cancel_in_silver(first, old))
        # Stored before the start: a repetition may already see the snapshot of the takeover.
        require(self._once("live_after_cancellation", self._live) == before,
                "The cancelled night changed the live snapshot")
        second = self._start("takeover")
        self.waited.append(first["job_run"])
        run = self._wait(second["job_run"])
        summary = {"cancelled": first, "takeover": second, "live_sha256": before["sha256"]}
        store = Store(self.spark)
        after, identity = self._identity(old)
        require(identity == left, "The takeover changed identities")
        if run["result"] == "SUCCESS":
            require(after.status == st.RECOVERED_DATA_ONLY, "The earlier night was not closed as recovered")
            require(store.stage_run(left["silver_run_id"])["status"] == "SUCCESS", "Silver was not finished")
            return {**summary, "outcome": "TAKEN_OVER", **{"night": self._complete(second)}}
        require("is not proven to have ended" in run["error"] and store.guard().execution_id == old.execution_id
                and store.find(self._execution(second).execution_id) is None and self._live() == before,
                "Neither a takeover nor a safe refusal")
        reason = re.sub(r"[^A-Za-z ]", " ", run["error"].split("\n")[0].split("):", 1)[-1])[:120].strip()
        return {**summary, "outcome": "REFUSED_SAFELY", "reason": reason}, ["a successful automatic takeover"]

    def night_two(self):
        takeover, first = self._before("cancelled_takeover"), self._before("night_one")
        night = takeover["takeover"]
        if takeover["outcome"] != "TAKEN_OVER":
            night = takeover["cancelled"]
            known = self._once("repairs_before", lambda: {"count": self.platform.repair_count(night["job_run"])})
            if self.platform.repair_count(night["job_run"]) == known["count"]:  # one repair, never a second
                self.platform.repair(night["job_run"])
            require(self._wait(night["job_run"])["result"] == "SUCCESS", "The repair failed")
        found = self._complete(night)
        old = open_delta_control(self.spark).registry.get(first["snapshot"])
        require(old.status == "SUPERSEDED" and found["snapshot"] != first["snapshot"], "S1 was not superseded")
        return {**night, **found, "repaired": takeover["outcome"] != "TAKEN_OVER"}

    # ----- publication operations --------------------------------------------------------

    def _publisher(self):
        from data_platform.publishing.spark_adapters import SparkGoldSnapshotSource, SparkPermissionAuthority
        control = open_delta_control(self.spark)
        return SnapshotPublisher(gold=SparkGoldSnapshotSource(), authority=SparkPermissionAuthority(),
                                 storage=control.storage, registry=control.registry, guard=control.guard,
                                 source_policy=SYNTHETIC_SOURCE_POLICY, channel=Channel.TEST,
                                 ttl=context.SNAPSHOT_TTL, clock=self.platform.now)

    @staticmethod
    def _operate(action):
        """An operation of this step that was interrupted keeps the publisher guard."""
        try:
            return action()
        except PublisherBusy:
            raise StepPaused("the publisher guard is held, probably by an interrupted attempt of this step; follow "
                             "section 7 of docs/snapshot_publisher.md, then repeat the command") from None

    def rollback(self):
        first, second = self._before("night_one"), self._before("night_two")
        # Proves that the rollback is the one of this step, also when a repetition finds it done.
        start = self._once("live_before_rollback", self._live)
        require(start == {"snapshot": second["snapshot"], "sha256": second["live_sha256"]}, "S2 is not live")
        publisher, registry = self._publisher(), open_delta_control(self.spark).registry
        if self._live() != start or registry.get(first["snapshot"]).status != "SUPERSEDED":
            self._operate(publisher.reconcile)  # finishes what an interrupted attempt began
        if registry.get(first["snapshot"]).status != "PUBLISHED":
            self._operate(lambda: publisher.rollback(first["snapshot"], reason="runtime campaign"))
        states = [registry.get(item["snapshot"]).status for item in (first, second)]
        require(states == ["PUBLISHED", "SUPERSEDED"], "Wrong states after the rollback")
        require(self._live() == {"snapshot": first["snapshot"], "sha256": first["live_sha256"]},
                "S1 was not restored byte for byte")
        self._guards_free()
        return {"live": first["snapshot"], "states": states}

    def revocation(self):
        first = self._before("night_one")["snapshot"]
        result = self._operate(lambda: self._publisher().revoke(first, reason="runtime campaign"))
        control = open_delta_control(self.spark)
        left = control.storage._query(f"SELECT COUNT(*) AS n FROM {control.storage._name} WHERE object_key LIKE :files",
                                      files=f"data/v/{first}/%")[0]["n"]
        require(control.registry.get(first).status == "REVOKED" and self._live()["snapshot"] is None and left == 0,
                "The revocation is not complete")
        require(result.purge_required is True, "Test storage cannot purge, so the purge must stay pending")
        self._guards_free()
        return {"revoked": first, "files_left": left, "purge_pending": True}

    # ----- deferred scripts, monitoring, comparison -----------------------------------------

    def integration_scripts(self):
        """Each script runs in this process against the campaign commit. Imports of project code
        from anywhere else are refused before that code runs, see origins.py. A script that has
        passed is not repeated when this long step is interrupted."""
        root, results = Path(self.config.repo_root).resolve(), {}
        self._approved_checkout()
        self.spark  # the active session of the scripts
        for name in SCRIPTS:
            if not (root / name).resolve().is_relative_to(root):
                raise origins.CheckoutMismatch(f"{name} is not a file of the campaign checkout")
            results.update(self._once(f"script_{Path(name).stem}", lambda: self._script(root, name, results)))
        return {**results, "modules_from_the_checkout": self._approved_checkout()}

    def _script(self, root, name, earlier):
        output, path = io.StringIO(), list(sys.path)
        try:
            with redirect_stdout(output), origins.only(root):
                if name == COUNTS_ALL_NEW_ROWS:
                    self._settle_silver(earlier)
                runpy.run_path(str(root / name), run_name="campaign")
        finally:
            sys.path[:] = path
        found = re.findall(r"SUMMARY: (\d+)/(\d+) PASS", output.getvalue())
        require(len(found) == 1, f"{name} did not finish")
        result = {Path(name).stem: f"{found[0][0]}/{found[0][1]}"}
        if found[0][0] != found[0][1] or int(found[0][1]) < SCRIPTS[name]:
            raise StepBlocked("INTEGRATION_SCRIPT_FAILED", summary={**earlier, **result})
        return result

    @staticmethod
    def _settle_silver(earlier):
        """Process what earlier scripts and sessions left in Bronze. Silver takes every row of
        the synthetic source since its last run, and SL-22 expects only the rows of its own batch."""
        from data_platform.silver.silver_service import run_silver_processing
        from tests.silver import fixtures
        fixtures.seed_silver_infrastructure(str(int(time.time())))
        status = run_silver_processing(fixtures.silver_config())["status"]
        if status != "SUCCESS":
            raise StepBlocked("SILVER_BACKLOG_NOT_SETTLED", summary={**earlier, "silver_status": str(status)})

    def test_alert(self):
        job, night = self.platform.job(), self._before("failed_night")
        require(job["alerts"] > 0, "No failure alert is configured")
        if not self.alert_confirmed:
            raise StepPaused("check that the failure alert of the failed night arrived, then repeat the command "
                             "with --alert-confirmed")
        return {"alerts_configured": True, "confirmed_for_run": night["job_run"]}

    def status_checker(self):
        level, text = self.platform.status()
        require(level in ("OK", "WARN", "UNKNOWN", "CRITICAL") and "schedule PAUSED" in text, "The checker gave no status")
        require("health file missing" not in text, "The health file was not found")
        return {"level": level, "findings": text.count(";") + 1}

    def compare_phase_8(self):
        before, after = self._before("preflight")["production"], production_state(self.spark)
        require(len(before) == len(after) == len(PRODUCTION), "The production baseline is incomplete")
        changed = [new["target"] for old, new in zip(before, after) if old != new]
        if changed:
            raise StepBlocked("PRODUCTION_CHANGED", summary={"changed": changed})
        job = self.platform.job()
        require(job["paused"] is True, "The schedule is not paused")
        run = self._before("night_one")["run"]
        return {"production_targets_unchanged": len(PRODUCTION), "schedule_paused": True,
                "seconds": run["seconds"], "seconds_phase_8": PHASE_8_NIGHT_SECONDS,
                "statements": run["statements"], "statements_phase_8": PHASE_8_STATEMENTS}
