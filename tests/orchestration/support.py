"""A SQLite stand-in for the few Spark SQL statements of the store, and scripted services.

SQLite executes the real statement texts, so conditions and column names are
exercised. It proves nothing about Delta conflict handling.
"""
from datetime import datetime, timedelta, timezone
import re
import sqlite3

from data_platform.orchestration import context, stages
from data_platform.orchestration.state import Store
from data_platform.orchestration.synthetic import adapter

NOW = datetime(2026, 12, 30, 22, 0, 5, tzinfo=timezone.utc)  # 03:00:05 on 31 December in Tashkent
COMMIT = "a" * 40
SCOPE = "mock:GB:data_engineer"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def micros(at):
    return (at - EPOCH) // timedelta(microseconds=1)


class FakeSpark:
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        for name in ("timestamp_micros", "unix_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.db.executescript("""
            CREATE TABLE metadata_pipeline_executions (
              execution_id, pipeline_name, scope_id, logical_date, label, status, job_run_id,
              code_commit, config_sha256, bronze_run_id, silver_run_id, gold_run_id,
              generations_json, plan_json, publication_json, error_code, write_token, revision,
              created_at, updated_at);
            CREATE TABLE metadata_orchestration_guard (
              resource, generation, execution_id, job_run_id, acquired_at, reviews_json);
            INSERT INTO metadata_orchestration_guard VALUES ('orchestration', 0, NULL, NULL, NULL, NULL);
            CREATE TABLE metadata_pipeline_runs (
              run_id, pipeline_name, source_id, country_code, role_id, status, error_code,
              dictionary_version, started_at);
            CREATE TABLE metadata_query_manifests (run_id, request_status, records_received);
            CREATE TABLE metadata_checkpoints (scope_id, last_successful_run_id);
            CREATE TABLE metadata_gold_writer_guard (owner, run_id);
            INSERT INTO metadata_gold_writer_guard VALUES (NULL, NULL);
        """)
        self.statements = []
        self.before = None  # hook(statement): simulate a concurrent writer or an outage

    def sql(self, text, args=None):
        self.statements.append(text)
        if self.before:
            self.before(text)
        assert "joblens.test." in text and not re.search(r"joblens\.(?!test\.)", text), text
        rows = self.db.execute(text.replace("joblens.test.", ""), args or {}).fetchall()

        class Result:
            collect = staticmethod(lambda: rows)
        return Result()

    def run(self, text, **args):
        return self.db.execute(text, args).fetchall()

    def writes(self):
        return [text for text in self.statements if not text.lstrip().startswith("SELECT")]


class World:
    """Scripted services over the fake tables. ``script[stage]`` lists outcomes, default SUCCESS.

    An outcome is a terminal status, (status, error_code), "CRASH" (row stays RUNNING and the
    call raises), "LOST" (raises before any row exists) or "OPEN" (returns, row stays RUNNING).
    "CRASH_IN_REQUEST" is a Bronze crash that leaves a SKIPPED attempt in the request manifest.
    """

    def __init__(self):
        self.spark = FakeSpark()
        self.now = NOW
        self.store = Store(self.spark, clock=lambda: self.now)
        self.script, self.calls = {}, []
        self.ended, self.asked, self.ready = set(), [], True
        self.publication = {"status": "PUBLISHED", "snapshot_id": "gold_x", "durable": False}
        self.services = stages.Services(
            ingest=self._ingest, silver=self._silver, gold=self._gold,
            gold_ready=lambda run_id: self.ready, rehearse=self._rehearse,
            job_run_ended=self._job_run_ended, adapter=adapter, clock=lambda: self.now)

    def _job_run_ended(self, job_run_id):
        self.asked.append(job_run_id)
        if self.ended is None:
            raise RuntimeError("Jobs API unavailable")
        return job_run_id in self.ended

    def _service(self, stage, run_id, role, mode=None, **detail):
        self.calls.append((stage, run_id, mode, detail))
        outcomes = self.script.get(stage) or ["SUCCESS"]
        outcome = outcomes.pop(0) if self.script.get(stage) else outcomes[0]
        if outcome == "LOST":
            raise RuntimeError("lost before the run row")
        known = self.spark.run("SELECT status FROM metadata_pipeline_runs WHERE run_id=:r", r=run_id)
        if not known:
            self.spark.run("INSERT INTO metadata_pipeline_runs VALUES (:r, :p, 'mock', 'GB', :role, "
                           "'RUNNING', NULL, 1, :at)", r=run_id, p=stage, role=role, at=micros(self.now))
        elif known[0]["status"] not in ("CREATED", "RUNNING"):
            return  # terminal runs are immutable: the services replay them
        self.now += timedelta(minutes=2)
        if outcome == "CRASH_IN_REQUEST":
            self.spark.run("INSERT INTO metadata_query_manifests VALUES (:r, 'SKIPPED', NULL)", r=run_id)
        if outcome in ("CRASH", "CRASH_IN_REQUEST"):
            raise RuntimeError("the task died")
        if outcome == "OPEN":
            return
        status, code = outcome if type(outcome) is tuple else (outcome, None)
        self.spark.run("UPDATE metadata_pipeline_runs SET status=:s, error_code=:c WHERE run_id=:r",
                       s=status, c=code, r=run_id)
        if stage == "bronze" and status == "SUCCESS":
            for received in (20, 1):
                self.spark.run("INSERT INTO metadata_query_manifests VALUES (:r, 'SUCCESS', :n)",
                               r=run_id, n=received)
            self.spark.run("DELETE FROM metadata_checkpoints")
            self.spark.run("INSERT INTO metadata_checkpoints VALUES (:s, :r)", s=SCOPE, r=run_id)

    def _ingest(self, source, config, run_id, mode):
        self._service("bronze", run_id, "data_engineer", mode, config=config,
                      name=source.scenario["name"])

    def _silver(self, config, run_id, mode):
        self._service("silver", run_id, "silver", mode, config=config)

    def _gold(self, run_id, **spec):
        self._service("gold", run_id, "gold", spec=spec)

    def _rehearse(self, run_id):
        self.calls.append(("publish", run_id, None, {}))
        return dict(self.publication)

    # ----- driving the job ------------------------------------------------------------

    def execution(self, day="2026-12-31", job="1", label="scheduled", generation="0"):
        return context.parse_execution(scope=SCOPE, logical_date=day, label=label,
                                       generation=generation, job_run_id=job, code_commit=COMMIT)

    def task(self, name, **parameters):
        return stages.TASKS[name](self.store, self.services, self.execution(**parameters))

    def night(self, tasks=None, **parameters):
        """Run the DAG like Lakeflow without retries: stop at a failure, always close."""
        errors = {}
        names = list(stages.TASKS)[:-1] if tasks is None else list(tasks)
        for name in names:
            try:
                self.task(name, **parameters)
            except Exception as exc:
                errors[name] = exc
                break
        try:
            self.task("close_execution", **parameters)
        except Exception as exc:
            errors["close_execution"] = exc
        return errors

    def row(self, **parameters):
        return self.store.find(self.execution(**parameters).execution_id)

    def called(self, stage):
        return [call for call in self.calls if call[0] == stage]

    def tomorrow(self):
        self.now = NOW + timedelta(days=1)
        return "2027-01-01"
