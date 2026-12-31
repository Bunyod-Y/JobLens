"""A SQLite stand-in for the few Spark SQL statements of the store, and scripted services.

SQLite executes the real statement texts, so conditions and column names are
exercised. It proves nothing about Delta conflict handling.
"""
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import sqlite3
import threading

from data_platform.orchestration import context, stages, termination
from data_platform.orchestration.state import Store
from data_platform.orchestration.synthetic import adapter
from data_platform.quality import bronze_checks, silver_checks
from data_platform.shared.sql_utils import split_statements

NOW = datetime(2026, 12, 30, 22, 0, 5, tzinfo=timezone.utc)  # 03:00:05 on 31 December in Tashkent
COMMIT = "a" * 40
SCOPE = "mock:GB:data_engineer"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SETUP = Path(__file__).resolve().parents[2] / "data_platform" / "setup" / "17_orchestration_test.sql"


def micros(at):
    return (at - EPOCH) // timedelta(microseconds=1)


class FakeSpark:
    """Tables of setup script 17 with their CHECK constraints, plus the service tables read."""

    def __init__(self):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        for name in ("timestamp_micros", "unix_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.db.create_function("regexp", 2, lambda pattern, value: value is not None and
                                re.search(pattern, value) is not None)
        # The VARIANT functions the manifest query uses, over JSON text.
        self.db.create_function("variant_get", 3, lambda text, path, kind: json.dumps(
            json.loads(text).get(path[2:])) if text else None)
        self.db.create_function("schema_of_variant", 1, lambda text: None if text is None else {
            int: "BIGINT", str: "STRING", bool: "BOOLEAN", float: "DOUBLE"}.get(type(json.loads(text)), "VOID"))
        self.db.create_function("try_variant_get", 3, lambda text, path, kind: json.loads(text).get(path[2:]))
        self.tables = {}
        self.statements = []
        self.before = None  # hook(statement): simulate a concurrent writer or an outage
        for statement in split_statements(SETUP.read_text(encoding="utf-8")):
            self.setup(statement)
        self.db.executescript("""
            CREATE TABLE metadata_pipeline_runs (
              run_id, pipeline_name, source_id, country_code, role_id, status, error_code,
              dictionary_version, started_at);
            CREATE TABLE metadata_query_manifests (
              run_id, source_id, scope_id, request_status, records_received, request_params);
            CREATE TABLE metadata_data_quality_results (run_id, layer, check_id, severity, result_status);
            CREATE TABLE metadata_checkpoints (scope_id, last_successful_run_id);
            CREATE TABLE metadata_gold_writer_guard (resource, generation, owner, run_id, acquired_at);
            INSERT INTO metadata_gold_writer_guard VALUES ('gold', 0, NULL, NULL, NULL);
        """)

    def setup(self, statement):
        """Run a CREATE TABLE or ADD CONSTRAINT of a setup script. SQLite needs a rebuild for the latter."""
        code = re.sub(r"--[^\n]*", "", statement).replace("joblens.test.", "").strip()
        if code.startswith("CREATE TABLE"):
            name = re.match(r"CREATE TABLE IF NOT EXISTS (\w+)", code)[1]
            if name in self.tables:
                return
            if " AS SELECT " in code.replace("\n", " "):
                query = code[re.search(r"\bAS\s+SELECT\b", code).start() + 2:]
                pairs = re.findall(r"CAST\(.*? AS (\w+)\) AS (\w+)", query)
                columns = ["resource STRING", *(f"{column} {kind}" for kind, column in pairs)]
            else:
                query = None
                body = re.sub(r"COMMENT '[^']*'", "", code[code.index("(") + 1:code.rindex(") USING")])
                columns = [part.strip() for part in body.split(",") if part.strip()]
            self.tables[name] = (columns, [])
            self._build(name)
            if query:
                self.db.execute(f"INSERT INTO {name} {query}")
        else:
            name, label, check = re.match(
                r"ALTER TABLE (\w+) ADD CONSTRAINT (\w+) CHECK \((.*)\)\Z", code, re.S).groups()
            columns, checks = self.tables[name]
            # Databricks rejects NULL. SQLite would accept it without IS TRUE.
            checks.append(f"CONSTRAINT {label} CHECK (({check.replace('RLIKE', 'REGEXP')}) IS TRUE)")
            self.db.execute(f"ALTER TABLE {name} RENAME TO old_{name}")
            self._build(name)
            self.db.execute(f"INSERT INTO {name} SELECT * FROM old_{name}")
            self.db.execute(f"DROP TABLE old_{name}")

    def _build(self, name):
        columns, checks = self.tables[name]
        types = {"STRING": "TEXT", "BIGINT": "INTEGER", "TIMESTAMP": "INTEGER"}
        body = [" ".join(types.get(word, word) for word in column.split()) for column in columns]
        self.db.execute(f"CREATE TABLE {name} ({', '.join(body + checks)})")

    def sql(self, text, args=None):
        with self.lock:
            self.statements.append(text)
            if self.before:
                self.before(text)
            assert "joblens.test." in text and not re.search(r"joblens\.(?!test\.)", text), text
            if re.sub(r"--[^\n]*", "", text).lstrip().startswith(("CREATE TABLE", "ALTER TABLE")):
                self.setup(text)
                rows = []
            else:
                rows = self.db.execute(text.replace("joblens.test.", ""), args or {}).fetchall()

        class Result:
            collect = staticmethod(lambda: rows)
        return Result()

    def run(self, text, **args):
        with self.lock:
            return self.db.execute(text, args).fetchall()

    def writes(self):
        return [text for text in self.statements if not text.lstrip().startswith("SELECT")]


class World:
    """Scripted services over the fake tables. ``script[stage]`` lists outcomes, default SUCCESS.

    An outcome is a terminal status, (status, error_code), "CRASH" (row stays RUNNING and the
    call raises), "LOST" (raises before any row exists) or "OPEN" (returns, row stays RUNNING).
    "CRASH_IN_REQUEST" is a Bronze crash that leaves a SKIPPED attempt in the request manifest,
    "UNCHECKED" a SUCCESS without quality evidence.
    """

    def __init__(self):
        self.spark = FakeSpark()
        self.now = NOW
        self.store = Store(self.spark, clock=lambda: self.now)
        self.script, self.calls = {}, []
        self.ended, self.asked, self.ready = set(), [], True  # ended: proven job runs
        self.evidence = {}  # job run id -> Evidence that overrides ``ended``
        self.publication = {"status": "PUBLISHED", "snapshot_id": "gold_x", "durable": True}
        self.holder, self.live, self.unhealthy = None, None, None  # guard holder, live Gold run, health failure
        self.checkers, self.reported = [], []  # who asked for termination; health calls
        self.services = stages.Services(
            ingest=self._ingest, silver=self._silver, gold=self._gold,
            gold_ready=lambda run_id: self.ready, publish=self._publish,
            publisher_holder=lambda: self.holder, published=lambda run_id, now: self.live == run_id,
            health=self._health,
            termination=self._termination, adapter=adapter, clock=lambda: self.now)

    def _termination(self, job_run_id, *, checker):
        self.asked.append(job_run_id)
        self.checkers.append(checker)
        if job_run_id in self.evidence:
            return self.evidence[job_run_id]
        if job_run_id in self.ended:
            return termination.Evidence(termination.TERMINATED, termination.SETTLED, "proven", micros(self.now))
        return termination.Evidence(termination.ACTIVE, termination.UNVERIFIED, "still active")

    def _manifest(self, run_id, status, received, page):
        self.spark.run("INSERT INTO metadata_query_manifests VALUES (:r, 'mock', :s, :t, :n, :p)",
                       r=run_id, s=SCOPE, t=status, n=received, p=json.dumps({"page": page}))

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
            self._manifest(run_id, "SKIPPED", None, 1)
        if outcome in ("CRASH", "CRASH_IN_REQUEST"):
            raise RuntimeError("the task died")
        if outcome == "OPEN":
            return
        checked, outcome = outcome != "UNCHECKED", "SUCCESS" if outcome == "UNCHECKED" else outcome
        status, code = outcome if type(outcome) is tuple else (outcome, None)
        if stage != "gold" and status == "SUCCESS" and checked:
            for check in {"bronze": bronze_checks, "silver": silver_checks}[stage].CRITICAL_CHECKS:
                self.spark.run("INSERT INTO metadata_data_quality_results VALUES (:r, :l, :c, 'CRITICAL', 'PASS')",
                               r=run_id, l=stage, c=check)
        self.spark.run("UPDATE metadata_pipeline_runs SET status=:s, error_code=:c WHERE run_id=:r",
                       s=status, c=code, r=run_id)
        if stage == "bronze" and status == "SUCCESS":
            for page, received in ((1, 20), (2, 1)):
                self._manifest(run_id, "SUCCESS", received, page)
            self.spark.run("DELETE FROM metadata_checkpoints")
            self.spark.run("INSERT INTO metadata_checkpoints VALUES (:s, :r)", s=SCOPE, r=run_id)

    def _ingest(self, source, config, run_id, mode):
        self._service("bronze", run_id, "data_engineer", mode, config=config,
                      name=source.scenario["name"])

    def _silver(self, config, run_id, mode):
        self._service("silver", run_id, "silver", mode, config=config)

    def _gold(self, run_id, **spec):
        self._service("gold", run_id, "gold", spec=spec)

    def _publish(self, run_id):
        self.calls.append(("publish", run_id, None, {}))
        if self.publication["status"] == "PUBLISHED":
            self.live = run_id
        return dict(self.publication)

    def row_status(self, execution):
        row = self.store.find(execution.execution_id)
        return row and row.status

    def _health(self, execution, job_run_id):
        self.reported.append((execution.execution_id, self.row_status(execution)))
        if self.unhealthy:
            raise self.unhealthy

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

    def hold_gold(self, run_id=None):
        """Set or free the Gold writer guard as gold/ownership.py does."""
        self.spark.run("UPDATE metadata_gold_writer_guard SET generation=generation+1, owner=:o, run_id=:r, "
                       "acquired_at=:a", o=run_id and "token", r=run_id, a=run_id and 1)

    def tomorrow(self):
        self.now = NOW + timedelta(days=1)
        return "2027-01-01"
