"""A complete night over one database: scripted data stages, real publisher, real health check.

The tables of setup scripts 17, 19 and 20 live in one SQLite database, so the state that the
orchestrator, the publisher and the monitoring see is the same. Only Bronze, Silver and Gold
are scripted. Nothing here proves how Delta behaves.
"""
from base64 import b64decode
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
import tempfile
from unittest import mock

from data_platform import monitoring
from data_platform.gold.context import snapshot_id
from data_platform.monitoring import health
from data_platform.orchestration import stages
from data_platform.quality import gold_checks
from data_platform.shared.sql_utils import split_statements
from tests.orchestration.support import FakeSpark, World, micros
from tests.publishing import support as publishing
from tests.publishing.delta_support import SCRIPT, DeltaError, rlike

OBJECTS, REGISTRY, PUBLISHER = (f"metadata_{name}" for name in (
    "publication_objects", "publication_registry", "publisher_guard"))
FLAGS = ("held", "coverage_complete")


class Killed(BaseException):
    """The process is gone: this statement and every later one never return."""


class NightSpark(FakeSpark):
    """``fault`` maps the number of a write to the publication or health tables to "conflict",
    "before" (lost), "after" (landed, answer lost), "kill", "kill after" or "interrupt" (the
    process survives a cancellation). ``lost`` keeps the statements that never arrived."""

    def __init__(self, publication=True):
        super().__init__()
        self.db.create_function("unbase64", 1, b64decode)
        self.db.create_function("sha2", 2, lambda data, bits: sha256(data).hexdigest())
        self.db.create_function("regexp", 2, rlike)
        if publication:
            for statement in split_statements(SCRIPT.read_text(encoding="utf-8")):
                self.setup(statement)
        self.db.executescript("""
            CREATE TABLE metadata_operational_health (schema_version, scope_id, execution_id, job_run_id,
              evaluated_at, status, report_json);
            CREATE TABLE gold_source_coverage (snapshot_id, scope_id, bronze_run_id, silver_run_id,
              coverage_status, coverage_complete);
            DROP TABLE metadata_checkpoints;
            CREATE TABLE window (end_us);
            CREATE TABLE metadata_checkpoints (scope_id, last_successful_run_id);
        """)
        self.fault, self.count, self.dead, self.lost = {}, 0, False, []

    def sql(self, text, args=None):
        if self.dead:
            raise Killed()
        if text.startswith("DESCRIBE DETAIL "):
            if text.split("joblens.test.")[1] not in self.tables:
                raise DeltaError("TABLE_OR_VIEW_NOT_FOUND")
            row = {"format": "delta", "properties": {"delta.isolationLevel": "Serializable"}}
            return type("Result", (), {"collect": staticmethod(lambda: [row])})
        # Two columns of the service tables that the shared stand-in does not have.
        text = text.replace("coalesce(started_at, created_at)", "started_at").replace(
            "unix_micros(last_complete_window_end)", "(SELECT end_us FROM window)")
        text = text.replace("CAST(:evaluated_at AS TIMESTAMP)", ":evaluated_at").replace("CAST(:at AS TIMESTAMP)", ":at")
        tracked = not text.lstrip().startswith("SELECT") and any(
            name in text for name in (OBJECTS, REGISTRY, PUBLISHER, "metadata_operational_health"))
        self.count += tracked
        fault = self.fault.get(self.count) if tracked else None
        if fault == "conflict":
            raise DeltaError("DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES")
        if fault in ("before", "interrupt"):
            self.lost.append((text, args))
            raise DeltaError() if fault == "before" else KeyboardInterrupt()
        if fault == "kill":
            self.dead = True
            raise Killed()
        rows = super().sql(text, args).collect()
        if fault == "after":
            raise DeltaError()
        if fault == "kill after":
            self.dead = True
            raise Killed()
        if any(flag in text for flag in FLAGS):  # SQLite has no booleans
            rows = [{name: bool(row[name]) if name in FLAGS else row[name] for name in row.keys()} for row in rows]
        return type("Result", (), {"collect": staticmethod(lambda: rows)})


class Gold(publishing.FakeGold):
    """A ready snapshot of the synthetic source for every Gold run that succeeded."""

    def __init__(self, spark):
        super().__init__()
        self.spark = spark

    def load(self, run_id):
        found = self.spark.run("SELECT status FROM metadata_pipeline_runs WHERE run_id = :r", r=run_id)
        if run_id not in self.snapshots and found and found[0]["status"] == "SUCCESS":
            self.add(publishing.make_gold(run_id, source="mock"))
        return super().load(run_id)


class DurableWorld(World):
    def __init__(self, test, publication=True):
        super().__init__()
        self.spark = NightSpark(publication)
        self.store = type(self.store)(self.spark, clock=lambda: self.now)
        self.gold, self.authority = Gold(self.spark), publishing.FakeAuthority(("mock",))
        folder = tempfile.TemporaryDirectory()
        test.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.latest, self.pauses = self.folder / "latest.json", []
        patches = ExitStack()
        test.addCleanup(patches.close)
        adapters = "data_platform.publishing.spark_adapters."
        for patch in (mock.patch.object(stages, "_spark", lambda: self.spark),
                      mock.patch(adapters + "SparkGoldSnapshotSource", lambda: self.gold),
                      mock.patch(adapters + "SparkPermissionAuthority", lambda: self.authority),
                      mock.patch.object(monitoring, "LATEST", str(self.latest)),
                      mock.patch.object(health, "LATEST", str(self.latest)),
                      mock.patch.object(health, "VOLUME", str(self.folder))):
            patches.enter_context(patch)
        real = stages.Services()
        self.services = stages.Services(**{
            **vars(self.services), "publish": self._publish_durably, "publisher_holder": real.publisher_holder,
            "published": real.published,
            "health": lambda execution, job_run_id: stages._record_health(execution, job_run_id, lambda: self.now)})

    def _publish_durably(self, run_id):
        self.calls.append(("publish", run_id, None, {}))
        return stages._publish(run_id, lambda: self.now, self.pauses.append)

    def _service(self, stage, run_id, role, mode=None, **detail):
        super()._service(stage, run_id, role, mode, **detail)
        run = self.store.stage_run(run_id)
        if stage == "bronze" and run["status"] == "SUCCESS":
            self.spark.run("DELETE FROM window")
            self.spark.run("INSERT INTO window VALUES (:now)", now=micros(self.now))
        if stage == "gold" and run["status"] == "SUCCESS":
            for name, check in gold_checks.CRITICAL.items():
                self.spark.run("INSERT INTO metadata_data_quality_results VALUES (:r, 'gold', :c, 'CRITICAL', 'PASS')",
                               r=run_id, c=check)
            row = self.store.find_by_run(run_id)
            self.spark.run("INSERT INTO gold_source_coverage VALUES (:s, :o, :b, :v, 'COMPLETE', 1)",
                           s=snapshot_id(run_id), o=row.scope_id, b=row.bronze_run_id, v=row.silver_run_id)

    def land(self):
        """The lost statements arrive now, without anybody waiting for them."""
        self.spark.fault = {}
        while self.spark.lost:
            self.spark.sql(*self.spark.lost.pop(0)).collect()

    # ----- what a reader of the private tables sees ------------------------------------

    def pointer(self):
        rows = self.spark.run(f"SELECT content FROM {OBJECTS} WHERE object_key = 'data/current.json'")
        return bytes(rows[0]["content"]) if rows else None

    def live_id(self):
        return self.pointer() and json.loads(self.pointer())["snapshot_id"]

    def live_files(self):
        """Everything a reader of the live snapshot needs, byte for byte."""
        return {row["object_key"]: bytes(row["content"]) for row in self.spark.run(
            f"SELECT object_key, content FROM {OBJECTS}")
            if row["object_key"] == "data/current.json" or f"/{self.live_id()}/" in row["object_key"]}

    def statuses(self):
        return {row["snapshot_id"]: row["status"] for row in self.spark.run(
            f"SELECT snapshot_id, status FROM {REGISTRY}")}

    def publisher(self):
        return self.spark.run(f"SELECT generation, owner, holder FROM {PUBLISHER}")[0]

    def health(self):
        return json.loads(self.latest.read_text(encoding="utf-8"))

    def health_rows(self):
        return [json.loads(row["report_json"]) for row in self.spark.run(
            "SELECT report_json FROM metadata_operational_health ORDER BY rowid")]

    def sid(self, **parameters):
        return snapshot_id(self.row(**parameters).gold_run_id)
