"""Reproduce Phase 4 input defects at d86e80d. Run from the JobLens root:
    python -B tests/review/reproduce_phase5_inputs.py

Requires standalone PySpark 4.1.1 and Java 21. Uses synthetic rows on local[1].
These are characterization tests: passing means the observed behavior matched
the baseline, including the defects. No Delta writes or remote sessions.
"""
import os
import re
import sys
import tempfile
import unittest
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable
if any(os.getenv(key) for key in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED",
                                  "PYSPARK_GATEWAY_PORT", "DATABRICKS_RUNTIME_VERSION")):
    raise RuntimeError("Run in a fresh standalone Python process.")

from pyspark.sql import SparkSession
from data_platform.bronze import bronze_writer as writer, hash_reconciliation as recovery
from data_platform.bronze.change_detection import classify, extract_batch, resolve_conflicts
from data_platform.bronze.payload_hash import payload_hash
from data_platform.ingestion import ingestion_service as service
from data_platform.ingestion.mock_adapter import MockAdapter
from data_platform.quality import bronze_checks as checks
from data_platform.shared import metadata_reader as metadata


class LocalSparkCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        cls.addClassCleanup(os.chdir, os.getcwd())
        os.chdir(scratch.name)
        cls.spark = (SparkSession.builder.master("local[1]")
                     .appName("JobLens local input review")
                     .config("spark.driver.bindAddress", "127.0.0.1")
                     .config("spark.ui.enabled", "false")
                     .config("spark.ui.showConsoleProgress", "false")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.catalogImplementation", "in-memory")
                     .config("spark.sql.shuffle.partitions", "1")
                     .getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        if cls.spark.sparkContext.master != "local[1]":
            raise RuntimeError("Local Spark required.")
        cls.spark.sparkContext.setLogLevel("ERROR")

    def setUp(self):
        self.merges = []
        self.clock = "2026-01-15"
        self.local = Mock()
        self.local.sql.side_effect = self.query
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.object(metadata, "table", side_effect=lambda layer, name: name))
        for module in (checks, metadata, writer, recovery, service):
            stack.enter_context(patch.object(module, "_spark", return_value=self.local))
        stack.enter_context(patch.object(writer, "_count", return_value=0))

    def query(self, statement):
        # Evaluate generated reads with a fixed UTC clock. Capture all MERGEs.
        if statement.strip().startswith("MERGE INTO"):
            self.merges.append(statement)
            return
        if not statement.strip().startswith("SELECT"):
            raise AssertionError(statement)
        return self.spark.sql(statement.replace("current_timestamp()", f"timestamp('{self.clock}')"))

    def view(self, name, select):
        self.spark.sql(select).createOrReplaceTempView(name)

    def versions(self, second_time="2026-01-02", second_order=0, second_hash="B"):
        self.view("adzuna_jobs", f"""
            SELECT run_id, 'mock' AS source, timestamp(ts) AS ingested_at,
                   parse_json(to_json(named_struct('country_code','GB','observation_order',pos))) AS request_context,
                   parse_json('{{"id":"007"}}') AS payload, payload_hash
            FROM VALUES ('a','2026-01-01',0,'A'), ('b','{second_time}',{second_order},'{second_hash}')
            AS v(run_id,ts,pos,payload_hash)
        """)

    def matched_guard(self, sql, source_view):
        # Run the actual generated conditional expression as a read-only Spark query.
        guard = re.search(r"WHEN MATCHED AND (.*?)THEN UPDATE", sql, re.S)[1]
        return self.spark.sql(f"""
            SELECT ({guard}) AS allowed
            FROM {source_view} src CROSS JOIN latest_payload_hash tgt
        """).first().allowed


class LocalReview(LocalSparkCase):
    def test_r01_quarantine_handoff(self):
        """Two identical rejects are counted but no per-occurrence evidence reaches a writer."""
        self.view("adzuna_jobs", "SELECT 'run1' run_id, parse_json('{}') payload WHERE false")
        self.view("posting_observations", "SELECT 'run1' run_id, 'NEW' observation_status WHERE false")
        item = {"title": "missing identifier"}
        _, rejects = extract_batch([item, item], "mock", "GB", "req", 0)
        self.assertEqual([r["observation_order"] for r in rejects], [0, 1])
        self.assertEqual([r["payload_hash"] for r in rejects], [payload_hash(item)] * 2)

        # Run orchestration through the real mock adapter and checkpoint predicates.
        # Replace control-plane I/O. Execute only BR-DQ-02 among the DQ checks.
        audit, budget, runs = Mock(), Mock(), Mock()
        audit.sanitize_params.side_effect = service.audit.sanitize_params
        audit.latest_attempt_status.return_value = None
        runs.initialize_run.return_value = {"run_id": "run1", "status": "CREATED"}
        config = dict(pipeline_name="review", country_code="GB", role_id="test",
                      budget_identity="review", page_size=50, lookback_days=7, role_alias="test")

        def identity_only(run, source, **kwargs):
            result = checks.br_dq_02_identity_usable(run, kwargs["rejected_count"])
            self.assertEqual(result["status"], "PASS")
            self.assertIn("evidence hashes recorded", result["actual"])
            return {"critical_failures": [], "results": [result]}

        with (patch.multiple(service, rm=runs, audit=audit, request_budget=budget,
                             check_mock_eligibility=lambda _: {"allowed": True},
                             _next_attempt_number=lambda *_: 1),
              patch.object(metadata, "get_pipeline_run", return_value={"started_at": datetime(2026, 1, 1)}),
              patch.object(checks, "run_bronze_checks", side_effect=identity_only) as dq,
              patch.object(service.cm, "advance_checkpoint") as advance):
            result = service.run_ingestion(MockAdapter("mock", {"postings": [item, item]}), config)
        self.assertEqual(result["metrics"]["records_quarantined"], 2)
        self.assertEqual(dq.call_args.kwargs["rejected_count"], 2)
        advance.assert_called_once()
        self.assertEqual([sql.split()[2] for sql in self.merges], ["data_quality_results"])
        evidence = repr((runs.mock_calls, audit.mock_calls, budget.mock_calls, dq.call_args,
                         self.local.sql.call_args_list, advance.call_args))
        self.assertNotIn(payload_hash(item), evidence)
        print("R01: two rejects, count=2, no hash forwarded, checkpoint requested")

    def test_r02_identity_and_dedup(self):
        """Two unrelated postings sharing a whitespace ID collapse to one winner."""
        records = [{"id": value} for value in (None, "", "001", "1", "\t", "\u00a0", True, "True")]
        records += [{"id": "   ", "title": title} for title in ("first", "second")]
        eligible, rejected = extract_batch(records, "mock", "GB", "req", 0)
        self.assertEqual(len(rejected), 2)
        keys = [row["posting_key"] for row in eligible]
        self.assertEqual(keys[:4], ["mock:GB:001", "mock:GB:1", "mock:GB:\t", "mock:GB:\u00a0"])
        self.assertEqual(keys.count("mock:GB:True"), 2)
        self.assertEqual(keys.count("mock:GB:   "), 2)
        rows = self.spark.sql(" UNION ALL ".join(
            f"SELECT '{row['posting_key']}' posting_key, {row['observation_order']} observation_order, "
            f"'{row['payload_hash']}' payload_hash" for row in eligible[-2:]
        ))
        winners, conflicts = resolve_conflicts(rows)
        self.assertEqual([row.payload_hash for row in winners.collect()], [eligible[-1]["payload_hash"]])
        self.assertEqual(conflicts.first().distinct_versions, 2)
        print("R02: whitespace IDs admitted and deduplicated, True collides with 'True', 001 preserved")

    def test_r05_dictionary_selection_and_replay(self):
        """Future v2 shadows v1. Even a pinned version loses aliases after expiry."""
        for name, read in (("role_aliases", metadata.get_active_role_aliases),
                           ("skill_dictionary", metadata.get_active_skill_dictionary)):
            self.clock = "2026-01-15"
            self.view(name, """
                SELECT dictionary_version, true is_enabled, timestamp(start_at) effective_from,
                       timestamp(end_at) effective_to
                FROM VALUES (1,'2026-01-01','2026-02-01'), (2,'2026-02-01',NULL)
                AS d(dictionary_version,start_at,end_at)
            """)
            self.assertEqual(len(read(1)), 1)
            self.assertEqual(read(), [])
            self.clock = "2026-02-01"
            self.assertEqual(read(1), [])
            self.assertEqual(read()[0].dictionary_version, 2)
            print(f"R05 {name}: default returned 0 before v2, pinned v1 went from 1 to 0 at expiry")

    def test_r06_recover_first_after_second(self):
        """The writer's actual pre-MERGE view misclassifies the first run after F05."""
        self.versions()
        for day, (run_id, digest) in enumerate((("a", "A"), ("b", "B"), ("c", "B")), 1):
            incoming = self.spark.sql(f"""
                SELECT 'mock:GB:007' posting_key, '{digest}' payload_hash, 'req' request_id
            """)
            writer.record_observations(incoming, run_id, "mock", datetime(2026, 1, day))
            status = self.spark.table("jl_obs_src").first().observation_status
            self.assertEqual(status, "UNCHANGED" if run_id == "c" else "CHANGED")
            print(f"R06: run {run_id} classified {status}")
        self.view("first_version", "SELECT * FROM adzuna_jobs WHERE run_id = 'a'")
        self.spark.table("first_version").createOrReplaceTempView("adzuna_jobs")
        writer.record_observations(self.spark.sql(
            "SELECT 'mock:GB:007' posting_key, 'A' payload_hash, 'req' request_id"),
            "a", "mock", datetime(2026, 1, 1))
        self.assertEqual(self.spark.table("jl_obs_src").first().observation_status, "NEW")
        print("R06 control: run a alone classified NEW")

    def test_r06_reclassification_after_newer_change(self):
        """An unchanged batch replayed after a later change can feed a spurious Bronze version."""
        incoming = self.spark.sql("SELECT 'mock:GB:007' posting_key, 'A' payload_hash")
        for latest, expected in (("A", "UNCHANGED"), ("B", "CHANGED")):
            self.view("latest_payload_hash", f"""
                SELECT 'mock:GB:007' posting_key, '{latest}' latest_payload_hash
            """)
            status = classify(incoming, "latest_payload_hash").first().classification
            self.assertEqual(status, expected)
            print(f"R06 classifier: replay A, helper {latest}, {status}")

    def test_r06_unchanged_observation_after_newer_change(self):
        """Rechecking a valid unchanged observation uses the newest helper hash."""
        self.versions()
        self.view("posting_observations", """
            SELECT 'middle' run_id, 'mock:GB:007' posting_key,
                   'UNCHANGED' observation_status, 'A' observed_payload_hash
        """)
        for latest, expected in (("A", "PASS"), ("B", "FAIL")):
            self.view("latest_payload_hash", f"""
                SELECT 'mock:GB:007' posting_key, '{latest}' latest_payload_hash
            """)
            result = checks.br_dq_06_observations_reference_durable("middle")
            self.assertEqual(result["status"], expected)
            print(f"R06 DQ: unchanged A, helper {latest}, {expected}")

    def test_r07_rebuild_and_update_disagree(self):
        """Normal and targeted update guards skip the deterministic rebuild winner."""
        self.view("latest_payload_hash", """
            SELECT 'mock:GB:007' posting_key, 'A' latest_payload_hash, 'a' latest_bronze_run_id,
                   timestamp('2026-01-01') latest_ingested_at, 0 latest_observation_order
        """)
        for day, pos, digest, expected in [(2, 0, "B", True), (1, 1, "B", True),
                                            (1, 0, "B", False), (2, 0, "A", False)]:
            stamp = datetime(2026, 1, day)
            self.versions(stamp.date(), pos, digest)
            # Force a candidate into the guard to isolate its behavior. An
            # ordinary unchanged row is filtered before the normal MERGE.
            incoming = self.spark.sql(f"""
                SELECT 'mock:GB:007' posting_key, '{digest}' payload_hash, {pos} observation_order,
                       'CHANGED' classification
            """)
            writer.update_latest_hash(incoming, "b", "mock", stamp)
            normal = self.matched_guard(self.merges[-1], "jl_helper_src")
            recovery.reconcile_run("b")
            selected = self.spark.table("jl_helper_reconcile_src").first()
            self.assertEqual(selected.latest_bronze_run_id, "b")
            targeted = self.matched_guard(self.merges[-1], "jl_helper_reconcile_src")
            self.assertEqual((normal, targeted), (expected, expected))
            print(f"R07: day={day}, position={pos}, hash={digest}, rebuild=b, "
                  f"normal_update={normal}, targeted_update={targeted}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
