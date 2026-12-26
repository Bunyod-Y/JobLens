"""Standalone regression suite. Run python -B -m unittest discover -s tests/review -v."""
import unittest
from contextlib import ExitStack
from datetime import datetime
from unittest.mock import Mock, patch

if __package__:
    from .reproduce_phase5_inputs import LocalSparkCase
else:
    from reproduce_phase5_inputs import LocalSparkCase

from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from data_platform.bronze import bronze_writer as writer, hash_reconciliation as recovery
from data_platform.bronze.change_detection import build_incoming_df, classify, extract_batch, resolve_conflicts
from data_platform.bronze.payload_hash import payload_hash
from data_platform.ingestion import ingestion_service as service
from data_platform.ingestion.mock_adapter import MockAdapter
from data_platform.quality import bronze_checks as checks
from data_platform.shared import metadata_reader as metadata


class BronzeReliability(LocalSparkCase):
    def query(self, statement):
        # Local classic Spark only. Parse the exact MERGE, never execute a write.
        if statement.strip().startswith("MERGE INTO"):
            self.spark._jsparkSession.sessionState().sqlParser().parsePlan(statement)
        return super().query(statement)

    def local_frame(self, rows, schema):
        # Construct tiny fixtures as Spark literals. Local Windows Python workers
        # are unnecessary for testing SQL plans and the exact writer input rows.
        if isinstance(schema, str):
            schema = StructType.fromDDL(schema)
        frames = [self.spark.range(1).select(*[
            F.lit(value).cast(field.dataType).alias(field.name)
            for field, value in zip(schema, row, strict=True)]) for row in rows]
        result = frames[0]
        for frame in frames[1:]:
            result = result.unionByName(frame)
        return result

    def incoming(self, digest, pos=0):
        return self.spark.sql(f"""
            SELECT 'mock:GB:007' posting_key, '{digest}' payload_hash, 'req' request_id,
                   {pos} observation_order, 'GB' country_code, '007' source_job_id,
                   '{{}}' context_json, '{{}}' payload_json
        """)

    def test_r07_write_reconcile_and_rebuild_agree(self):
        self.view("latest_payload_hash", """
            SELECT 'mock:GB:007' posting_key, 'A' latest_payload_hash, 'a' latest_bronze_run_id,
                   timestamp('2026-01-01') latest_ingested_at, 0 latest_observation_order
        """)
        for day, pos, digest in [(2, 0, "B"), (1, 1, "B"), (1, 0, "B"), (2, 0, "A")]:
            with self.subTest(day=day, pos=pos, digest=digest):
                stamp = datetime(2026, 1, day)
                self.versions(stamp.date(), pos, digest)
                incoming = self.incoming(digest, pos).selectExpr("*", "'CHANGED' classification")
                writer.update_latest_hash(incoming, "b", "mock", stamp)
                self.assertTrue(self.matched_guard(self.merges[-1], "jl_helper_src"))
                # Target the *older* run. An absent helper must still get the global winner.
                recovery.reconcile_run("a")
                self.assertTrue(self.matched_guard(self.merges[-1], "jl_helper_reconcile_src"))
                targeted = self.spark.table("jl_helper_reconcile_src").first()
                self.assertEqual(targeted.latest_bronze_run_id, "b")
                recovery.rebuild_latest_hash()
                self.assertIn("WHEN NOT MATCHED BY SOURCE THEN DELETE", self.merges[-1])
                rebuilt = self.spark.table("jl_helper_rebuild_src").first()
                self.assertEqual(targeted.asDict(), rebuilt.asDict())
        self.view("latest_payload_hash", """
            SELECT 'mock:GB:007' posting_key, 'A' latest_payload_hash, 'z' latest_bronze_run_id,
                   timestamp('2026-01-02') latest_ingested_at, 0 latest_observation_order
        """)
        self.assertFalse(self.matched_guard(self.merges[-2], "jl_helper_reconcile_src"))
        self.assertFalse(self.matched_guard(self.merges[-3], "jl_helper_src"))

    def test_r10_existing_key_update_and_replay(self):
        self.view("latest_payload_hash", """
            SELECT 'mock:GB:007' posting_key, 'A' latest_payload_hash, 'a' latest_bronze_run_id,
                   timestamp('2026-01-01') latest_ingested_at, 0 latest_observation_order
        """)
        incoming = self.incoming("B", 2)
        stamp = datetime(2026, 1, 2)
        classified = classify(incoming, "latest_payload_hash")
        self.assertEqual(classified.first().classification, "CHANGED")
        self.assertEqual(writer.update_latest_hash(classified, "b", "mock", stamp)["fed"], 1)
        merge = self.merges[-1]
        self.assertTrue(self.matched_guard(merge, "jl_helper_src"))

        # Simulate the selected update, then evaluate the original MERGE guard again.
        updated = self.spark.table("jl_helper_src")
        row = updated.first()
        self.assertEqual((row.latest_payload_hash, row.latest_bronze_run_id,
                          row.latest_observation_order), ("B", "b", 2))
        updated.createOrReplaceTempView("latest_payload_hash")
        self.assertFalse(self.matched_guard(merge, "jl_helper_src"))
        replay = classify(incoming, "latest_payload_hash")
        self.assertEqual(replay.first().classification, "UNCHANGED")
        self.assertEqual(writer.update_latest_hash(replay, "b", "mock", stamp)["fed"], 0)

    def test_r10_scalar_guard_orders_ties_and_nulls(self):
        self.view("r10_cases", """
            SELECT name, cast(s_at AS TIMESTAMP) s_at, s_pos, s_id, s_hash,
                   cast(t_at AS TIMESTAMP) t_at, t_pos, t_id, t_hash, expected
            FROM VALUES
                ('newer same hash', '2026-01-02', 0, 'a', 'A', '2026-01-01', 9, 'z', 'A', true),
                ('older different hash', '2026-01-01', 9, 'z', 'B', '2026-01-02', 0, 'a', 'A', false),
                ('higher position', '2026-01-01', 2, 'a', 'A', '2026-01-01', 1, 'z', 'A', true),
                ('higher run id', '2026-01-01', 1, 'b', 'A', '2026-01-01', 1, 'a', 'A', true),
                ('lower run id', '2026-01-01', 1, 'a', 'B', '2026-01-01', 1, 'b', 'A', false),
                ('exact replay', '2026-01-01', 1, 'a', 'A', '2026-01-01', 1, 'a', 'A', false),
                ('equal position drift', '2026-01-01', 1, 'a', 'B', '2026-01-01', 1, 'a', 'A', true),
                ('missing target time', '2026-01-01', 0, 'a', 'A', NULL, 9, 'z', 'A', true),
                ('missing target position', '2026-01-01', 0, 'a', 'A', '2026-01-01', NULL, 'z', 'A', true),
                ('missing target run id', '2026-01-01', 0, 'a', 'A', '2026-01-01', 0, NULL, 'A', true),
                ('missing target hash', '2026-01-01', 0, 'a', 'A', '2026-01-01', 0, 'a', NULL, true),
                ('tied null positions', '2026-01-01', NULL, 'b', 'A', '2026-01-01', NULL, 'a', 'A', true),
                ('missing source position', '2026-01-01', NULL, 'z', 'B', '2026-01-01', 0, 'a', 'A', false),
                ('missing source time', NULL, 9, 'z', 'B', '2026-01-01', 0, 'a', 'A', false),
                ('nullable exact replay', NULL, NULL, NULL, 'A', NULL, NULL, NULL, 'A', false)
            AS c(name, s_at, s_pos, s_id, s_hash, t_at, t_pos, t_id, t_hash, expected)
        """)
        for side, name in (("s", "r10_src"), ("t", "latest_payload_hash")):
            self.view(name, f"""
                SELECT name AS posting_key, {side}_at latest_ingested_at,
                       {side}_pos latest_observation_order, {side}_id latest_bronze_run_id,
                       {side}_hash latest_payload_hash, expected
                FROM r10_cases
            """)
        writer.merge_helper("r10_src")
        guard = self.merges[-1].split("WHEN MATCHED AND ", 1)[1].split(" THEN UPDATE", 1)[0]
        self.assertNotIn("struct(", guard.lower())
        # This is the actual generated predicate, including each NULL outcome.
        actual = self.spark.sql(f"""
            SELECT src.posting_key, src.expected, ({guard}) AS allowed
            FROM r10_src src JOIN latest_payload_hash tgt ON tgt.posting_key = src.posting_key
        """).collect()
        self.assertEqual(len(actual), 15)
        for row in actual:
            with self.subTest(case=row.posting_key):
                self.assertIs(row.allowed, row.expected)

    def test_r06_recover_first_after_second(self):
        self.versions()
        for day, run, digest, expected in [(1, "a", "A", "NEW"), (2, "b", "B", "CHANGED"),
                                           (3, "c", "B", "UNCHANGED")]:
            writer.record_observations(self.incoming(digest), run, "mock", datetime(2026, 1, day))
            self.assertEqual(self.spark.table("jl_obs_src").first().observation_status, expected)
        with self.assertRaisesRegex(ValueError, "applicable"):
            writer.record_observations(self.incoming("B"), "middle", "mock", datetime(2026, 1, 1, 12))

    def test_r06_reclassification_after_newer_change(self):
        self.versions()
        self.view("latest_payload_hash", "SELECT 'mock:GB:007' posting_key, 'B' latest_payload_hash")
        stamp = datetime(2026, 1, 1, 12, 0, 0, 123456)
        incoming = self.incoming("A")
        self.assertEqual(classify(incoming, "latest_payload_hash").first().classification, "CHANGED")
        replay = classify(incoming, "latest_payload_hash", run_id="middle", ingested_at=stamp)
        self.assertEqual(replay.first().classification, "UNCHANGED")
        written = writer.persist_bronze_versions(replay, "middle", "mock", stamp)
        self.assertEqual(written["attempted"], 0)
        self.assertTrue(self.spark.table("jl_bronze_src").isEmpty())
        writer.record_observations(replay, "middle", "mock", stamp)
        self.assertEqual(self.spark.table("jl_obs_src").first().observation_status, "UNCHANGED")
        with self.assertRaisesRegex(ValueError, "lineage"):
            classify(incoming, "latest_payload_hash", run_id="b", ingested_at=datetime(2026, 1, 2))

    def test_r06_same_timestamp_predecessor(self):
        self.versions("2026-01-01", 2)
        for pos, run, digest in [(0, "c", "A"), (2, "aa", "A"), (2, "c", "B")]:
            result = classify(self.incoming(digest, pos), "unused", run_id=run,
                              ingested_at=datetime(2026, 1, 1))
            self.assertEqual(result.first().classification, "UNCHANGED")

    def test_r06_unchanged_observation_after_newer_change(self):
        self.versions()
        for run, day, status, digest, expected in [
                ("middle", "01 12:00", "UNCHANGED", "A", "PASS"),
                ("middle", "01 12:00", "UNCHANGED", "B", "FAIL"),
                ("middle", "03 12:00", "UNCHANGED", "A", "FAIL"),
                ("a", "01 00:00", "NEW", "A", "PASS"),
                ("a", "01 00:00", "CHANGED", "A", "FAIL"),
                ("b", "02 00:00", "CHANGED", "B", "PASS")]:
            self.view("posting_observations", f"""
                SELECT '{run}' run_id, 'mock:GB:007' posting_key, timestamp('2026-01-{day}') observed_at,
                       '{status}' observation_status, '{digest}' observed_payload_hash,
                       CAST(NULL AS INT) observation_order
            """)
            result = checks.br_dq_06_observations_reference_durable(run)
            self.assertEqual(result["status"], expected, (run, day, status, digest))

    def control_plane(self, status="CREATED", stamp=datetime(2026, 1, 1)):
        """Use real orchestration, mock only the control plane and unrelated DQ checks."""
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.local.createDataFrame.side_effect = self.local_frame
        audit, budget, runs = Mock(), Mock(), Mock()
        audit.sanitize_params.side_effect = service.audit.sanitize_params
        audit.latest_attempt_status.return_value = ({"request_status": "SUCCESS"}
                                                    if status == "RUNNING" else None)
        runs.initialize_run.return_value = {"run_id": "run1", "status": status}
        self.config = dict(pipeline_name="review", country_code="GB", role_id="test",
                           budget_identity="review", page_size=50, lookback_days=7, role_alias="test")
        self.view("posting_observations", """
            SELECT 'run1' run_id, 'NEW' observation_status, '' posting_key,
                   '' observed_payload_hash, cast(NULL AS INT) observation_order WHERE false
        """)
        self.view("adzuna_jobs", "SELECT 'run1' run_id, parse_json('{}') payload WHERE false")
        self.view("rejected_postings", """
            SELECT 'run1' run_id, 'mock' source, '' rejection_id, '' bronze_payload_hash,
                   '' rejection_reason, NULL posting_key, NULL source_job_id, NULL bronze_reference,
                   array('BR-DQ-02') failed_rule_ids WHERE false
        """)
        stack.enter_context(patch.multiple(
            service, rm=runs, audit=audit, request_budget=budget,
            check_mock_eligibility=lambda _: {"allowed": True}, _next_attempt_number=lambda *_: 1))
        stack.enter_context(patch.object(metadata, "get_pipeline_run", return_value={"started_at": stamp}))
        self.checkpoint = stack.enter_context(patch.object(metadata, "get_checkpoint", return_value=None))
        self.advance = stack.enter_context(patch.object(service.cm, "advance_checkpoint"))

        def identity_only(run, source, **kwargs):
            dq = checks.br_dq_02_identity_usable(run, kwargs["rejected_count"])
            return {"results": [dq], "critical_failures": [] if dq["status"] == "PASS" else ["BR-DQ-02"]}

        stack.enter_context(patch.object(checks, "run_bronze_checks", side_effect=identity_only))
        return runs, budget

    def test_r01_quarantine_handoff_and_replay(self):
        runs, budget = self.control_plane()
        item = {"title": "private text must never enter evidence"}
        adapter = MockAdapter("mock", {"postings": [item, item]})
        _, rejected = extract_batch([item, item], "mock", "GB", "req", 0)
        self.assertEqual([r["observation_order"] for r in rejected], [0, 1])
        self.assertNotIn(item["title"], repr(rejected))
        evidence = {}

        def local_merge(statement):
            if statement.strip().startswith("MERGE INTO rejected_postings"):
                self.assertIn("ON tgt.rejection_id = src.rejection_id", statement)
                self.assertNotIn("WHEN MATCHED", statement)
                self.assertIn("src.bronze_payload_hash, NULL, src.rejection_reason", statement)
                for row in self.spark.table("jl_bronze_rejects").collect():
                    evidence.setdefault(row.rejection_id, row)
                self.assertNotIn(item["title"], repr(evidence))
                self.local_frame(list(evidence.values()), self.spark.table("jl_bronze_rejects").schema).selectExpr(
                    "*", "NULL bronze_reference", "NULL posting_key", "NULL source_job_id",
                    "array('BR-DQ-02') failed_rule_ids").createOrReplaceTempView("rejected_postings")
            return self.query(statement)

        self.local.sql.side_effect = local_merge
        for status in ("CREATED", "RUNNING"):
            runs.initialize_run.return_value["status"] = status
            if status == "RUNNING":
                service.audit.latest_attempt_status.return_value = {"request_status": "SUCCESS"}
            result = service.run_ingestion(adapter, self.config)
            self.assertEqual(result["metrics"]["records_quarantined"], 2)
            self.assertEqual(result["dq"]["results"][0]["severity"], "WARNING")
            self.assertEqual(set(evidence), {f"run1#{payload_hash(item)}#{i}" for i in (0, 1)})
            self.assertTrue(all(row.rejection_reason == "MISSING_SOURCE_ID" for row in evidence.values()))
        self.assertEqual(self.advance.call_count, 2)
        budget.consume.assert_called_once()
        self.assertNotIn(item["title"], repr(self.merges))
        self.assertEqual(checks.br_dq_02_identity_usable("run1", 1)["status"], "FAIL")
        # A count-only check would miss a corrupted evidence hash.
        self.local.sql.side_effect = self.query
        self.view("corrupt", """
            SELECT rejection_id, run_id, source, repeat('0', 64) bronze_payload_hash,
                   rejection_reason, bronze_reference, posting_key, source_job_id, failed_rule_ids
            FROM rejected_postings
        """)
        self.spark.table("corrupt").createOrReplaceTempView("rejected_postings")
        with self.assertRaisesRegex(RuntimeError, "did not reconcile"):
            service.run_ingestion(adapter, self.config)
        self.assertEqual(self.advance.call_count, 2)

    def test_r01_write_failure_or_missing_readback_blocks_checkpoint(self):
        runs, _ = self.control_plane()
        adapter = MockAdapter("mock", {"postings": [{"id": ""}]})
        with patch.object(self.local, "sql", side_effect=RuntimeError("storage failed")):
            with self.assertRaisesRegex(RuntimeError, "storage failed"):
                service.run_ingestion(adapter, self.config)
        with self.assertRaisesRegex(RuntimeError, "did not reconcile"):
            service.run_ingestion(adapter, self.config)
        self.advance.assert_not_called()
        runs.finalize_run.assert_not_called()

    def test_r02_identity_and_dedup(self):
        invalid = [None, "", "\t", "\u00a0", True, False, "  ", "   ", {}, [], 1.5]
        valid = ["001", "1", "True", " 007 ", 0, 42]
        records = [{"id": value, "title": str(i)} for i, value in enumerate(invalid + valid)]
        eligible, rejected = extract_batch(records, "mock", "GB", "req", 0)
        self.assertEqual(len(rejected), len(invalid))
        keys = [f"mock:GB:{value}" for value in valid]
        self.assertEqual([row["posting_key"] for row in eligible], keys)
        self.local.createDataFrame.side_effect = self.local_frame
        winners, conflicts = resolve_conflicts(build_incoming_df(eligible, self.local))
        self.assertEqual(sorted(row.posting_key for row in winners.collect()), sorted(keys))
        self.assertTrue(conflicts.isEmpty())

    def test_r02_durable_identity_check(self):
        self.control_plane()
        self.view("adzuna_jobs", """
            SELECT run_id, parse_json(doc) payload FROM VALUES
              ('good','{"id":"001"}'), ('good','{"id":0}'), ('good','{"id":"True"}'),
              ('bad','{"id":true}'), ('bad','{"id":" "}'), ('bad','{"id":[]}'),
              ('bad','{"id":1.2}'), ('bad','{}'), ('bad','{"id":null}'), ('bad','{"id":"  "}')
            AS x(run_id,doc)
        """)
        self.assertEqual(checks.br_dq_02_identity_usable("good", 0)["status"], "PASS")
        result = checks.br_dq_02_identity_usable("bad", 0)
        self.assertEqual((result["status"], result["failed_record_count"]), ("FAIL", 7))

    def test_r06_tied_unchanged_validation_requires_order(self):
        self.versions("2026-01-01", 2)
        for order, expected in [("1", "PASS"), ("3", "FAIL"), ("NULL", "FAIL")]:
            self.view("posting_observations", f"""
                SELECT 'middle' run_id, 'mock:GB:007' posting_key, timestamp('2026-01-01') observed_at,
                       'UNCHANGED' observation_status, 'A' observed_payload_hash,
                       cast({order} AS INT) observation_order
            """)
            self.assertEqual(checks.br_dq_06_observations_reference_durable("middle")["status"], expected)

    def test_r06_service_replay_after_later_change(self):
        stamp = datetime(2026, 1, 1, 12, 30, 1, 654321)
        _, budget = self.control_plane("RUNNING", stamp)
        item = {"id": "007"}
        digest = payload_hash(item)
        self.versions()
        self.view("history", f"""
            SELECT run_id, source, ingested_at, request_context, payload,
                   IF(run_id = 'a', '{digest}', 'B') payload_hash FROM adzuna_jobs
        """)
        self.spark.table("history").createOrReplaceTempView("adzuna_jobs")
        self.view("latest_payload_hash", "SELECT 'mock:GB:007' posting_key, 'B' latest_payload_hash")

        def local_merge(sql):
            if sql.strip().startswith("MERGE INTO posting_observations"):
                self.assertIn("2026-01-01 12:30:01.654321", sql)
                self.spark.table("jl_obs_src").createOrReplaceTempView("posting_observations")
            return self.query(sql)

        self.local.sql.side_effect = local_merge
        writer._count.side_effect = lambda table, where: int(table == "posting_observations")
        with patch.object(service, "build_incoming_df", side_effect=lambda rows: build_incoming_df(rows, self.local)):
            result = service.run_ingestion(MockAdapter("mock", {"postings": [item]}),
                                           self.config, run_id="run1", run_mode="RECOVERY")
        self.assertEqual(result["bronze"]["attempted"], 0)
        self.assertEqual(result["classification_counts"]["UNCHANGED"], 1)
        self.assertEqual(self.spark.table("jl_helper_reconcile_src").first().latest_bronze_run_id, "b")
        self.assertEqual(self.advance.call_args.args[3], stamp)
        budget.consume.assert_not_called()

    def test_r06_original_timestamp_and_checkpoint(self):
        stamp = datetime(2026, 1, 1, 12, 30, 1, 654321)
        _, budget = self.control_plane("RUNNING", stamp)
        self.checkpoint.return_value = {"last_complete_window_end": datetime(2026, 1, 3),
                                        "last_successful_run_id": "later"}
        adapter = MockAdapter("mock", {"postings": []})
        result = service.run_ingestion(adapter, self.config)
        self.assertFalse(result["checkpoint"]["advanced"])
        self.advance.assert_not_called()
        self.checkpoint.return_value = None
        service.run_ingestion(adapter, self.config)
        self.assertEqual(self.advance.call_args.args[3], stamp)
        budget.consume.assert_not_called()
        metadata.get_pipeline_run.return_value = {"started_at": None}
        with self.assertRaisesRegex(ValueError, "timestamp"):
            service.run_ingestion(adapter, self.config)


if __name__ == "__main__":
    unittest.main(verbosity=2)
