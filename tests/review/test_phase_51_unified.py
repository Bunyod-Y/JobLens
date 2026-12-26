"""Cross-component checks for the unified Bronze and Silver pipeline.

Only durable writes are simulated. Real Spark reads, transformations,
dictionary selection, and the targeted DQ checks run against temporary views.
"""
from datetime import datetime
from contextlib import ExitStack
from unittest.mock import Mock, patch

from pyspark.sql import functions as F

from reproduce_phase5_inputs import LocalSparkCase
from data_platform.bronze import bronze_writer
from data_platform.quality import bronze_checks, silver_checks
from data_platform.quarantine import rejection_handler
from data_platform.silver import (
    role_classifier, scd_type2, silver_service as silver, silver_writer, skill_extractor,
)


BOUNDARY = "2026-02-01 00:00:00"
REFERENCE = datetime(2026, 1, 15, 12)
SCOPE = {"source_id": "mock", "country_code": "GB"}
POSTING = "mock:GB:007"
INVALID_HASH = "c" * 64
WINNER_HASH = "b" * 64


class UnifiedRecovery(LocalSparkCase):
    def frame(self, rows, schema):
        frame = self.spark.range(0).select(*[
            F.lit(None).cast(column.dataType).alias(column.name) for column in schema])
        for row in rows:
            frame = frame.unionByName(self.spark.range(1).select(*[
                F.lit(value).cast(column.dataType).alias(column.name)
                for column, value in zip(schema, row, strict=True)]))
        return frame

    def save(self, name, df):
        self.frame(df.collect(), df.schema).createOrReplaceTempView(name)

    def query(self, statement):
        sql = statement.strip()
        if sql.startswith(("MERGE INTO", "UPDATE")):
            self.spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
        if sql.startswith("UPDATE rejected_postings"):
            self.assertIn("bronze_reference IS NOT NULL", sql)
            self.merges.append(sql)
            return
        if sql.startswith("MERGE INTO rejected_postings"):
            self.assertIn("tgt.rejection_id = src.rejection_id", sql)
            self.merges.append(sql)
            prior = self.spark.table("rejected_postings")
            added = self.spark.table("jl_quar_new").join(
                prior.select("rejection_id"), "rejection_id", "left_anti")
            self.save("rejected_postings", prior.unionByName(added))
            return
        if sql.startswith("WITH fired AS"):
            return self.spark.sql(sql)
        return super().query(statement)

    def prepare(self, *, legacy=False):
        ref = "CAST(NULL AS TIMESTAMP)" if legacy else "timestamp('2026-01-15T12:00:00Z')"
        self.view("pipeline_runs", f"""
            SELECT 's-run' run_id, 'RUNNING' status, timestamp('{BOUNDARY}') started_at,
                   {ref} dictionary_reference_time, 1 dictionary_version,
                   2 transformation_version
        """)
        self.view("source_config", "SELECT 'mock' source_id, true is_enabled")
        self.view("role_aliases", """
            SELECT role_id, 'Data Engineer' canonical_role_name, 'Data Engineer' alias,
                   'data engineer' normalized_alias, 'EXACT' match_type,
                   10 matching_priority, false is_search_term, true is_enabled,
                   dv dictionary_version, timestamp(start_at) effective_from,
                   timestamp(end_at) effective_to
            FROM VALUES ('data_engineer',1,'2026-01-01','2026-02-01'),
                        ('new_role',2,'2026-02-01',NULL)
            AS v(role_id,dv,start_at,end_at)
        """)
        self.view("skill_dictionary", """
            SELECT skill_id, alias AS canonical_skill_name, 'Databases' skill_category,
                   alias, lower(alias) normalized_alias, 'CONTAINS' match_type,
                   10 matching_priority, true is_enabled, dv dictionary_version,
                   timestamp(start_at) effective_from, timestamp(end_at) effective_to
            FROM VALUES ('sql','SQL',1,'2026-01-01','2026-02-01'),
                        ('spark','Spark',2,'2026-02-01',NULL)
            AS v(skill_id,alias,dv,start_at,end_at)
        """)
        self.view("checkpoints", f"""
            SELECT 'mock' source_id, 'GB' country_code, 'silver' role_id,
                   timestamp('{BOUNDARY}') last_successful_watermark
        """)
        self.view("adzuna_jobs", f"""
            SELECT run_id, 'mock' source, timestamp(ts) ingested_at, payload_hash,
                   parse_json(to_json(named_struct('country_code','GB',
                       'observation_order',position,'request_id','req'))) request_context,
                   parse_json(doc) payload
            FROM VALUES
              ('older','2026-01-31',0,repeat('a',64),
                '{{"id":"007","title":"Data Engineer","description":"SQL and Spark","company":{{"display_name":"First"}}}}'),
              ('loser','{BOUNDARY}',1,repeat('d',64),
                '{{"id":"007","title":"Data Engineer","description":"SQL and Spark","company":{{"display_name":"Losing"}}}}'),
              ('winner','{BOUNDARY}',3,'{WINNER_HASH}',
                '{{"id":"007","title":"Data Engineer","description":"SQL and Spark","company":{{"display_name":"Winning"}}}}'),
              ('bad','{BOUNDARY}',0,'{INVALID_HASH}', '{{"id":"008"}}')
            AS events(run_id,ts,position,payload_hash,doc)
        """)
        self.view("rejected_postings", f"""
            SELECT concat(run_id,'#',h,'#',pos) rejection_id, run_id, 'mock' source,
                   cast(NULL AS STRING) posting_key, cast(NULL AS STRING) source_job_id,
                   h bronze_payload_hash, cast(NULL AS STRING) bronze_reference,
                   'MISSING_SOURCE_ID' rejection_reason, array('BR-DQ-02') failed_rule_ids,
                   1 transformation_version, timestamp('{BOUNDARY}') rejected_at,
                   'UNRESOLVED' resolution_status, cast(NULL AS TIMESTAMP) resolved_at
            FROM VALUES ('bad','{INVALID_HASH}',0), ('bad','{INVALID_HASH}',1),
                        ('winner','{WINNER_HASH}',2) AS q(run_id,h,pos)
        """)
        self.view("job_postings", "SELECT '' posting_key, '' business_hash WHERE false")
        self.view("job_postings_history", "SELECT '' posting_key WHERE false")
        self.view("job_skills", "SELECT '' posting_key WHERE false")
        stack = ExitStack()
        self.addCleanup(stack.close)
        for module in (silver, silver_checks, rejection_handler):
            stack.enter_context(patch.object(module, "_spark", return_value=self.local))
        stack.enter_context(patch.object(self.spark, "createDataFrame", side_effect=self.frame))
        # Synthetic literal rows generate many inferred equality constraints
        # in the wide current-state joins. They are unnecessary for this test.
        setting = "spark.sql.constraintPropagation.enabled"
        prior = self.spark.conf.get(setting)
        self.spark.conf.set(setting, "false")
        self.addCleanup(self.spark.conf.set, setting, prior)

        def materialize(call):
            def run(*args, **kwargs):
                return call(*args, **kwargs).localCheckpoint(eager=True)
            return run

        for module, name in ((silver, "_quality_flags"),
                             (rejection_handler, "derive_rejections"),
                             (scd_type2, "with_business_hash"),
                             (scd_type2, "build_versions")):
            stack.enter_context(patch.object(module, name, side_effect=materialize(getattr(module, name))))
        stack.enter_context(patch.object(silver, "evaluate_source_permission",
                                        return_value={"decision": "GRANTED", "reason": "test"}))
        stack.enter_context(patch.object(silver.rm, "initialize_run", return_value={"run_id": "s-run"}))
        self.finalize = stack.enter_context(patch.object(silver.rm, "finalize_run"))
        self.advance = stack.enter_context(patch.object(silver.cm, "advance_checkpoint"))
        stack.enter_context(patch.object(silver_writer, "merge_history",
            side_effect=lambda rows, _keys: self.save("job_postings_history", rows)))
        stack.enter_context(patch.object(silver_writer, "merge_current",
            side_effect=lambda rows: self.save("job_postings", rows)))
        stack.enter_context(patch.object(silver_writer, "merge_skills",
            side_effect=lambda rows, *_: self.save("job_skills", rows)))
        self.role = stack.enter_context(patch.object(role_classifier, "classify_roles",
                                                     wraps=role_classifier.classify_roles))
        self.skills = stack.enter_context(patch.object(skill_extractor, "extract_skills",
                                                       wraps=skill_extractor.extract_skills))
        stack.enter_context(patch.object(silver_checks, "run_silver_checks", side_effect=self.check_silver))

    def check_silver(self, run_id, *, affected_keys_df, before_after):
        self.assertEqual(before_after["rejected_postings"], {"before": 1, "after": 1})
        checks = [
            silver_checks.sl_dq_05_validity_windows(run_id),
            silver_checks.sl_dq_12_quarantine_consistency(run_id),
            silver_checks.sl_dq_13_bronze_silver_reconciliation(run_id, affected_keys_df),
            silver_checks.sl_dq_14_replay_idempotency(run_id, before_after),
        ]
        return {"results": checks, "critical_failures": [
            check["check_id"] for check in checks if check["status"] == "FAIL"]}

    def test_exact_watermark_recovery_uses_pinned_dictionaries_and_bronze_linked_rejections(self):
        zone = self.spark.conf.get("spark.sql.session.timeZone")
        self.addCleanup(self.spark.conf.set, "spark.sql.session.timeZone", zone)
        self.spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        self.prepare()
        with self.assertRaises(silver.SilverInterrupt) as crash:
            silver.run_silver_processing(SCOPE, run_id="s-run", run_mode="RECOVERY",
                                         failure_injection={"point": "S-F06"})
        self.assertEqual(crash.exception.point, "S-F06")
        self.finalize.assert_not_called()
        self.advance.assert_not_called()
        result = silver.run_silver_processing(SCOPE, run_id="s-run", run_mode="RECOVERY")
        self.assertEqual(result["status"], "SUCCESS")
        self.assertTrue(result["replay"])
        self.assertEqual(result["metrics"]["records_received"], 3)
        self.assertEqual(result["metrics"]["records_quarantined"], 0)
        self.assertEqual(result["dq"]["critical_failures"], [])
        self.assertEqual((result["dictionary_reference_time"], result["dictionary_version"],
                          result["transformation_version"]), ("2026-01-15T12:00:00Z", 1, 2))
        self.assertFalse(result["checkpoint"]["advanced"])
        self.advance.assert_not_called()
        self.assertEqual((self.role.call_count, self.skills.call_count), (2, 3))
        for call in self.role.call_args_list + self.skills.call_args_list:
            self.assertEqual(call.kwargs, {"dictionary_version": 1, "reference_time": REFERENCE})
        current = self.spark.table("job_postings").first()
        self.assertEqual((current.posting_key, current.role_id, current.latest_source_run_id,
                          current.dictionary_version), (POSTING, "data_engineer", "winner", 1))
        self.assertEqual([(r.skill_id, r.dictionary_version) for r in
                          self.spark.table("job_skills").collect()], [("sql", 1)])
        rows = self.spark.table("job_postings_history").orderBy("version_number").collect()
        self.assertEqual([row.effective_source_run_id for row in rows], ["older", "winner"])
        self.assertEqual(rows[0].valid_to, rows[1].valid_from)
        self.assertGreater(rows[0].valid_to, rows[0].valid_from)
        self.assertEqual(result["counts"]["rejected_postings"], 1)
        evidence = {row.rejection_id: row for row in self.spark.table("rejected_postings").collect()}
        self.assertEqual(set(evidence), {f"bad#{INVALID_HASH}", f"bad#{INVALID_HASH}#0",
                                         f"bad#{INVALID_HASH}#1", f"winner#{WINNER_HASH}#2"})
        self.assertTrue(all(row.bronze_reference is None for key, row in evidence.items()
                            if key != f"bad#{INVALID_HASH}"))
        self.assertEqual(self.spark.table("adzuna_jobs").count(), 4)

    def test_incomplete_legacy_recovery_stops_before_eligibility_or_writes(self):
        self.prepare(legacy=True)
        with patch.object(silver, "check_silver_eligibility") as eligibility:
            with self.assertRaisesRegex(silver.rm.RunConflictError, "complete durable dictionary context"):
                silver.run_silver_processing(
                    {**SCOPE, "reference_time": REFERENCE}, run_id="s-run", run_mode="RECOVERY")
            eligibility.assert_not_called()
        self.finalize.assert_not_called()
        self.advance.assert_not_called()
        self.assertEqual(self.merges, [])

    def test_bronze_same_timestamp_observation_agrees_with_silver_winner(self):
        self.prepare()
        # Position 2 can see the loser at position 1, while the final state
        # at this timestamp belongs to the winner at position 3.
        incoming = self.spark.sql(f"""
            SELECT '{POSTING}' posting_key, repeat('d',64) payload_hash,
                   2 observation_order, 'req' request_id
        """)
        bronze_writer.record_observations(incoming, "observer", "mock", datetime(2026, 2, 1))
        self.view("posting_observations", f"""
            SELECT *, timestamp('{BOUNDARY}') observed_at, payload_hash observed_payload_hash
            FROM jl_obs_src
        """)
        observation = self.spark.table("posting_observations").first()
        self.assertEqual((observation.observation_order, observation.observation_status),
                         (2, "UNCHANGED"))
        self.assertEqual(bronze_checks.br_dq_06_observations_reference_durable("observer")["status"],
                         "PASS")
        with self.assertRaises(silver.SilverInterrupt) as crash:
            silver.run_silver_processing(SCOPE, run_id="s-run", run_mode="RECOVERY",
                                         failure_injection={"point": "S-F03"})
        self.assertEqual(crash.exception.point, "S-F03")
        self.assertEqual([r.effective_source_run_id for r in
                          self.spark.table("job_postings_history").orderBy("version_number").collect()],
                         ["older", "winner"])
