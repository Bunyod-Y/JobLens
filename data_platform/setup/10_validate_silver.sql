-- JobLens Phase 5 - Silver infrastructure validation (read-only).
--
-- Structural contracts (T-S1..T-S5) are validated programmatically by the
-- Python entry point (runners execute these checks per target):
--   T-S1  DESCRIBE joblens.test.silver_job_postings
--         -> 36 columns; posting_key, job_title, normalized_title, work_mode,
--            seniority_level, first_seen_at, last_seen_at, business_hash,
--            transformation_version, dictionary_version, processed_at,
--            quality_flags, record_status NOT NULL
--   T-S2  DESCRIBE joblens.test.silver_job_postings_history
--         -> 32 columns; (posting_key, version_number) grain fields NOT NULL
--   T-S3  DESCRIBE joblens.test.silver_job_skills
--         -> 6 columns; posting_key, skill_id, dictionary_version,
--            matched_aliases, detected_at, updated_at NOT NULL
--   T-S4  DESCRIBE joblens.test.quarantine_rejected_postings
--         -> 13 columns; rejection_id, run_id, source, bronze_payload_hash,
--            rejection_reason, failed_rule_ids, transformation_version,
--            rejected_at, resolution_status NOT NULL
--   T-S5  SHOW TBLPROPERTIES for all four test tables
--         -> delta.constraints.valid_silver_posting /
--            valid_silver_history / valid_silver_skill /
--            valid_quarantine_rejection all present
-- The statements below are the durable, human-readable isolation evidence and
-- are executed directly against the workspace:

-- T-S6: production Silver + quarantine tables exist but stay EMPTY throughout Phase 5
SELECT 'joblens.silver.job_postings' AS t, COUNT(*) AS n FROM joblens.silver.job_postings
UNION ALL
SELECT 'joblens.silver.job_postings_history', COUNT(*) FROM joblens.silver.job_postings_history
UNION ALL
SELECT 'joblens.silver.job_skills', COUNT(*) FROM joblens.silver.job_skills
UNION ALL
SELECT 'joblens.quarantine.rejected_postings', COUNT(*) FROM joblens.quarantine.rejected_postings;
-- expected: n = 0 for all four

-- T-S7: production operational metadata remains EMPTY throughout Phase 5
SELECT 'pipeline_runs' AS t, COUNT(*) AS n FROM joblens.metadata.pipeline_runs
UNION ALL SELECT 'query_manifests', COUNT(*) FROM joblens.metadata.query_manifests
UNION ALL SELECT 'checkpoints', COUNT(*) FROM joblens.metadata.checkpoints
UNION ALL SELECT 'posting_observations', COUNT(*) FROM joblens.metadata.posting_observations
UNION ALL SELECT 'data_quality_results', COUNT(*) FROM joblens.metadata.data_quality_results
UNION ALL SELECT 'snapshot_registry', COUNT(*) FROM joblens.metadata.snapshot_registry;
-- expected: n = 0 for all six
