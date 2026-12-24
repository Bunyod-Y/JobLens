-- JobLens Phase 4 - Bronze infrastructure validation (read-only).
--
-- Structural contracts (T-B1..T-B3) are validated programmatically by the
-- Python entry point (runners execute these statements per target):
--   T-B1  DESCRIBE joblens.test.bronze_adzuna_jobs
--         -> exactly 6 columns, all NOT NULL, contract order:
--         run_id, source, ingested_at, request_context, payload, payload_hash
--   T-B2  DESCRIBE joblens.test.bronze_latest_payload_hash
--         -> 9 columns; posting_key NOT NULL
--   T-B3  SHOW TBLPROPERTIES <bronze table>
--         ('delta.constraints.valid_bronze_envelope')         -> present
--         ('delta.constraints.valid_latest_payload_hash')    -> present
-- The statements below are the durable, human-readable isolation evidence and
-- are executed directly against the workspace:

-- T-B4: production Bronze twins exist but stay EMPTY throughout Phase 4
SELECT 'joblens.bronze.adzuna_jobs' AS t, COUNT(*) AS n FROM joblens.bronze.adzuna_jobs
UNION ALL
SELECT 'joblens.bronze.latest_payload_hash', COUNT(*) FROM joblens.bronze.latest_payload_hash;
-- expected: n = 0 for both

-- T-B5: production operational metadata remains EMPTY throughout Phase 4
SELECT 'pipeline_runs' AS t, COUNT(*) AS n FROM joblens.metadata.pipeline_runs
UNION ALL SELECT 'query_manifests', COUNT(*) FROM joblens.metadata.query_manifests
UNION ALL SELECT 'checkpoints', COUNT(*) FROM joblens.metadata.checkpoints
UNION ALL SELECT 'posting_observations', COUNT(*) FROM joblens.metadata.posting_observations
UNION ALL SELECT 'data_quality_results', COUNT(*) FROM joblens.metadata.data_quality_results
UNION ALL SELECT 'snapshot_registry', COUNT(*) FROM joblens.metadata.snapshot_registry;
-- expected: n = 0 for all six
