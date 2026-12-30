-- PROPOSED - NOT APPLIED. Test-only orchestration state (Phase 8).
-- Run once under exclusive administration, only after Driver approval of stage 8B.
-- Never replace, truncate or add rows by hand. The guard has no expiry.

-- One row per logical night. Written only by data_platform/orchestration/state.py.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_pipeline_executions (
  execution_id STRING NOT NULL COMMENT 'UUIDv5 of pipeline, scope, logical date and label. Business key.',
  pipeline_name STRING NOT NULL,
  scope_id STRING NOT NULL COMMENT 'source:country:role',
  logical_date STRING NOT NULL COMMENT 'YYYY-MM-DD in Asia/Tashkent. Identity only, not a data window.',
  label STRING NOT NULL,
  status STRING NOT NULL COMMENT 'OPEN / INTERRUPTED / FAILED / COMPLETE / RECOVERED_DATA_ONLY',
  job_run_id STRING NOT NULL COMMENT 'Lakeflow job run that was admitted last.',
  code_commit STRING NOT NULL COMMENT 'Deployed Git commit.',
  config_sha256 STRING NOT NULL COMMENT 'Digest of the scope configuration a recovery must match.',
  bronze_run_id STRING, silver_run_id STRING, gold_run_id STRING,
  generations_json STRING COMMENT 'Stage to generation of its recorded run.',
  plan_json STRING COMMENT 'Page plan reported by the adapter. Coverage evidence for Gold.',
  publication_json STRING COMMENT 'Outcome of the publication rehearsal.',
  error_code STRING,
  write_token STRING NOT NULL COMMENT 'Identifies the last write for read-back confirmation.',
  revision BIGINT NOT NULL COMMENT 'Compare-and-swap token.',
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL
) USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');

-- Admits one execution at a time. Same pattern as script 16, for another resource.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_orchestration_guard
USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
AS SELECT 'orchestration' AS resource, CAST(0 AS BIGINT) AS generation,
          CAST(NULL AS STRING) AS execution_id, CAST(NULL AS STRING) AS job_run_id,
          CAST(NULL AS TIMESTAMP) AS acquired_at, CAST(NULL AS STRING) AS reviews_json;
