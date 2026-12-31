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
  admission_sequence BIGINT NOT NULL COMMENT 'Guard generation of the first admission. Orders nights without a clock.',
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

-- Constraints. A CHECK holds only when it is true, so NULL is always handled explicitly.
-- This runtime rejects CHECK inside CREATE TABLE. A repeated ALTER fails with
-- DELTA_CONSTRAINT_ALREADY_EXISTS, which shared/sql_utils.py treats as done.
ALTER TABLE joblens.test.metadata_pipeline_executions ADD CONSTRAINT valid_execution_status CHECK (
  status IN ('OPEN', 'INTERRUPTED', 'FAILED', 'COMPLETE', 'RECOVERED_DATA_ONLY'));

ALTER TABLE joblens.test.metadata_pipeline_executions ADD CONSTRAINT valid_execution_identity CHECK (
  execution_id RLIKE '^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$'
  AND logical_date RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
  AND label RLIKE '^[a-z0-9][a-z0-9_-]{0,31}$'
  AND job_run_id RLIKE '^[1-9][0-9]{0,18}$'
  AND code_commit RLIKE '^[0-9a-f]{40}$'
  AND config_sha256 RLIKE '^[0-9a-f]{64}$');

ALTER TABLE joblens.test.metadata_pipeline_executions ADD CONSTRAINT valid_execution_order CHECK (
  admission_sequence > 0 AND revision > 0);

ALTER TABLE joblens.test.metadata_pipeline_executions ADD CONSTRAINT valid_execution_stages CHECK (
  (silver_run_id IS NULL OR bronze_run_id IS NOT NULL)
  AND (gold_run_id IS NULL OR silver_run_id IS NOT NULL)
  AND (publication_json IS NULL OR gold_run_id IS NOT NULL));

ALTER TABLE joblens.test.metadata_pipeline_executions ADD CONSTRAINT valid_execution_outcome CHECK (
  (status <> 'COMPLETE' OR (gold_run_id IS NOT NULL AND publication_json IS NOT NULL))
  AND (status <> 'RECOVERED_DATA_ONLY' OR bronze_run_id IS NOT NULL)
  AND (status IN ('FAILED', 'INTERRUPTED')) = (error_code IS NOT NULL));

ALTER TABLE joblens.test.metadata_orchestration_guard ADD CONSTRAINT valid_orchestration_guard CHECK (
  resource IS NOT NULL AND resource = 'orchestration' AND generation IS NOT NULL AND generation >= 0);

ALTER TABLE joblens.test.metadata_orchestration_guard ADD CONSTRAINT valid_orchestration_owner CHECK (
  (execution_id IS NULL AND job_run_id IS NULL AND acquired_at IS NULL)
  OR (execution_id IS NOT NULL AND acquired_at IS NOT NULL AND job_run_id IS NOT NULL
      AND job_run_id RLIKE '^[1-9][0-9]{0,18}$'));
