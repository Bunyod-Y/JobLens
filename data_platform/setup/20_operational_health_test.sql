-- PROPOSED - NOT APPLIED
-- Test-only. Provision once under Driver approval before enabling the final task.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_operational_health (
  schema_version INT NOT NULL,
  scope_id STRING NOT NULL,
  execution_id STRING NOT NULL,
  job_run_id STRING NOT NULL,
  evaluated_at TIMESTAMP NOT NULL,
  status STRING NOT NULL,
  report_json STRING NOT NULL
) USING DELTA;

CREATE VOLUME IF NOT EXISTS joblens.test.operational_health;
