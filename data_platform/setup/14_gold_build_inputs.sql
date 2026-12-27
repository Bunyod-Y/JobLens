-- Provisioning definition only. Generate test twins with the repository's
-- prefix substitution convention. Never run canonical statements in mock mode.
CREATE TABLE IF NOT EXISTS joblens.metadata.gold_build_inputs (
  snapshot_id STRING NOT NULL,
  run_id STRING NOT NULL,
  input_key STRING NOT NULL,
  input_type STRING NOT NULL,
  table_name STRING,
  delta_version BIGINT,
  as_of_at TIMESTAMP NOT NULL,
  context_json STRING NOT NULL,
  inventory_sha256 STRING NOT NULL,
  created_at TIMESTAMP NOT NULL
) USING DELTA;
