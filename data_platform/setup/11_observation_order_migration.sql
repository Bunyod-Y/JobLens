-- INT-02. Reviewed migration for existing Unity Catalog Delta tables.
-- Run one complete BEGIN/END block per SQL submission on a runtime with SQL
-- scripting support. Validate the test block first. Coordinate with ingestion
-- so that each schema change and backfill runs without concurrent writers.
-- The backfill only fills NULL positions with a unique matching Bronze version.
-- Legacy UNCHANGED observations without their own Bronze row remain NULL.
-- Require an integer JSON token, so casts cannot coerce malformed positions.

-- Test environment.
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM joblens.information_schema.columns
    WHERE table_schema = 'test' AND table_name = 'metadata_posting_observations'
      AND column_name = 'observation_order'
  ) THEN
    ALTER TABLE joblens.test.metadata_posting_observations ADD COLUMNS (
      observation_order INT COMMENT 'Zero-based winning source position within the run. NULL if unknown.'
    );
  END IF;

  MERGE INTO joblens.test.metadata_posting_observations AS o
  USING (
    SELECT run_id, posting_key, max(source) AS source, max(payload_hash) AS payload_hash,
           max(ingested_at) AS ingested_at, max(observation_order) AS observation_order
    FROM (
      SELECT run_id, source, payload_hash, ingested_at,
             concat(source, ':', variant_get(request_context, '$.country_code', 'string'),
                    ':', variant_get(payload, '$.id', 'string')) AS posting_key,
             CASE WHEN schema_of_variant(variant_get(request_context, '$.observation_order', 'variant')) = 'BIGINT'
                  THEN try_variant_get(request_context, '$.observation_order', 'int')
             END AS observation_order
      FROM joblens.test.bronze_adzuna_jobs
    ) AS versions
    GROUP BY run_id, posting_key
    HAVING count(*) = 1 AND max(observation_order) >= 0
  ) AS b
  ON o.run_id = b.run_id AND o.posting_key = b.posting_key
     AND o.source_id = b.source AND o.observed_at = b.ingested_at
     AND o.observed_payload_hash = b.payload_hash
  WHEN MATCHED AND o.observation_order IS NULL
    THEN UPDATE SET observation_order = b.observation_order;
END;

-- Production environment. Separate submission after test validation.
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM joblens.information_schema.columns
    WHERE table_schema = 'metadata' AND table_name = 'posting_observations'
      AND column_name = 'observation_order'
  ) THEN
    ALTER TABLE joblens.metadata.posting_observations ADD COLUMNS (
      observation_order INT COMMENT 'Zero-based winning source position within the run. NULL if unknown.'
    );
  END IF;

  MERGE INTO joblens.metadata.posting_observations AS o
  USING (
    SELECT run_id, posting_key, max(source) AS source, max(payload_hash) AS payload_hash,
           max(ingested_at) AS ingested_at, max(observation_order) AS observation_order
    FROM (
      SELECT run_id, source, payload_hash, ingested_at,
             concat(source, ':', variant_get(request_context, '$.country_code', 'string'),
                    ':', variant_get(payload, '$.id', 'string')) AS posting_key,
             CASE WHEN schema_of_variant(variant_get(request_context, '$.observation_order', 'variant')) = 'BIGINT'
                  THEN try_variant_get(request_context, '$.observation_order', 'int')
             END AS observation_order
      FROM joblens.bronze.adzuna_jobs
    ) AS versions
    GROUP BY run_id, posting_key
    HAVING count(*) = 1 AND max(observation_order) >= 0
  ) AS b
  ON o.run_id = b.run_id AND o.posting_key = b.posting_key
     AND o.source_id = b.source AND o.observed_at = b.ingested_at
     AND o.observed_payload_hash = b.payload_hash
  WHEN MATCHED AND o.observation_order IS NULL
    THEN UPDATE SET observation_order = b.observation_order;
END;
