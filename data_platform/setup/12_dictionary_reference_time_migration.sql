-- R09. Run one complete block at a time after Driver release approval.
-- Validate the test schema first. Quiesce Silver writers before migration.
-- Historical explicit reference times are unavailable, so leave legacy rows NULL.

-- Test environment.
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM joblens.information_schema.columns
    WHERE table_schema = 'test' AND table_name = 'metadata_pipeline_runs'
      AND column_name = 'dictionary_reference_time'
  ) THEN
    ALTER TABLE joblens.test.metadata_pipeline_runs ADD COLUMNS (
      dictionary_reference_time TIMESTAMP COMMENT 'Pinned UTC instant for Silver dictionary resolution.'
    );
  END IF;
END;

-- Production environment. Separate submission after validation.
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM joblens.information_schema.columns
    WHERE table_schema = 'metadata' AND table_name = 'pipeline_runs'
      AND column_name = 'dictionary_reference_time'
  ) THEN
    ALTER TABLE joblens.metadata.pipeline_runs ADD COLUMNS (
      dictionary_reference_time TIMESTAMP COMMENT 'Pinned UTC instant for Silver dictionary resolution.'
    );
  END IF;
END;
