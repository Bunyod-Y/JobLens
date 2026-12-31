-- PROPOSED - NOT APPLIED. Test-only durable publication state (Phase 9, stage 8C).
-- Run once under exclusive administration, only after Driver approval.
-- Written only by data_platform/publishing/delta_adapters.py. Never replace, truncate or
-- edit rows by hand. Serializable is required: it makes create-only inserts exclusive.

-- One row per stored object. The row with key data/current.json is the live pointer.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_publication_objects (
  object_key STRING NOT NULL COMMENT 'Public path without the leading slash. Business key.',
  content BINARY NOT NULL COMMENT 'Exact bytes of the file.',
  byte_count BIGINT NOT NULL,
  content_sha256 STRING NOT NULL,
  cache_control STRING NOT NULL COMMENT 'Header a public copy must send.',
  version STRING NOT NULL COMMENT 'New for every write. Compare-and-swap token.',
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL
) USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');

-- One row per publication. Private: records hold evidence references. Never exported.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_publication_registry (
  snapshot_id STRING NOT NULL COMMENT 'Business key. The same id as in metadata_snapshot_registry.',
  run_id STRING NOT NULL,
  channel STRING NOT NULL,
  status STRING NOT NULL COMMENT 'VALIDATING / VALIDATED / PUBLISHED / SUPERSEDED / FAILED / EXPIRED / REVOKED',
  revision BIGINT NOT NULL COMMENT 'Compare-and-swap token.',
  published_at TIMESTAMP NOT NULL,
  expires_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL,
  record_json STRING NOT NULL COMMENT 'The authoritative record. The other columns repeat parts of it.',
  write_token STRING NOT NULL COMMENT 'Identifies the last write for read-back confirmation.'
) USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');

-- Admits one publisher at a time. Same pattern as script 16, for another resource.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_publisher_guard
USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
AS SELECT 'publisher' AS resource, CAST(0 AS BIGINT) AS generation,
          CAST(NULL AS STRING) AS owner, CAST(NULL AS STRING) AS holder,
          CAST(NULL AS TIMESTAMP) AS acquired_at;

-- Constraints. A CHECK holds only when it is true, so NULL is always handled explicitly.
-- "$" also matches before a final line break. LIKE compares the whole text and closes that gap.
ALTER TABLE joblens.test.metadata_publication_objects ADD CONSTRAINT valid_publication_object CHECK (
  object_key RLIKE '^data/(current|v/[A-Za-z0-9][A-Za-z0-9_-]{0,63}/[a-z]{1,32})[.]json$'
  AND object_key LIKE '%.json'
  AND version RLIKE '^[0-9a-f]{32}$');

ALTER TABLE joblens.test.metadata_publication_objects ADD CONSTRAINT valid_publication_content CHECK (
  byte_count = octet_length(content) AND content_sha256 = sha2(content, 256));

ALTER TABLE joblens.test.metadata_publication_registry ADD CONSTRAINT valid_publication_record CHECK (
  status IN ('VALIDATING', 'VALIDATED', 'PUBLISHED', 'SUPERSEDED', 'FAILED', 'EXPIRED', 'REVOKED')
  AND channel = 'test' AND revision > 0 AND expires_at > published_at
  AND write_token RLIKE '^[0-9a-f]{32}$');

ALTER TABLE joblens.test.metadata_publisher_guard ADD CONSTRAINT valid_publisher_guard CHECK (
  resource IS NOT NULL AND resource = 'publisher' AND generation IS NOT NULL AND generation >= 0);

ALTER TABLE joblens.test.metadata_publisher_guard ADD CONSTRAINT valid_publisher_owner CHECK (
  (owner IS NULL AND holder IS NULL AND acquired_at IS NULL)
  OR (owner IS NOT NULL AND holder IS NOT NULL AND acquired_at IS NOT NULL
      AND owner RLIKE '^[0-9a-f]{32}$'));
