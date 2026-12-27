-- Test-only provisioning proposal. Run once under exclusive administration.
-- Never replace, truncate, insert another row or automatically expire this lock.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_gold_writer_guard
USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
AS SELECT 'gold' AS resource, CAST(0 AS BIGINT) AS generation,
          CAST(NULL AS STRING) AS owner, CAST(NULL AS STRING) AS run_id,
          CAST(NULL AS TIMESTAMP) AS acquired_at;
