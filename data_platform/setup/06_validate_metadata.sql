-- 06_validate_metadata.sql
-- Read-only metadata validation. No writes. Run after 04 (DDL) and 05 (seeding).
-- Statements mirror the automated checks in tests/metadata/test_metadata_phase3.py
-- (META-01..26); this file is the quick SQL spot-check view of the same evidence.

-- META-01: all twelve metadata tables exist (expect 12 rows)
SELECT table_name, table_type
FROM joblens.information_schema.tables
WHERE table_schema = 'metadata'
ORDER BY table_name;

-- META-02 evidence (Delta check): run `DESCRIBE HISTORY joblens.metadata.<table> LIMIT 1`
-- per table - Delta-only command; succeeds only for Delta tables.

-- Configuration seed row counts (production; expected values documented in the Phase 3 report)
SELECT 'source_config' AS cfg_table, COUNT(*) AS n FROM joblens.metadata.source_config
UNION ALL SELECT 'source_permissions', COUNT(*) FROM joblens.metadata.source_permissions
UNION ALL SELECT 'country_config', COUNT(*) FROM joblens.metadata.country_config
UNION ALL SELECT 'role_aliases', COUNT(*) FROM joblens.metadata.role_aliases
UNION ALL SELECT 'skill_dictionary', COUNT(*) FROM joblens.metadata.skill_dictionary
UNION ALL SELECT 'api_request_budget', COUNT(*) FROM joblens.metadata.api_request_budget;

-- META-17: production operational tables must be empty (expect 0 everywhere)
SELECT 'pipeline_runs' AS operational_table, COUNT(*) AS n FROM joblens.metadata.pipeline_runs
UNION ALL SELECT 'query_manifests', COUNT(*) FROM joblens.metadata.query_manifests
UNION ALL SELECT 'checkpoints', COUNT(*) FROM joblens.metadata.checkpoints
UNION ALL SELECT 'posting_observations', COUNT(*) FROM joblens.metadata.posting_observations
UNION ALL SELECT 'data_quality_results', COUNT(*) FROM joblens.metadata.data_quality_results
UNION ALL SELECT 'snapshot_registry', COUNT(*) FROM joblens.metadata.snapshot_registry;

-- META-06 / META-12 safety state: disabled source, disabled budget, zero approved test calls
SELECT source_id, is_enabled, default_page_size, default_lookback_days
FROM joblens.metadata.source_config;

SELECT source_id, budget_window, request_limit, reserved_requests, consumed_requests,
       approved_test_calls_remaining, is_enabled
FROM joblens.metadata.api_request_budget;

-- META-07 evidence: every Adzuna permission is PENDING with NULL evidence (denied by default)
SELECT permission_type, permission_status, evidence_reference, attribution_required
FROM joblens.metadata.source_permissions
ORDER BY permission_type;

-- META-13: credential-like column names must not exist (expect zero rows)
SELECT table_name, column_name
FROM joblens.information_schema.columns
WHERE table_schema IN ('metadata', 'test')
  AND (column_name ILIKE '%secret%'
    OR column_name ILIKE '%password%'
    OR column_name ILIKE '%token%'
    OR column_name ILIKE '%api_key%'
    OR column_name ILIKE '%app_key%'
    OR column_name ILIKE '%credential%'
    OR column_name ILIKE '%authorization%');

-- META-24 evidence: production/test schema alignment summary (per table column counts)
SELECT p.table_name, p.column_count AS production_columns, t.column_count AS test_columns
FROM (SELECT table_name, COUNT(*) AS column_count
      FROM joblens.information_schema.columns WHERE table_schema = 'metadata' GROUP BY table_name) p
JOIN (SELECT REPLACE(table_name, 'metadata_', '') AS base_name, COUNT(*) AS column_count
      FROM joblens.information_schema.columns WHERE table_schema = 'test'
      AND table_name LIKE 'metadata_%' GROUP BY 1) t
ON p.table_name = t.base_name
ORDER BY p.table_name;

-- Dictionary sanity (META-14/15): distinct roles and alias uniqueness
SELECT role_id, canonical_role_name, COUNT(*) AS alias_rows
FROM joblens.metadata.role_aliases GROUP BY role_id, canonical_role_name;

SELECT COUNT(*) AS duplicate_skill_aliases_within_scope
FROM (SELECT dictionary_version, normalized_alias
      FROM joblens.metadata.skill_dictionary
      GROUP BY dictionary_version, normalized_alias HAVING COUNT(*) > 1);
