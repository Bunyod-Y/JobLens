-- PROPOSED - NOT APPLIED. Synthetic configuration of the nightly scope (Phase 8).
-- Run once after script 17, only after Driver approval of stage 8B. Insert-only:
-- running it again changes nothing and never resets a counter.
--
-- Everything here is synthetic. "mock" is one of the three reserved fixture sources.
-- The publisher refuses it on its public channel, so these grants cannot authorize
-- real publication. Never copy them for a real source.

INSERT INTO joblens.test.metadata_source_config
  (source_id, source_name, source_type, adapter_name, base_endpoint, is_enabled, default_page_size,
   maximum_page_size, default_lookback_days, request_timeout_seconds, configuration_version,
   created_at, updated_at)
SELECT 'mock', 'Synthetic nightly source', 'REST_API', 'mock_adapter', 'mock://internal/nightly', true,
       20, 20, 8, 30, 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_config WHERE source_id = 'mock');

INSERT INTO joblens.test.metadata_country_config
  (source_id, country_code, country_name, source_country_code, default_currency, is_enabled,
   created_at, updated_at)
SELECT 'mock', 'GB', 'United Kingdom', 'gb', 'GBP', true, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_country_config
                  WHERE source_id = 'mock' AND country_code = 'GB');

-- Request budgets are never reset by the platform: usage only accumulates. Two requests
-- a night leave this limit unreached for decades. A real source needs real windows first.
INSERT INTO joblens.test.metadata_api_request_budget
  (budget_id, source_id, budget_identity, budget_window, window_start, window_end, request_limit,
   reserved_requests, consumed_requests, approved_test_calls_remaining, is_enabled,
   created_at, updated_at)
SELECT 'mock#nightly#DAILY', 'mock', 'nightly', 'DAILY', CAST(NULL AS TIMESTAMP),
       CAST(NULL AS TIMESTAMP), 100000, 0, 0, 0, true, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_api_request_budget
                  WHERE source_id = 'mock' AND budget_identity = 'nightly');

-- Eight separate rights. HISTORICAL_RETENTION must have no day limit, or Gold refuses to
-- build. The attribution of the publication rights equals the publisher's fixed policy.
INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#API_ACCESS#v1', 'mock', 'API_ACCESS', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), false, CAST(NULL AS STRING), CAST(NULL AS STRING),
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'API_ACCESS');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#RAW_STORAGE#v1', 'mock', 'RAW_STORAGE', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), false, CAST(NULL AS STRING), CAST(NULL AS STRING),
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'RAW_STORAGE');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#INTERNAL_TRANSFORMATION#v1', 'mock', 'INTERNAL_TRANSFORMATION', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), false, CAST(NULL AS STRING), CAST(NULL AS STRING),
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'INTERNAL_TRANSFORMATION');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#INTERNAL_ANALYTICS#v1', 'mock', 'INTERNAL_ANALYTICS', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), false, CAST(NULL AS STRING), CAST(NULL AS STRING),
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'INTERNAL_ANALYTICS');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#HISTORICAL_RETENTION#v1', 'mock', 'HISTORICAL_RETENTION', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), false, CAST(NULL AS STRING), CAST(NULL AS STRING),
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'HISTORICAL_RETENTION');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#PUBLIC_LISTINGS#v1', 'mock', 'PUBLIC_LISTINGS', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), true, 'Mock Source', 'https://example.invalid',
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'PUBLIC_LISTINGS');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#PUBLIC_JSON_REDISTRIBUTION#v1', 'mock', 'PUBLIC_JSON_REDISTRIBUTION', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), true, 'Mock Source', 'https://example.invalid',
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'PUBLIC_JSON_REDISTRIBUTION');

INSERT INTO joblens.test.metadata_source_permissions
  (permission_id, source_id, permission_type, permission_status, effective_from, effective_to,
   retention_days, attribution_required, attribution_text, attribution_url, evidence_reference,
   permission_version, created_at, updated_at)
SELECT 'mock#CDN_DISTRIBUTION#v1', 'mock', 'CDN_DISTRIBUTION', 'APPROVED', TIMESTAMP '2026-01-01 00:00:00',
       CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), true, 'Mock Source', 'https://example.invalid',
       'phase8-synthetic-fixture-no-external-authorization', 1, current_timestamp(), current_timestamp()
WHERE NOT EXISTS (SELECT 1 FROM joblens.test.metadata_source_permissions
                  WHERE source_id = 'mock' AND permission_type = 'CDN_DISTRIBUTION');
