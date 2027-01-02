-- 04_create_metadata_tables.sql
-- Twelve JobLens metadata control-plane tables. Infrastructure provisioning (mode A).
-- Idempotent: CREATE TABLE IF NOT EXISTS only. Never CREATE OR REPLACE, never DROP.
-- This file is the SINGLE SOURCE OF TRUTH for the metadata schemas.
--   - Production tables: joblens.metadata.<table>            (created by this file as-is)
--   - Test equivalents:   joblens.test.metadata_<table>       (created by re-executing this
--     file's statements with the prefix joblens.metadata. rewritten to joblens.test.metadata_
--     - driver: 05_seed_metadata.py --ddl test). No hand-maintained copies.
-- Design rules: one column per line; no partitioning (small tables); explicit NOT NULL;
-- named CHECK constraints are added via ALTER statements in the CONSTRAINTS SECTION at the
-- end of this file (this runtime rejects inline CHECK inside CREATE TABLE bodies with
-- ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED, but enforces ALTER ADD CONSTRAINT);
-- Delta PRIMARY KEY / FOREIGN KEY declarations are NOT used for
-- enforcement (Delta does not enforce PK/FK uniqueness or referential integrity) - business
-- keys are documented and enforced by write logic, MERGE conditions and validation queries.
-- All timestamps UTC. Column names never contain credential-bearing fields (see 06).

-- ============================================================================
-- TABLE 01 - source_config
-- Grain: one row per supported data source. Business key: source_id.
-- Write strategy: insert on first registration; MERGE on config change; NEVER reset by seeds.
-- Downstream: fetch/preflight tasks (Phase 4), permission/budget evaluation.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.source_config (
  source_id STRING NOT NULL COMMENT 'Stable lowercase source identifier (e.g. adzuna). Business key.',
  source_name STRING NOT NULL COMMENT 'Human-readable source name.',
  source_type STRING NOT NULL COMMENT 'Integration type. MVP: REST_API only.',
  adapter_name STRING NOT NULL COMMENT 'Python adapter class/module that talks to this source.',
  base_endpoint STRING NOT NULL COMMENT 'Public base URL WITHOUT credentials, keys or query strings.',
  is_enabled BOOLEAN NOT NULL COMMENT 'Operational switch. Disabled source can never be ingested from.',
  default_page_size INT NOT NULL COMMENT 'Results requested per API page by default.',
  maximum_page_size INT NOT NULL COMMENT 'Platform-side hard cap on page size (safety, not an account limit).',
  default_lookback_days INT NOT NULL COMMENT 'Default fetch window in days for incremental ingestion.',
  request_timeout_seconds INT NOT NULL COMMENT 'Per-request HTTP timeout.',
  configuration_version INT NOT NULL COMMENT 'Monotonic source config version; bumped on every change.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Supported data sources and source-level operational configuration. Grain: one row per source. Business key: source_id. Enabling a source here never overrides permissions or budgets.';

-- ============================================================================
-- TABLE 02 - source_permissions
-- Grain: one row per (source_id, permission_type, permission_version). Business key: the same triple.
-- Write strategy: append-only versions (MERGE insert on new permission_version). Never UPDATE in place;
-- history is preserved. Seeds must not reactivate or overwrite manual rows (insert-only MERGE).
-- Downstream: permissions.py evaluation; every gate (fetch, persist, publish) consults it.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.source_permissions (
  permission_id STRING NOT NULL COMMENT 'Deterministic id: source_id#permission_type#v<version>.',
  source_id STRING NOT NULL COMMENT 'Source this grant belongs to.',
  permission_type STRING NOT NULL COMMENT 'Independent authorization scope (see constraint).',
  permission_status STRING NOT NULL COMMENT 'PENDING / APPROVED / DENIED / REVOKED.',
  effective_from TIMESTAMP NOT NULL COMMENT 'UTC start of the interval this record covers.',
  effective_to TIMESTAMP COMMENT 'UTC end of interval; NULL = open-ended.',
  retention_days INT COMMENT 'Maximum days of retained raw data allowed by this grant, if specified.',
  attribution_required BOOLEAN NOT NULL COMMENT 'Whether outputs under this grant must carry attribution.',
  attribution_text STRING COMMENT 'Required attribution text, when attribution_required.',
  attribution_url STRING COMMENT 'Required attribution link, when attribution_required.',
  evidence_reference STRING COMMENT 'Reference to written approval evidence. NULL on seeded PENDING rows - never fabricated.',
  permission_version INT NOT NULL COMMENT 'Monotonic version of this source+permission_type grant.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Independent authorization decisions per source and processing activity. Grain: one row per (source, permission_type, permission_version). Evaluation rules: missing=denied, unknown=denied, expired=denied, revoked=denied, conflicting overlapping approved intervals=denied; only an unexpired explicit APPROVED record with evidence grants.';

-- ============================================================================
-- TABLE 03 - country_config
-- Grain: one row per (source_id, country_code). Business key: the same pair.
-- Write strategy: insert on first registration; MERGE on change; seeds insert-only.
-- Downstream: fetch scope resolution (Phase 4), silver currency context (Phase 5).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.country_config (
  source_id STRING NOT NULL COMMENT 'Source this country support belongs to.',
  country_code STRING NOT NULL COMMENT 'Internal ISO-3166 alpha-2 code, uppercase (e.g. GB).',
  country_name STRING NOT NULL COMMENT 'Display name of the country.',
  source_country_code STRING NOT NULL COMMENT 'Country code exactly as the source API expects it (e.g. gb).',
  default_currency STRING NOT NULL COMMENT 'Configuration context only - NOT an assertion that all source salaries use it.',
  is_enabled BOOLEAN NOT NULL COMMENT 'Whether this country is in processing scope.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Source-specific country support and processing scope. Grain: one row per (source, country). Enabling a country does NOT enable external API calls; permissions and budgets gate that independently.';

-- ============================================================================
-- TABLE 04 - role_aliases
-- Grain: one row per (dictionary_version, normalized_alias). Business key: the same pair.
-- Write strategy: versioned append (a new dictionary_version inserts new rows; old versions are
-- preserved, never deleted or overwritten). Seeds are insert-only MERGE.
-- Downstream: fetch search-term selection (Phase 4), title classification (Phase 5).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.role_aliases (
  role_id STRING NOT NULL COMMENT 'Canonical lowercase role identifier (e.g. data_engineer).',
  canonical_role_name STRING NOT NULL COMMENT 'Canonical display name (e.g. Data Engineer).',
  alias STRING NOT NULL COMMENT 'Job-title alias as it may appear in source data.',
  normalized_alias STRING NOT NULL COMMENT 'Deterministic lowercase normalized form of alias.',
  match_type STRING NOT NULL COMMENT 'EXACT = full title equality; CONTAINS = substring in title (word-boundary rules applied at use, Phase 5).',
  matching_priority INT NOT NULL COMMENT 'Higher wins when several aliases match the same title.',
  is_search_term BOOLEAN NOT NULL COMMENT 'TRUE only for aliases eligible as API search terms. Classification aliases are NEVER sent as API searches.',
  is_enabled BOOLEAN NOT NULL COMMENT 'Whether this alias participates in matching.',
  dictionary_version INT NOT NULL COMMENT 'Role dictionary version; older versions preserved.',
  effective_from TIMESTAMP NOT NULL COMMENT 'UTC start of validity of this alias row.',
  effective_to TIMESTAMP COMMENT 'UTC end of validity; NULL = open-ended.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Mapping of job titles to canonical role ids, versioned. Grain: one row per (dictionary_version, normalized_alias). Search terms are separated from classification aliases: only is_search_term=TRUE aliases are ever used for API queries.';

-- ============================================================================
-- TABLE 05 - skill_dictionary
-- Grain: one row per (dictionary_version, normalized_alias). Business key: the same pair.
-- Write strategy: versioned append; older dictionary_version rows preserved (extraction results
-- are recomputed per version in Phase 5, never fabricated as source changes). Seeds insert-only.
-- Downstream: skill extraction (Phase 5), skill_demand gold table (Phase 6).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.skill_dictionary (
  skill_id STRING NOT NULL COMMENT 'Canonical lowercase skill identifier (e.g. apache_spark).',
  canonical_skill_name STRING NOT NULL COMMENT 'Canonical display name (e.g. Apache Spark).',
  skill_category STRING NOT NULL COMMENT 'Curated category (e.g. Programming Languages).',
  alias STRING NOT NULL COMMENT 'Alias as it may appear in job text.',
  normalized_alias STRING NOT NULL COMMENT 'Deterministic lowercase normalized form of alias.',
  match_type STRING NOT NULL COMMENT 'EXACT (word-boundary equality) or CONTAINS; Phase 5 applies longest-match-first within enabled aliases.',
  matching_priority INT NOT NULL COMMENT 'Tie-breaker priority for longest-match-first extraction.',
  dictionary_version INT NOT NULL COMMENT 'Skill dictionary version; older versions preserved for reproducibility.',
  is_enabled BOOLEAN NOT NULL COMMENT 'Whether this alias participates in matching.',
  effective_from TIMESTAMP NOT NULL COMMENT 'UTC start of validity.',
  effective_to TIMESTAMP COMMENT 'UTC end of validity; NULL = open-ended.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Versioned technical skill definitions and matching aliases for extraction. Grain: one row per (dictionary_version, normalized_alias). Distinct canonical ids prevent SQL/NoSQL, Java/JavaScript, Spark/PySpark, Git/GitHub confusion; exact word-boundary behavior is implemented by the Phase 5 extractor, not by this table.';

-- ============================================================================
-- TABLE 06 - api_request_budget
-- Grain: one row per (source_id, budget_identity, budget_window). Business key: the same triple.
-- Write strategy: reservation-then-consumption updates (future Phase 4); seeds insert-only and
-- never reset counters. request_limit NULL = UNKNOWN limit -> must BLOCK requests (fail closed).
-- Downstream: 03_fetch_source budget guard (Phase 4).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.api_request_budget (
  budget_id STRING NOT NULL COMMENT 'Deterministic id: source_id#budget_identity#window.',
  source_id STRING NOT NULL COMMENT 'Source this budget belongs to.',
  budget_identity STRING NOT NULL COMMENT 'Credential/account identity the limit applies to. Placeholder identity for Adzuna (shared account, limits undocumented).',
  budget_window STRING NOT NULL COMMENT 'PER_MINUTE / DAILY / MONTHLY.',
  window_start TIMESTAMP COMMENT 'UTC window start, when windowed.',
  window_end TIMESTAMP COMMENT 'UTC window end (inclusive of activity before it).',
  request_limit INT COMMENT 'Maximum requests allowed in the window. NULL = UNKNOWN -> blocks. Never invented.',
  reserved_requests INT NOT NULL COMMENT 'Requests reserved but not yet finalized (crash-safe accounting).',
  consumed_requests INT NOT NULL COMMENT 'Requests definitively consumed, including retries.',
  approved_test_calls_remaining INT NOT NULL COMMENT 'Remaining explicitly approved live test calls. 0 = none authorized.',
  is_enabled BOOLEAN NOT NULL COMMENT 'Whether this budget row may authorize requests at all.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.',
  attempt_states MAP<STRING, STRING> COMMENT 'Run/request/attempt key to reserved, consumed or released state and count.'
)
COMMENT 'API request consumption control. Grain: one row per (source, budget_identity, budget_window). Unknown limits block requests (request_limit NULL). Every HTTP attempt, including retries, must consume a reservation. Shared-credential budgets account usage across projects by budget_identity; SkillSignal is NOT modified to participate.';

-- ============================================================================
-- TABLE 07 - pipeline_runs
-- Grain: one row per logical run_id. Business key: run_id. A logical run may have multiple
-- execution attempts (retries) without duplicating this record; attempt detail lives in
-- query_manifests and the job system. MVP scope: one run row covers one (source, country,
-- role) scope - multi-source runs get separate run_ids; extension documented in metadata_framework.md.
-- Write strategy: INSERT at 02_initialize_run; status/counter updates at finalize (Phase 8).
-- Status transitions (enforced by task logic, not just the CHECK): CREATED->RUNNING->
--   {SUCCESS|PARTIAL|FAILED|CANCELLED}; BLOCKED is terminal-for-now (permission/budget denial).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.pipeline_runs (
  run_id STRING NOT NULL COMMENT 'Logical run identifier (UUID). Business key.',
  pipeline_name STRING NOT NULL COMMENT 'Pipeline that owns the run (e.g. nightly_market_snapshot).',
  environment STRING NOT NULL COMMENT 'test or production - persisted with the run, never inferred.',
  run_mode STRING NOT NULL COMMENT 'SCHEDULED / MANUAL / BACKFILL / RECOVERY.',
  source_id STRING COMMENT 'Source scope of this run, when applicable.',
  country_code STRING COMMENT 'Country scope, when applicable.',
  role_id STRING COMMENT 'Role scope, when applicable.',
  scope_id STRING COMMENT 'Canonical scope string source:country:role when all three apply.',
  status STRING NOT NULL COMMENT 'CREATED / RUNNING / SUCCESS / PARTIAL / FAILED / CANCELLED / BLOCKED.',
  started_at TIMESTAMP COMMENT 'UTC start of execution.',
  completed_at TIMESTAMP COMMENT 'UTC completion of the logical run (null while running).',
  duration_ms BIGINT COMMENT 'Wall-clock duration of the logical run in milliseconds.',
  requests_attempted INT COMMENT 'Number of HTTP attempts issued by this run (matches query_manifests rows).',
  records_received INT COMMENT 'Raw records received from the source.',
  records_inserted INT COMMENT 'New business records inserted.',
  records_updated INT COMMENT 'Existing business records updated.',
  records_unchanged INT COMMENT 'Unchanged observations (also counted in posting_observations).',
  records_quarantined INT COMMENT 'Records rejected to quarantine.',
  snapshot_id STRING COMMENT 'Snapshot produced by this run, when applicable.',
  transformation_version INT COMMENT 'Silver transformation code version.',
  dictionary_version INT COMMENT 'Skill/role dictionary version used.',
  error_code STRING COMMENT 'Terminal error classification, if failed.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.',
  dictionary_reference_time TIMESTAMP COMMENT 'UTC instant used with dictionary_version for Silver role and skill resolution. NULL for legacy and non-Silver runs.'
)
COMMENT 'Logical pipeline run registry. Grain: one row per run_id; execution attempts are separate (query_manifests + job system retries never duplicate this row). MVP: one run covers one source+country+role scope; multi-source orchestration reuses the model via separate runs.';

-- ============================================================================
-- TABLE 08 - query_manifests
-- Grain: one row per HTTP request attempt. Business key: (request_id, attempt_number).
-- Write strategy: append-only; retries are NEW rows with retry_of_request_id lineage - attempts are
-- never overwritten. Replaces the former request_failures table (Phase 2 consolidation).
-- Distinction from Bronze request_context: request_params here = allowlisted per-attempt call
-- parameters (country alias, page, lookback); Bronze request_context additionally carries run_id
-- and the ingestion envelope of the persisted payload. No credentials in either.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.query_manifests (
  request_id STRING NOT NULL COMMENT 'Identifier of the logical request (stable across its retries).',
  run_id STRING NOT NULL COMMENT 'Logical run that issued the request.',
  source_id STRING NOT NULL COMMENT 'Source called.',
  scope_id STRING COMMENT 'Canonical scope string of the call, when applicable.',
  request_sequence INT NOT NULL COMMENT 'Order of the logical request within the run (1-based).',
  attempt_number INT NOT NULL COMMENT '1-based attempt of this request (retries increment it).',
  retry_of_request_id STRING COMMENT 'For retries: the request_id this attempt belongs to (lineage).',
  request_params VARIANT COMMENT 'Allowlisted call parameters only (country alias, page, lookback, results). NEVER keys, app ids, auth headers, credentials or credential-bearing URLs.',
  request_started_at TIMESTAMP NOT NULL COMMENT 'UTC attempt start.',
  request_completed_at TIMESTAMP COMMENT 'UTC attempt completion.',
  http_status INT COMMENT 'HTTP status code returned, when a response was received.',
  request_status STRING NOT NULL COMMENT 'PENDING / SUCCESS / FAILED / BLOCKED / SKIPPED.',
  records_received INT COMMENT 'Records returned by this attempt.',
  duration_ms BIGINT COMMENT 'Attempt duration in milliseconds.',
  error_code STRING COMMENT 'Safe error classification (no raw exception text).',
  retry_after_seconds INT COMMENT 'Server-advised retry delay (e.g. from Retry-After on 429).',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.'
)
COMMENT 'Every individual API request attempt, successful and failed, with retry lineage. Grain: one row per attempt, key (request_id, attempt_number). Append-only; failures are rows here, not a separate table. request_params is allowlisted and credential-free.';

-- ============================================================================
-- TABLE 09 - checkpoints
-- Grain: one row per (source_id, country_code, role_id) processing scope. Business key: the triple;
-- checkpoint_id is its canonical string form source:country:role (also scope_id elsewhere).
-- Write strategy: conditional update (Phase 4): advance ONLY after the full window is persisted
-- AND validated; partial runs leave the previous checkpoint untouched; replaying the same
-- successful run_id is a no-op. Watermark = completion of a verified full window, NOT max(published_at).
-- Late arrivals are covered by overlap_seconds lookback re-fetch (see metadata_framework.md).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.checkpoints (
  checkpoint_id STRING NOT NULL COMMENT 'Canonical scope string source:country:role. Mirrors the business key.',
  source_id STRING NOT NULL COMMENT 'Checkpoint scope: source.',
  country_code STRING NOT NULL COMMENT 'Checkpoint scope: country.',
  role_id STRING NOT NULL COMMENT 'Checkpoint scope: role.',
  scope_id STRING NOT NULL COMMENT 'Duplicate of checkpoint_id for uniform joins; kept in sync by the writer.',
  last_successful_run_id STRING COMMENT 'Run that produced the last fully verified coverage.',
  last_successful_watermark TIMESTAMP COMMENT 'UTC end of the last complete, verified processing window.',
  last_complete_window_start TIMESTAMP COMMENT 'UTC start of that window.',
  last_complete_window_end TIMESTAMP COMMENT 'UTC end of that window (equals the watermark).',
  overlap_seconds INT COMMENT 'Lookback overlap applied on the next run for late-arriving postings.',
  checkpoint_version INT NOT NULL COMMENT 'Advances by 1 on every real checkpoint advance (guards replay no-ops).',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Incremental processing progress per (source, country, role) scope. Grain: one row per scope. A checkpoint only advances after the entire window is persisted and validated; failed or partial runs preserve the previous checkpoint; max(published_at) is never used as proof of coverage.';

-- ============================================================================
-- TABLE 10 - posting_observations
-- Grain: one row per (run_id, posting_key). Business key: the same pair.
-- Write strategy: insert-only MERGE on the key - a posting returned by several aliases or pages
-- within one run is recorded ONCE. Only the first request_id that surfaced it is kept in this MVP;
-- full multi-request lineage, if ever needed, belongs in a future detail table (documented in
-- metadata_framework.md), not in this grain.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.posting_observations (
  run_id STRING NOT NULL COMMENT 'Logical run that observed the posting.',
  posting_key STRING NOT NULL COMMENT 'Business identity source:country:source_job_id.',
  source_id STRING NOT NULL COMMENT 'Source of the posting.',
  observed_at TIMESTAMP NOT NULL COMMENT 'UTC observation time within the run.',
  observed_payload_hash STRING COMMENT 'Payload hash at observation time (change detection without re-storing payloads).',
  observation_status STRING NOT NULL COMMENT 'NEW / CHANGED / UNCHANGED vs previously observed state.',
  request_id STRING COMMENT 'First request that surfaced this posting in the run.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  observation_order INT COMMENT 'Zero-based position of the winning record within the run. NULL for legacy observations without authoritative position evidence.'
)
COMMENT 'Postings observed per run without re-storing payloads. Grain: one row per (run_id, posting_key); duplicates from multiple aliases or pages collapse to one observation. NEW/CHANGED/UNCHANGED status feeds market_trends first_seen_at semantics (Phase 6).';

-- ============================================================================
-- TABLE 11 - data_quality_results
-- Grain: one row per executed quality check (quality_result_id = run_id#check_id#table).
-- Write strategy: append per run. No raw records are ever stored here - only counts,
-- expected/actual scalar values and safe error codes.
-- Gate policy (enforced by task logic): CRITICAL+FAIL blocks downstream processing and
-- publication; WARNING+FAIL is recorded and reported; INFO never blocks.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.data_quality_results (
  quality_result_id STRING NOT NULL COMMENT 'Deterministic id: run_id#check_id#table_name.',
  run_id STRING NOT NULL COMMENT 'Logical run that executed the check.',
  layer STRING NOT NULL COMMENT 'Layer the check ran on: bronze / silver / gold / snapshot.',
  table_name STRING NOT NULL COMMENT 'Table the check ran on.',
  check_id STRING NOT NULL COMMENT 'Stable check identifier (e.g. DQ-01).',
  check_name STRING NOT NULL COMMENT 'Human-readable check description.',
  severity STRING NOT NULL COMMENT 'INFO / WARNING / CRITICAL.',
  expected_value STRING COMMENT 'Expected scalar value or rule description.',
  actual_value STRING COMMENT 'Observed scalar value.',
  failed_record_count BIGINT COMMENT 'Number of records that violated the check.',
  result_status STRING NOT NULL COMMENT 'PASS / FAIL / SKIPPED / ERROR.',
  checked_at TIMESTAMP NOT NULL COMMENT 'UTC execution time of the check.',
  error_code STRING COMMENT 'Safe error classification when result_status = ERROR.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.'
)
COMMENT 'Execution evidence of automated data quality checks. Grain: one row per executed check. CRITICAL failures block downstream processing and publication; no sensitive raw records are stored - only aggregates and safe codes.';

-- ============================================================================
-- TABLE 12 - snapshot_registry
-- Grain: one row per snapshot_id. Business key: snapshot_id.
-- Write strategy: conditional state machine (Phase 7): CREATED->BUILDING->VALIDATING->
--   VALIDATED->PUBLISHED; FAILED/EXPIRED/REVOKED/SUPERSEDED are terminal or expiry states.
--   A snapshot can only become PUBLISHED after VALIDATED and after applicable permissions;
--   rollback may restore a SUPERSEDED but NEVER an EXPIRED or REVOKED snapshot.
--   previous_snapshot_id forms the chain.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.metadata.snapshot_registry (
  snapshot_id STRING NOT NULL COMMENT 'Snapshot identifier (business key).',
  run_id STRING NOT NULL COMMENT 'Logical run that generated the snapshot.',
  schema_version INT NOT NULL COMMENT 'Public snapshot contract version (see contracts/).',
  source_scope STRING COMMENT 'Canonical scope description the snapshot covers.',
  snapshot_status STRING NOT NULL COMMENT 'Lifecycle state (see constraint).',
  generated_at TIMESTAMP COMMENT 'UTC generation completion.',
  validated_at TIMESTAMP COMMENT 'UTC validation completion - mandatory before PUBLISHED.',
  published_at TIMESTAMP COMMENT 'UTC publication (public pointer swap).',
  expires_at TIMESTAMP COMMENT 'UTC expiry after which the snapshot must not be served.',
  manifest_path STRING COMMENT 'Storage path of the snapshot manifest.',
  manifest_checksum STRING COMMENT 'Checksum of the manifest (integrity).',
  record_count BIGINT COMMENT 'Number of posting records in the snapshot.',
  total_bytes BIGINT COMMENT 'Uncompressed snapshot size in bytes.',
  compressed_bytes BIGINT COMMENT 'Compressed snapshot size in bytes.',
  previous_snapshot_id STRING COMMENT 'Prior published snapshot (rollback chain).',
  permission_version INT COMMENT 'Permission evaluation version used at build time.',
  error_code STRING COMMENT 'Safe error classification on FAILED.',
  created_at TIMESTAMP NOT NULL COMMENT 'UTC row creation time.',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC last modification time.'
)
COMMENT 'Snapshot lifecycle registry: generation, validation, publication, rollback metadata. Grain: one row per snapshot_id. PUBLISHED requires prior VALIDATED plus applicable permissions; rollback never restores expired or revoked snapshots. Phase 3 creates the table only - no real snapshots.';

-- ============================================================================
-- CONSTRAINTS SECTION
-- This runtime rejects CHECK constraints inline in CREATE TABLE bodies
-- (ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED) but enforces
-- ALTER TABLE ... ADD CONSTRAINT <name> CHECK (...). The DDL driver executes this
-- section idempotently: DELTA_CONSTRAINT_ALREADY_EXISTS is treated as a safe no-op.
-- ============================================================================
ALTER TABLE joblens.metadata.source_config ADD CONSTRAINT valid_source_config CHECK (
  default_page_size > 0
  AND maximum_page_size >= default_page_size
  AND default_lookback_days > 0
  AND request_timeout_seconds > 0
  AND configuration_version > 0
  AND source_type IN ('REST_API'));

ALTER TABLE joblens.metadata.source_permissions ADD CONSTRAINT valid_permission CHECK (
  permission_status IN ('PENDING','APPROVED','DENIED','REVOKED')
  AND permission_type IN (
    'API_ACCESS','RAW_STORAGE','HISTORICAL_RETENTION','INTERNAL_TRANSFORMATION','INTERNAL_ANALYTICS',
    'PUBLIC_LISTINGS','PUBLIC_JSON_REDISTRIBUTION','PUBLIC_AGGREGATES','PUBLIC_SALARY_DATA',
    'PUBLIC_SKILL_ANALYTICS','CDN_DISTRIBUTION')
  AND (effective_to IS NULL OR effective_to >= effective_from)
  AND permission_version > 0);

ALTER TABLE joblens.metadata.country_config ADD CONSTRAINT valid_country_codes CHECK (
  country_code = upper(country_code) AND length(country_code) = 2
  AND source_country_code = lower(source_country_code) AND length(source_country_code) = 2);

ALTER TABLE joblens.metadata.role_aliases ADD CONSTRAINT valid_role_alias CHECK (
  match_type IN ('EXACT','CONTAINS')
  AND matching_priority > 0
  AND dictionary_version > 0
  AND (effective_to IS NULL OR effective_to >= effective_from));

ALTER TABLE joblens.metadata.skill_dictionary ADD CONSTRAINT valid_skill_alias CHECK (
  match_type IN ('EXACT','CONTAINS')
  AND matching_priority > 0
  AND dictionary_version > 0
  AND (effective_to IS NULL OR effective_to >= effective_from));

ALTER TABLE joblens.metadata.api_request_budget ADD CONSTRAINT valid_budget CHECK (
  budget_window IN ('PER_MINUTE','DAILY','MONTHLY')
  AND reserved_requests >= 0
  AND consumed_requests >= 0
  AND approved_test_calls_remaining >= 0
  AND (request_limit IS NULL OR request_limit > 0)
  AND (window_end IS NULL OR window_start IS NULL OR window_end >= window_start));

ALTER TABLE joblens.metadata.pipeline_runs ADD CONSTRAINT valid_pipeline_run CHECK (
  environment IN ('test','production')
  AND run_mode IN ('SCHEDULED','MANUAL','BACKFILL','RECOVERY')
  AND status IN ('CREATED','RUNNING','SUCCESS','PARTIAL','FAILED','CANCELLED','BLOCKED')
  AND (duration_ms IS NULL OR duration_ms >= 0)
  AND (completed_at IS NULL OR started_at IS NULL OR completed_at >= started_at)
  AND (requests_attempted IS NULL OR requests_attempted >= 0)
  AND (records_received IS NULL OR records_received >= 0)
  AND (records_inserted IS NULL OR records_inserted >= 0)
  AND (records_updated IS NULL OR records_updated >= 0)
  AND (records_unchanged IS NULL OR records_unchanged >= 0)
  AND (records_quarantined IS NULL OR records_quarantined >= 0));

ALTER TABLE joblens.metadata.query_manifests ADD CONSTRAINT valid_query_manifest CHECK (
  request_sequence > 0
  AND attempt_number > 0
  AND request_status IN ('PENDING','SUCCESS','FAILED','BLOCKED','SKIPPED')
  AND (http_status IS NULL OR http_status >= 100)
  AND (records_received IS NULL OR records_received >= 0)
  AND (duration_ms IS NULL OR duration_ms >= 0)
  AND (retry_after_seconds IS NULL OR retry_after_seconds >= 0)
  AND (request_completed_at IS NULL OR request_completed_at >= request_started_at));

ALTER TABLE joblens.metadata.checkpoints ADD CONSTRAINT valid_checkpoint CHECK (
  checkpoint_version > 0
  AND (overlap_seconds IS NULL OR overlap_seconds >= 0)
  AND (last_complete_window_end IS NULL OR last_complete_window_start IS NULL
       OR last_complete_window_end >= last_complete_window_start)
  AND (last_successful_watermark IS NULL OR last_complete_window_end IS NULL
       OR last_successful_watermark = last_complete_window_end));

ALTER TABLE joblens.metadata.posting_observations ADD CONSTRAINT valid_observation CHECK (
  observation_status IN ('NEW','CHANGED','UNCHANGED'));

ALTER TABLE joblens.metadata.data_quality_results ADD CONSTRAINT valid_quality_result CHECK (
  layer IN ('bronze','silver','gold','snapshot')
  AND severity IN ('INFO','WARNING','CRITICAL')
  AND result_status IN ('PASS','FAIL','SKIPPED','ERROR')
  AND (failed_record_count IS NULL OR failed_record_count >= 0));

ALTER TABLE joblens.metadata.snapshot_registry ADD CONSTRAINT valid_snapshot_registry CHECK (
  schema_version > 0
  AND snapshot_status IN ('CREATED','BUILDING','VALIDATING','VALIDATED','PUBLISHED','FAILED','EXPIRED','REVOKED','SUPERSEDED')
  AND (record_count IS NULL OR record_count >= 0)
  AND (total_bytes IS NULL OR total_bytes >= 0)
  AND (compressed_bytes IS NULL OR compressed_bytes >= 0)
  AND (expires_at IS NULL OR published_at IS NULL OR expires_at >= published_at));

