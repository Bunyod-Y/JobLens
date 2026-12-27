-- 09_create_silver_tables.sql
-- JobLens Silver + quarantine infrastructure (Phase 5). Provisioning (mode A).
-- Idempotent: CREATE TABLE IF NOT EXISTS only; never CREATE OR REPLACE, never DROP.
-- Named CHECK constraints live in the CONSTRAINTS SECTION at the end (this runtime
-- rejects inline CHECK inside CREATE TABLE bodies with
-- ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED, but enforces ALTER ADD
-- CONSTRAINT); duplicate application raises DELTA_CONSTRAINT_ALREADY_EXISTS which
-- the driver treats as a safe no-op.
--
-- SINGLE SOURCE OF TRUTH for the Silver schemas:
--   production tables : joblens.silver.<table>, joblens.quarantine.<table>
--   test equivalents  : joblens.test.silver_<table>, joblens.test.quarantine_<table>
--     generated from THIS file by prefix substitution (joblens.silver. ->
--     joblens.test.silver_ AND joblens.quarantine. -> joblens.test.quarantine_).
--     NOTE: data_platform/shared/sql_utils.py run_sql_file substitutes ONE layer
--     prefix per call; this file spans two layers, so the Phase 5 driver performs
--     both substitutions and reuses split_statements() + the same no-op rule.
--     No hand-maintained copies - schema alignment is enforced by SL-35.
--
-- Authorization (Phase 5): create the four approved tables EMPTY in production.
-- Production business rows are prohibited until the approved live pilot (Phase 10).
-- SCD semantics:
--   job_postings          = current state (one row per posting_key). Business
--                           attributes change in place; observation metadata
--                           (last_seen_at, latest run/hash/order, processed_at)
--                           refreshes on every processed observation.
--   job_postings_history = SCD Type 2. One row per distinct business state per
--                           posting, half-open validity [valid_from, valid_to),
--                           final version open-ended (valid_to NULL, is_current
--                           true). Validity is OBSERVED change time: the Bronze
--                           ingested_at of the first event carrying a distinct
--                           business_hash, ordered deterministically by
--                           (ingested_at, observation_order, run_id) - the mirror
--                           of the Bronze recency guard. Publication timestamps
--                           are NEVER used as version boundaries.
--   job_skills           = current posting-to-skill relationships per dictionary
--                           version; fully recomputable per posting_key.
--   quarantine.rejected_postings = durable rejection evidence. References Bronze
--                           rows by (run_id, payload_hash); never copies payloads.

-- ============================================================================
-- TABLE 01 - silver.job_postings (current business state)
-- Grain: one row per accepted posting business identity (posting_key).
-- Business key: posting_key = source:country:source_job_id.
-- Write strategy: one batch MERGE per Silver processing run. MATCHED + changed
--   business_hash -> full business-column update; MATCHED + unchanged ->
--   observation-metadata refresh only (last_seen_at, latest run/hash/order,
--   processed_at, transformation/dictionary versions, quality_flags);
--   NOT MATCHED -> INSERT. first_seen_at is set on insert and never rewritten.
-- record_status: ACTIVE = parsed, valid, in target role scope (Gold-eligible);
--   OUT_OF_SCOPE = parsed and valid but matched no role alias (kept for audit,
--   excluded from Gold). Rejected records never appear here (quarantine instead).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.silver.job_postings (
  posting_key STRING NOT NULL COMMENT 'Business identity source:country:source_job_id. Business key.',
  source STRING NOT NULL COMMENT 'Source identifier (adzuna in production; mock sources in test).',
  source_job_id STRING NOT NULL COMMENT 'Source id exactly as received, normalized to string.',
  country_code STRING NOT NULL COMMENT 'ISO alpha-2 country code (uppercase), validated against metadata.country_config.',
  job_title STRING NOT NULL COMMENT 'Display title: trimmed, internal whitespace collapsed, source casing preserved.',
  normalized_title STRING NOT NULL COMMENT 'Matching form of the title: lowercase, whitespace collapsed, punctuation-collapsed. Never displayed.',
  role_id STRING COMMENT 'Canonical role id from metadata.role_aliases (dictionary-versioned). NULL = unmatched -> OUT_OF_SCOPE.',
  seniority_level STRING NOT NULL COMMENT 'intern|junior|mid|senior|lead|principal|unknown. Explicit title evidence only; missing evidence is unknown, never mid.',
  company_name STRING COMMENT 'Display company name as received (trimmed). NULL when the source provided none.',
  normalized_company_name STRING COMMENT 'Matching form of company: lowercase, whitespace collapsed. Legal-entity suffix preserved in job rules; NOT a merge of unrelated entities.',
  location_name STRING COMMENT 'Source location label as received, preserved verbatim for display.',
  region_name STRING COMMENT 'Region extracted only where reliably derivable; NULL when not.',
  city_name STRING COMMENT 'City extracted only where reliably derivable; NULL when not.',
  work_mode STRING NOT NULL COMMENT 'remote|hybrid|onsite|unknown. Classified from explicit evidence (title/location/authorized fields) with deterministic precedence; never guessed.',
  contract_time STRING COMMENT 'Employment time as evidenced by the source (e.g. full_time|part_time|contract); NULL when absent.',
  contract_type STRING COMMENT 'Employment type as evidenced by the source; NULL when absent.',
  salary_min DECIMAL(12,2) COMMENT 'Lower advertised bound as evidenced; NULL when absent. Never zero-filled.',
  salary_max DECIMAL(12,2) COMMENT 'Upper advertised bound as evidenced; NULL when absent. Never zero-filled.',
  salary_currency STRING COMMENT 'Currency as evidenced by the source (uppercase ISO-4217-like); never inferred from country.',
  salary_period STRING COMMENT 'annual|monthly|weekly|daily|hourly as evidenced by the source; never inferred from currency or magnitude.',
  salary_is_predicted BOOLEAN COMMENT 'TRUE when the source marks the salary as predicted (1/"1"/true); FALSE when explicitly not; NULL when unknown/unsupported.',
  salary_midpoint DECIMAL(12,2) COMMENT 'Computed ONLY when both bounds are known and positive, min<=max, currency AND period are established. NULL otherwise.',
  salary_is_valid BOOLEAN COMMENT 'NULL = no salary data at all; TRUE = present and consistent; FALSE = present but invalid (flagged in quality_flags, posting retained).',
  original_url STRING COMMENT 'Source-provided listing URL (Type-1 refreshed lineage; excluded from business_hash so tracking-parameter changes never fabricate business versions).',
  published_at TIMESTAMP COMMENT 'Source publication timestamp when parseable; NULL otherwise. Never used as SCD2 validity.',
  first_seen_at TIMESTAMP NOT NULL COMMENT 'UTC time of the first processed observation of this posting_key (set once, never rewritten).',
  last_seen_at TIMESTAMP NOT NULL COMMENT 'UTC time of the latest processed observation, including UNCHANGED observations.',
  latest_source_run_id STRING NOT NULL COMMENT 'Bronze run that produced the latest observation.',
  latest_payload_hash STRING NOT NULL COMMENT 'Payload hash of the latest observed version (source lineage, not business identity).',
  source_observation_order INT NOT NULL COMMENT 'Observation position within latest_source_run_id (deterministic ordering tie-break).',
  business_hash STRING NOT NULL COMMENT 'SHA-256 over the canonical JSON of the tracked business attributes only (spec: data_platform/silver/standardization.py). Versioned; excludes run/processing lineage and Type-1 refreshed fields.',
  transformation_version INT NOT NULL COMMENT 'Version of the Silver transformation rules that produced this row (SL-T-SPEC).',
  dictionary_version INT NOT NULL COMMENT 'Version of role/skill dictionaries used when producing this row.',
  processed_at TIMESTAMP NOT NULL COMMENT 'UTC time this row was last processed by Silver.',
  quality_flags ARRAY<STRING> NOT NULL COMMENT 'Non-critical findings for this posting (e.g. SALARY_INVALID, SALARY_NOT_COMPUTABLE, LOCATION_PARTIAL, WORK_MODE_UNKNOWN, ROLE_UNMATCHED). Empty array = clean.',
  record_status STRING NOT NULL COMMENT 'ACTIVE = valid and in target role scope (Gold-eligible). OUT_OF_SCOPE = valid but unmatched role (audit only, excluded from Gold).'
)
COMMENT 'Current standardized business state per posting (SCD current table). Grain: one row per posting_key. MERGE on posting_key; business changes replace current attributes while history rows record every distinct business state; observation metadata refreshes on every processed observation. Empty in production until live ingestion is approved.';

-- ============================================================================
-- TABLE 02 - silver.job_postings_history (SCD Type 2)
-- Grain: one row per distinct business state (version) per posting_key.
-- Key: (posting_key, version_number) where version_number is 1-based in the
--   canonical event order (ingested_at, observation_order, run_id).
-- Validity: half-open [valid_from, valid_to). valid_from = Bronze ingested_at of
--   the first event carrying this distinct business_hash. The final version is
--   open-ended: valid_to NULL, is_current TRUE. Consecutive events with the SAME
--   business_hash (technical-only payload changes, replays, unchanged
--   observations) NEVER create versions. A->B->A = three versions.
-- Authoritative rebuild: for any affected posting_key the full version set is
--   recomputed from ALL Bronze events of that key in canonical order
--   (late-arriving observations included) - Bronze is the event log of record.
-- Absence of a posting from later observations NEVER closes a version.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.silver.job_postings_history (
  posting_key STRING NOT NULL COMMENT 'Business identity source:country:source_job_id.',
  version_number INT NOT NULL COMMENT '1-based version position within the posting, canonical event order (ingested_at, observation_order, run_id).',
  valid_from TIMESTAMP NOT NULL COMMENT 'Start of validity = Bronze ingested_at of the first event carrying this distinct business state (observed change time).',
  valid_to TIMESTAMP COMMENT 'End of validity (exclusive). NULL = open current version.',
  is_current BOOLEAN NOT NULL COMMENT 'TRUE only for the open final version (valid_to NULL). Exactly one per posting_key.',
  job_title STRING NOT NULL COMMENT 'Display title of this version.',
  normalized_title STRING NOT NULL COMMENT 'Matching form of the title in this version.',
  role_id STRING COMMENT 'Canonical role classification of this version; NULL = unmatched.',
  seniority_level STRING NOT NULL COMMENT 'Seniority classification of this version.',
  company_name STRING COMMENT 'Display company name of this version.',
  normalized_company_name STRING COMMENT 'Matching company form of this version.',
  location_name STRING COMMENT 'Location label of this version.',
  region_name STRING COMMENT 'Region of this version.',
  city_name STRING COMMENT 'City of this version.',
  work_mode STRING NOT NULL COMMENT 'Work mode classification of this version.',
  contract_time STRING COMMENT 'Employment time evidence of this version.',
  contract_type STRING COMMENT 'Employment type evidence of this version.',
  salary_min DECIMAL(12,2) COMMENT 'Lower salary bound of this version.',
  salary_max DECIMAL(12,2) COMMENT 'Upper salary bound of this version.',
  salary_currency STRING COMMENT 'Currency evidence of this version.',
  salary_period STRING COMMENT 'Period evidence of this version.',
  salary_is_predicted BOOLEAN COMMENT 'Predicted-salary evidence of this version.',
  salary_midpoint DECIMAL(12,2) COMMENT 'Midpoint of this version (only when computable).',
  salary_is_valid BOOLEAN COMMENT 'Salary validity of this version.',
  business_hash STRING NOT NULL COMMENT 'Business hash of this version (identity of the tracked business state).',
  effective_source_run_id STRING NOT NULL COMMENT 'Bronze run that first evidenced this business state.',
  effective_payload_hash STRING NOT NULL COMMENT 'Payload hash of the Bronze version that first evidenced this state.',
  effective_observation_order INT NOT NULL COMMENT 'Observation position within effective_source_run_id.',
  transformation_version INT NOT NULL COMMENT 'Transformation version that produced this history row.',
  dictionary_version INT NOT NULL COMMENT 'Dictionary version used when producing this history row.',
  processed_at TIMESTAMP NOT NULL COMMENT 'UTC time this history row was last processed by Silver.',
  record_status STRING NOT NULL COMMENT 'ACTIVE | OUT_OF_SCOPE, as classified in this version.'
)
COMMENT 'SCD Type 2 history of accepted posting business states. Grain: one row per distinct business state per posting (version_number). Half-open [valid_from, valid_to); final version open (valid_to NULL, is_current TRUE); validity is observed change time from Bronze events ordered by (ingested_at, observation_order, run_id); consecutive identical business states never create versions; per-key authoritative rebuild from Bronze. Empty in production until live ingestion is approved.';

-- ============================================================================
-- TABLE 03 - silver.job_skills (posting-to-skill relationships)
-- Grain: one row per (posting_key, skill_id, dictionary_version).
-- Current-state table: holds the skills detected in the CURRENT business state
--   of the posting under the given dictionary version. When a posting changes and
--   a previously detected skill is no longer evidenced by the available text, the
--   stale relationship is REMOVED here (prior states remain reproducible from
--   Bronze + dictionary version; no unhistorical demand claims are stored).
-- Matching: deterministic, dictionary-driven (metadata.skill_dictionary),
--   word-boundary alias matching, longest-alias-first within a skill,
--   matching_priority as tie-breaker across skills, one canonical relationship
--   per skill no matter how many aliases matched. Absence of a skill from an
--   incomplete description is NOT evidence of absence.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.silver.job_skills (
  posting_key STRING NOT NULL COMMENT 'Business identity source:country:source_job_id.',
  skill_id STRING NOT NULL COMMENT 'Canonical skill id from metadata.skill_dictionary (never a free-form token).',
  dictionary_version INT NOT NULL COMMENT 'Skill dictionary version used for detection.',
  matched_aliases ARRAY<STRING> NOT NULL COMMENT 'All dictionary aliases of this skill that matched the available authorized text in the current state (deduplicated, sorted).',
  detected_at TIMESTAMP NOT NULL COMMENT 'UTC time this skill was first detected for this posting (preserved across refreshes while continuously present).',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC time this relationship was last confirmed by a processed observation.'
)
COMMENT 'Current posting-to-skill relationships per dictionary version. Grain: one row per (posting_key, skill_id, dictionary_version). Dictionary-driven deterministic word-boundary alias matching; one canonical relationship per skill; stale relationships removed when no longer evidenced. Empty in production until live ingestion is approved.';

-- ============================================================================
-- TABLE 04 - quarantine.rejected_postings (rejection evidence)
-- Grain: one row per rejected record occurrence, idempotently keyed by
--   Silver rejection_id = run_id#payload_hash (a replayed run never
--   duplicates a rejection).
-- References Bronze by (run_id, payload_hash) when the record WAS persisted
--   (bronze_reference populated); identity-less records that were never
--   persisted use run_id#payload_hash#observation_order with bronze_reference NULL - no
--   fabricated Bronze references.
-- Rejection reasons (fixed taxonomy): MISSING_SOURCE_ID, MISSING_TITLE,
--   INVALID_COUNTRY, INVALID_POSTING_IDENTITY, UNRESOLVABLE_DUPLICATE,
--   UNSUPPORTED_PAYLOAD_STRUCTURE.
-- Resolution: a later valid version of the same posting flips resolution_status
--   to RESOLVED (idempotent - a corrected posting never keeps generating
--   duplicate UNRESOLVED rejections). Rejections are evidence, not payloads.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.quarantine.rejected_postings (
  rejection_id STRING NOT NULL COMMENT 'Replay-idempotent MERGE key. Silver uses run_id#payload_hash. Pre-Bronze evidence adds #observation_order.',
  run_id STRING NOT NULL COMMENT 'Bronze ingestion run in which the rejection was observed.',
  source STRING NOT NULL COMMENT 'Source identifier of the rejected record.',
  posting_key STRING COMMENT 'Business identity when derivable; NULL for identity-less records.',
  source_job_id STRING COMMENT 'Raw source id when present in the payload; NULL otherwise.',
  bronze_payload_hash STRING NOT NULL COMMENT 'Evidence hash of the rejected payload (always populated, even for never-persisted records).',
  bronze_reference STRING COMMENT 'Durable pointer to the Bronze row (bronze table:run_id:payload_hash) when the record was persisted; NULL when it never reached Bronze - never fabricated.',
  rejection_reason STRING NOT NULL COMMENT 'One of the fixed rejection taxonomy (see table comment).',
  failed_rule_ids ARRAY<STRING> NOT NULL COMMENT 'Rule ids that fired for this rejection (e.g. SL-VAL-002).',
  transformation_version INT NOT NULL COMMENT 'Transformation version that classified the rejection.',
  rejected_at TIMESTAMP NOT NULL COMMENT 'UTC time the rejection was recorded.',
  resolution_status STRING NOT NULL COMMENT 'UNRESOLVED | RESOLVED (a later valid version of the same posting resolves it).',
  resolved_at TIMESTAMP COMMENT 'UTC time the rejection was resolved; NULL while UNRESOLVED.'
)
COMMENT 'Rejected posting records with durable evidence. Grain: one row per rejected Bronze version or pre-Bronze rejection occurrence, keyed by rejection_id. References Bronze rows without copying payloads; identity-less never-persisted records keep their evidence hash with a NULL Bronze reference; resolution flips to RESOLVED when a later valid version of the same posting is accepted. Empty in production until live ingestion is approved.';

-- ============================================================================
-- CONSTRAINTS SECTION (ALTER ADD; re-application is a DELTA_CONSTRAINT_ALREADY_EXISTS no-op)
-- ============================================================================
ALTER TABLE joblens.silver.job_postings ADD CONSTRAINT valid_silver_posting CHECK (
  record_status IN ('ACTIVE','OUT_OF_SCOPE')
  AND seniority_level IN ('intern','junior','mid','senior','lead','principal','unknown')
  AND work_mode IN ('remote','hybrid','onsite','unknown')
  AND (salary_period IS NULL OR salary_period IN ('annual','monthly','weekly','daily','hourly'))
  AND (salary_min IS NULL OR salary_min >= 0)
  AND (salary_max IS NULL OR salary_max >= 0)
  AND (salary_currency IS NULL OR length(salary_currency) = 3)
  AND (salary_midpoint IS NULL OR salary_midpoint >= 0)
  AND length(business_hash) = 64
  AND transformation_version > 0
  AND dictionary_version > 0
  AND source_observation_order >= 0);

ALTER TABLE joblens.silver.job_postings_history ADD CONSTRAINT valid_silver_history CHECK (
  version_number > 0
  AND (valid_to IS NULL OR valid_to > valid_from)
  AND (is_current = (valid_to IS NULL))
  AND record_status IN ('ACTIVE','OUT_OF_SCOPE')
  AND seniority_level IN ('intern','junior','mid','senior','lead','principal','unknown')
  AND work_mode IN ('remote','hybrid','onsite','unknown')
  AND (salary_period IS NULL OR salary_period IN ('annual','monthly','weekly','daily','hourly'))
  AND length(business_hash) = 64
  AND transformation_version > 0
  AND dictionary_version > 0
  AND effective_observation_order >= 0);

ALTER TABLE joblens.silver.job_skills ADD CONSTRAINT valid_silver_skill CHECK (
  dictionary_version > 0
  AND size(matched_aliases) > 0);

ALTER TABLE joblens.quarantine.rejected_postings ADD CONSTRAINT valid_quarantine_rejection CHECK (
  rejection_reason IN ('MISSING_SOURCE_ID','MISSING_TITLE','INVALID_COUNTRY','INVALID_POSTING_IDENTITY','UNRESOLVABLE_DUPLICATE','UNSUPPORTED_PAYLOAD_STRUCTURE')
  AND resolution_status IN ('UNRESOLVED','RESOLVED')
  AND (resolution_status = 'UNRESOLVED' OR resolved_at IS NOT NULL)
  AND length(bronze_payload_hash) = 64
  AND transformation_version > 0);
