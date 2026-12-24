-- 07_create_bronze_tables.sql
-- JobLens Bronze layer infrastructure (Phase 4). Provisioning (mode A).
-- Idempotent: CREATE TABLE IF NOT EXISTS only; never CREATE OR REPLACE, never DROP.
-- Named CHECK constraints live in the CONSTRAINTS SECTION at the end (this runtime
-- rejects inline CHECK inside CREATE TABLE bodies with
-- ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED, but enforces ALTER ADD
-- CONSTRAINT); duplicate application raises DELTA_CONSTRAINT_ALREADY_EXISTS which the
-- driver (data_platform/shared/sql_utils.py) treats as a safe no-op.
--
-- SINGLE SOURCE OF TRUTH for the Bronze schemas:
--   production tables : joblens.bronze.<table>          (this file, as-is)
--   test equivalents  : joblens.test.bronze_<table>    (re-executed with the prefix
--     joblens.bronze. rewritten to joblens.test.bronze_ ; driver:
--     data_platform/shared/sql_utils.py run_sql_file(target='test')).
--     No hand-maintained copies - schema alignment is enforced by BR-24 of the test suite.
--
-- Authorization (Phase 4): create the two approved tables EMPTY in production.
-- Production rows are prohibited until live ingestion is explicitly approved (Phase 10).
-- Do not impose a business schema on bronze.adzuna_jobs: the payload stays flexible VARIANT
-- (unknown source fields preserved, no NOT NULL business fields, no partitioning).

-- ============================================================================
-- TABLE 01 - bronze.adzuna_jobs (raw landing table)
-- Grain: one row per persisted source posting VERSION within one logical run.
-- Business identity of a posting: posting_key = source:country:source_job_id, DERIVED at
--   read time from (source, request_context.country_code, payload.id) - deliberately NOT a
--   physical column, so the approved six-column envelope contract stays exactly as approved.
-- Replay/dedup key: (run_id, payload_hash). Two DIFFERENT postings can share a payload hash
--   only if their whole payloads are identical, which implies identical source ids - so this
--   key is unique per posting version per run (BR-DQ-04).
-- Envelope evaluation (Phase 4 requirement): the six approved columns are sufficient
--   because replay identity (run_id + payload_hash), deterministic source observation
--   ordering (request_context.observation_order), recovery lineage (request_context.request_id),
--   and posting identity (payload.id + request_context.country_code) are all derivable.
--   NO additional physical columns are required - the approved contract is unchanged.
-- Write strategy: ONE batch insert-only MERGE per logical run (WHEN NOT MATCHED THEN
--   INSERT). Replays detect existing (run_id, payload_hash) and skip: no duplicate
--   versions, no history rewrites, no row-by-row writes. Raw payloads are immutable -
--   this table has no UPDATE path; controlled deletion (legal requirements) is a
--   documented operator action, not application logic.
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.bronze.adzuna_jobs (
  run_id STRING NOT NULL COMMENT 'Logical ingestion run that persisted this version. Dedup key part 1 with payload_hash.',
  source STRING NOT NULL COMMENT 'Source identifier (adzuna in production; mocksource for Phase 4 simulations).',
  ingested_at TIMESTAMP NOT NULL COMMENT 'UTC ingestion timestamp of this version (same for all records of one run).',
  request_context VARIANT NOT NULL COMMENT 'Safe per-record context: request_id, scope_id, country_code, role_alias, page, page_size, lookback_days, observation_order. NEVER credentials, keys, auth headers or credential-bearing URLs.',
  payload VARIANT NOT NULL COMMENT 'Complete authorized source payload exactly as received: unknown fields preserved, no business schema imposed, source types preserved where practical.',
  payload_hash STRING NOT NULL COMMENT 'SHA-256 hex over the CANONICAL JSON form of payload (spec: data_platform/bronze/payload_hash.py). Not a hash of any serialized envelope.'
)
COMMENT 'Raw job postings as received from authorized sources, with ingestion envelope. Grain: one row per persisted posting version per run; business identity posting_key=source:country:source_job_id derived from payload+context; replay dedup on (run_id, payload_hash); append-only, immutable history. Empty in production until live ingestion is approved.';

-- ============================================================================
-- TABLE 02 - bronze.latest_payload_hash (APPROVED rebuildable optimization helper)
-- Grain: one row per posting business identity (source, country_code, source_job_id).
-- Bronze history stays AUTHORITATIVE - this helper is a pure optimization and must be
--   fully rebuildable from bronze.adzuna_jobs (rebuild: data_platform/bronze/
--   hash_reconciliation.py; verified by BR-28). It must never point to an unpersisted
--   Bronze version (BR-DQ-05) and never be overwritten by an older replayed run.
-- Deterministic tie-breaking when recency is equal: later ingested_at wins; equal
--   ingested_at (same run) -> higher observation_order (later source position) wins;
--   both equal -> identical version, no change.
-- Write strategy: one batch MERGE per run. NEW postings insert; CHANGED postings update
--   ONLY under the recency guard (src timestamp newer, or equal timestamp with higher
--   observation order) - older replayed runs can never rewind state; UNCHANGED postings
--   are not fed to the MERGE at all (no redundant rewrites of healthy rows).
-- ============================================================================
CREATE TABLE IF NOT EXISTS joblens.bronze.latest_payload_hash (
  posting_key STRING NOT NULL COMMENT 'Business identity source:country:source_job_id. Business key.',
  source STRING NOT NULL COMMENT 'Source identifier.',
  country_code STRING NOT NULL COMMENT 'Country of the posting (ISO alpha-2, uppercase).',
  source_job_id STRING NOT NULL COMMENT 'Source id exactly as received, normalized to string.',
  latest_payload_hash STRING NOT NULL COMMENT 'Payload hash of the latest successfully persisted version.',
  latest_bronze_run_id STRING NOT NULL COMMENT 'Run that persisted that version (references bronze.run_id).',
  latest_ingested_at TIMESTAMP NOT NULL COMMENT 'UTC ingestion time of that version (recency tie-break key part 1).',
  latest_observation_order INT NOT NULL COMMENT 'Deterministic source observation position within the run (tie-break key part 2).',
  updated_at TIMESTAMP NOT NULL COMMENT 'UTC helper row update time.'
)
COMMENT 'Latest persisted payload hash per posting (rebuildable optimization; Bronze history is authoritative). Grain: one row per (source, country_code, source_job_id). Recency-guarded MERGE: older replayed runs never overwrite newer state; unchanged postings are not rewritten; rebuildable from bronze.adzuna_jobs.';

-- ============================================================================
-- CONSTRAINTS SECTION
-- ============================================================================
ALTER TABLE joblens.bronze.adzuna_jobs ADD CONSTRAINT valid_bronze_envelope CHECK (
  length(payload_hash) = 64);

ALTER TABLE joblens.bronze.latest_payload_hash ADD CONSTRAINT valid_latest_payload_hash CHECK (
  length(latest_payload_hash) = 64
  AND latest_observation_order >= 0);
