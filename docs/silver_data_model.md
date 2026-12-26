# Silver Data Model (Phase 5)

Four Unity Catalog tables, created by
`data_platform/setup/09_create_silver_tables.sql` in both the production
catalog (`joblens.silver.*`, `joblens.quarantine.*`) and the test twin
(`joblens.test.silver_*`, `joblens.test.quarantine_*`). Table names resolve
through `metadata_reader.table(layer, name)`; the resolver selects the test
twin whenever a mock/per-execution source is in play, so all fixtures write to
the test layer while production stays empty.

## Design decisions

* **Identity.** Every posting is keyed by `posting_key =
  source:country:source_job_id` (uppercase country, derived at read time the
  same way Bronze's change detection derives it). A Silver row never
  references an API response id directly - only the Bronze projection.
* **Separation of facts.** `job_postings_history` stores the full append-only
  SCD Type 2 version stream (see `docs/scd_type2.md`); `job_postings` stores
  the current state of every posting (one row per `posting_key`);
  `job_skills` stores the current skills of the current state; all three are
  derived, never independently mutated.
* **Quarantine is data, not a log.** `quarantine.rejected_postings` holds one
  row per rejected Bronze version (`rejection_id = run_id#payload_hash`),
  MERGE-idempotent, with a resolution lifecycle (`UNRESOLVED` -> `RESOLVED`)
  driven by a later valid version of the same posting.
* **Metadata columns are Type 1.** `first_seen_at`, `last_seen_at`,
  `latest_source_run_id`, `effective_*`, `processed_at`, `dictionary_version`,
  `transformation_version`, `original_url`, `published_at` refresh in place
  and never participate in change detection.

## Tables

### `silver.job_postings` (current state, 36 columns)

One row per posting `posting_key`: the open SCD2 version's business state
plus refreshed observation metadata.

* Identity: `posting_key`, `source`, `country_code`, `source_job_id`,
  `job_title`, `company_name`, `location_name`, `region_name`, `city_name`,
  `original_url`, `published_at`.
* Normalized/derived: `normalized_title`, `normalized_company_name`,
  `work_mode` (remote|hybrid|onsite|unknown), `seniority_level`
  (intern|junior|mid|senior|lead|principal|unknown), `role_id`,
  `matched_role_alias`, `record_status` (ACTIVE|OUT_OF_SCOPE).
* Salary: `salary_min`, `salary_max`, `salary_currency`, `salary_period`,
  `salary_is_predicted`, `salary_is_valid` (three-valued), `salary_midpoint`.
* Contracts: `contract_time`, `contract_type`, `business_hash`,
  `quality_flags` (array<string>), `transformation_version`,
  `dictionary_version`.
* Observation metadata (Type 1): `first_seen_at`, `last_seen_at`,
  `latest_source_run_id`, `effective_source_run_id`, `effective_payload_hash`,
  `source_observation_order`, `processed_at`.

`record_status = OUT_OF_SCOPE` marks a valid posting whose title matched no
role alias: fully parsed and versioned, but excluded from Gold.

### `silver.job_postings_history` (SCD Type 2, 32 columns)

Append-only version stream: every column of the current table's business
state plus `version_number`, `valid_from`, `valid_to`, `is_current`.

* `version_number` 1..n per `posting_key`; the first event carrying a new
  `business_hash` opens a version at its Bronze `ingested_at`.
* `valid_to = lead(valid_from)`; the last version is open (`NULL`,
  `is_current = true`). Exactly one current version per key.
* `business_hash` = SHA-256 canonical JSON over the 17 tracked attributes
  (job/business text, work mode, seniority, role, company, location,
  contract, salary fields). Non-tracked attributes (description, metadata
  columns) never open a version.

### `silver.job_skills` (current skills, 6 columns)

Grain: (`posting_key`, `skill_id`, `dictionary_version`). `matched_aliases`
= sorted distinct alias strings that fired in the current state's title +
description; `detected_at` preserved across re-detections, `updated_at`
refreshed. Fully recomputed per affected key each run (stale rows deleted by
the writer's survivor-set MERGE).

### `quarantine.rejected_postings` (13 columns)

Grain: one row per rejected Bronze version. `rejection_reason` = first fired
rule in taxonomy order (`MISSING_SOURCE_ID`, `MISSING_TITLE`,
`INVALID_COUNTRY`, `INVALID_POSTING_IDENTITY`, `UNRESOLVABLE_DUPLICATE`,
`UNSUPPORTED_PAYLOAD_STRUCTURE`); `failed_rule_ids` collects every fired
`SL-VAL-*` rule; `bronze_reference` points at the durable Bronze row
(`bronze_table:run_id:payload_hash` - never fabricated). Unresolvable
identity (`posting_key`/`source_job_id` that cannot be reconstructed) is
nulled rather than guessed.

## Quality contract

`metadata.data_quality_results` carries per-run evidence: 14 checks
(SL-DQ-01..14), `layer='silver'`, keyed idempotently by
`quality_result_id = run_id#check_id#table_name`, severity CRITICAL/INFO,
every check reading durable state only so recovery replays converge.

## Reproduction

`python /Workspace/.../JobLens/tests/silver/test_silver_transformations.py`
(SL-01..24), `.../test_silver_history.py` (SL-25..33),
`.../test_silver_recovery.py` (SL-34..40) - each file self-contained:
it seeds its per-execution infrastructure (mock source, permissions,
budget, id block) and runs end-to-end through the real Bronze ingestion
framework. No manual table resets; production tables are never written.