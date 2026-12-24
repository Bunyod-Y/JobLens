# JobLens Table Dictionary

**All tables on this page are PLANNED. None exist yet.** Only the `joblens` catalog and its six schemas exist (created 2026-12-24). Tables will be created in Phases 3–7; the Implementation phase column states when each is expected.

Grain = what exactly one row represents. Business key = the logical identity used for deduplication and joins. Write strategy = how the pipeline writes without duplicates on replay.

## Bronze

| Table | Purpose | Grain / Business key | Write strategy | Upstream | Downstream | SCD | Sensitivity | Retention | Phase |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `joblens.bronze.adzuna_jobs` | Raw job advertisement payload exactly as received, plus ingestion envelope | One row per raw payload per run; key: (run_id, payload_hash) | Append-only, idempotent per run_id; replays detect existing (run_id, payload_hash) and skip | 03_fetch_source | 05/06 validation, Silver, replay | None (immutable history) | Internal: raw source data, never public | Per source retention permission; default indefinite pending Adzuna terms | 4 |
| `joblens.bronze.latest_payload_hash` | APPROVED helper (rebuildable): current payload_hash per source record for fast change detection | One row per source record; key: (source, country, source_job_id) | MERGE upsert after Bronze persist succeeds; fully rebuildable from `bronze.adzuna_jobs`; if a run fails between persist and hash update, rebuild closes the gap (Bronze history stays authoritative) | 04_persist_bronze | 06_transform_silver | None (current state only) | Internal | Same as bronze.adzuna_jobs; rebuildable so lowest retention priority | 4 |

## Silver

| Table | Purpose | Grain / Business key | Write strategy | Upstream | Downstream | SCD | Sensitivity | Retention | Phase |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `joblens.silver.job_postings` | Current validated posting per business key `posting_key = source:country:id` | One row per active posting | MERGE on posting_key; compare payload_hash; unchanged rows update last_seen metadata only | bronze.adzuna_jobs + latest_payload_hash | Gold, job_skills | SCD Type 1 on current + SCD2 trigger on change | License-limited fields only; full text and predictions excluded | History retained while storage permission holds | 5 |
| `joblens.silver.job_postings_history` | Closed historical versions with [valid_from, valid_to) intervals | One row per closed version; key: (posting_key, valid_from) | Close old interval + insert new on change; replay of same run never writes; A→B→A = 3 versions | job_postings (change path) | DQ-02 checks, audit | SCD Type 2 | Internal | Same as job_postings | 5 |
| `joblens.silver.job_skills` | Skills extracted per posting per dictionary version | One row per (posting_key, skill_id, dictionary_version) | Recompute per dictionary_version; longest-alias-first word-boundary matching (SQL vs NoSQL, Java vs JavaScript, Spark vs Apache Spark, AWS vs Amazon Web Services) | job_postings + metadata.skill_dictionary | gold.skill_demand, job_explorer | Recomputable (derived) | Internal | Rebuildable; retain per dictionary_version | 5 |

## Gold (all keyed by snapshot_id)

| Table | Purpose | Grain / Business key | Write strategy | Upstream | Downstream | SCD | Sensitivity | Retention | Phase |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `joblens.gold.job_explorer` | Website-ready posting cards (contract v1 allowlist) | One displayable posting per snapshot; key: (snapshot_id, posting_key) | Full write per snapshot; deterministic row_id assigned here | silver.job_postings, job_skills | 10_generate_snapshot | Immutable per snapshot | Public-allowlisted fields only | Keep last N published snapshots + license window | 6 |
| `joblens.gold.filter_options` | Facet values with sorted inverted row_id indexes | One row per (snapshot_id, facet, value) | Full write per snapshot; indexes pre-sorted for the frontend | job_explorer | 10_generate_snapshot | Immutable per snapshot | Public | Same as job_explorer | 6 |
| `joblens.gold.homepage_metrics` | Authorized scope-level counts | One row per scope | Aggregate: distinct posting keys; distinct normalized companies excluding unknown | silver | 10_generate_snapshot | Immutable per snapshot | Public only if ALLOW_PUBLIC_METRICS + license | Per permission | 6 |
| `joblens.gold.skill_demand` | Skill demand numerator/denominator | One row per (snapshot, period, country, role, skill) | Aggregate: numerator = distinct eligible postings with skill; denominator = all eligible postings; 0 denominator → NULL | silver.job_skills, job_postings | 10 (gated) | Immutable per snapshot | Public only when derived-aggregate permission granted | Per permission | 6 (build) / publish gated |
| `joblens.gold.market_trends` | postings by published_at vs new observations by first_seen_at | One row per (snapshot, date, country, role) | Aggregate from job_postings + posting_observations | silver + metadata.posting_observations | 10 (gated) | Immutable per snapshot | License-gated | Per permission | 6 (build) / publish gated |
| `joblens.gold.salary_statistics` | median/P25/P75 per (period, country, role, currency) | One row per currency×period slice | Aggregate; validate ranges; suppress slices < 10 valid observations; separate predicted vs advertised | silver.job_postings | 10 (gated) | Immutable per snapshot | Salary publication permission required | Per permission | 6 (build) / publish gated |
| `joblens.gold.source_coverage` | What each source actually covered per snapshot | One row per (snapshot, source, scope) | Write per run; completeness flag = full window + all pages persisted | silver/metadata | 10, 12, missed-publication alert | Immutable per snapshot | Internal + public coverage statement | Short (operational window) | 6 |

## Metadata

| Table | Purpose | Grain / Business key | Write strategy | Readers/Writers | Phase |
| --- | --- | --- | --- | --- | --- |
| `joblens.metadata.source_config` | Active sources and their scopes/parameters | One row per source | MERGE on config change | 01/03 read; admin write | 3 |
| `joblens.metadata.source_permissions` | Independent permission grants per source: api_access, raw_storage, historical_retention, public_listing, public_json_redistribution, derived_aggregates, salary_publication, required_attribution, retention_limits, expiration, approval evidence reference | One row per (source, permission_type) | MERGE; expired or absent = DENIED | 01/03/04/10/12 read | 3 |
| `joblens.metadata.role_aliases` | Role search aliases per role_id | One row per alias | MERGE | 03/06 | 3 |
| `joblens.metadata.skill_dictionary` | Versioned skill aliases for extraction | One row per (skill_id, alias, dictionary_version) | MERGE; new version triggers recompute, never a fabricated source change | 06 read | 3 |
| `joblens.metadata.country_config` | Country codes and display config | One row per country | MERGE | 03/06/08 | 3 |
| `joblens.metadata.api_request_budget` | Request budget accounting | One row per (source, budget period) | Reserve-before-call accounting; retries counted | 01/03 read-write | 3 |
| `joblens.metadata.pipeline_runs` | Logical run registry and final status | One row per run_id | Insert at 02; finalize (success OR failure) at 13; concurrent-run guard | all tasks; monitoring | 3 |
| `joblens.metadata.query_manifests` | APPROVED unified request-attempt table: every HTTP attempt incl. retries (retry lineage via parent request_id), status, error classification, safe diagnostics | One row per HTTP attempt; key: (run_id, request_id, attempt) | Append; failures recorded as rows here, not a separate table (consolidation approved in Phase 2) | 03 write; audit/monitoring read | 3 |
| `joblens.metadata.checkpoints` | Per (source, scope) processing progress | One row per (source, scope) | Advance only after scope fully persisted AND validated; page-1-only never advances full coverage | 03/15 | 3 |
| `joblens.metadata.posting_observations` | One row per (run_id, posting_key) seen | Append; unchanged postings recorded here without new payload rows | 06 write; market_trends read | 3 |
| `joblens.metadata.data_quality_results` | One row per executed DQ check | Append per run | 05/07/09/11 write; monitoring read | 3/5 |
| `joblens.metadata.snapshot_registry` | Snapshot lifecycle: staging → validated → published | One row per snapshot_id | Conditional publish; single writer; failed publication preserves prior published version; rollback never restores expired/revoked listings | 10/11/12 write; public pointer read | 3 (table) / 7 (mechanics) |

## Quarantine

| Table | Purpose | Grain | Phase |
| --- | --- | --- | --- |
| `joblens.quarantine.rejected_postings` | Malformed/rejected records with reason codes, safe diagnostics and reprocessing state | One row per (run_id, rejection_id) | 4–5 |

## Test

Test-mode targets resolve as `joblens.test.<layer>_<table>` (e.g. `joblens.test.bronze_adzuna_jobs`, `joblens.test.silver_job_postings`, `joblens.test.gold_job_explorer`) via `data_platform/config/settings.py`. Fixture tables are created in Phase 4+ alongside the code under test; the test writer will hold no production write grants when a separate execution identity is introduced.
