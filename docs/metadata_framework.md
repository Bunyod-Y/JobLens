# JobLens Metadata Framework (Phase 3)

Status: implemented 2026-12-24. Twelve managed Delta metadata tables under `joblens.metadata`, isolated test equivalents under `joblens.test`, version-controlled seed data, a runtime access layer (`data_platform/shared/metadata_reader.py`, `permissions.py`), and an automated validation suite (`tests/metadata/test_metadata_phase3.py`, META-01..26). No Bronze/Silver/Gold business processing exists yet - by design, this phase only built the control plane.

## What is metadata-driven architecture and why we built it first

Metadata-driven architecture means the pipeline's BEHAVIOR is data, not just code: which sources run, what they may do, how many requests they may spend, which dictionary version classifies postings, how far processing has progressed. Two problems force this split:

1. **Change without release.** Approving Adzuna redistribution or adding Germany must not require a code deploy - it is a row update (`source_permissions`, `country_config`), auditable, versioned and reversible.
2. **Enforcement before existence.** The gates that protect us contractually (permission evaluation, budget reservation) must exist BEFORE the first HTTP call is ever made. Building ingestion first and governance later is how platforms ship accidental license violations.

Metadata is separated from business data because its audience (the pipeline and the engineer), write cadence (every task, every attempt), sensitivity (never public) and retention logic all differ. A public snapshot export can structurally never sweep an audit row into `jobs.json` because operational state lives in another schema, upstream of the gold layer.

## The three tables people confuse

* `source_config` - OPERATIONAL capability: what the source is, its adapter, page sizes, lookback defaults. Answers "can this source be called, technically?"
* `source_permissions` - LEGAL authorization: per-activity grants (API access, raw storage, public listings, salary data, CDN...) with status, effective interval, attribution requirements and evidence references. Answers "is this source ALLOWED to do X?"
* `api_request_budget` - QUOTA accounting: per credential identity and window, limits, reservations and consumption. Answers "how much of X may we still do?"

All three must independently agree before any request is issued. `is_ingestion_allowed('adzuna')` checks source enabled + `API_ACCESS` granted + budget available + the application-config hard floors (`ALLOW_EXTERNAL_CALLS=False`, `approved_test_calls_remaining=0`). A source being enabled never overrides a missing permission or an exhausted budget - the current seed state is disabled/PENDING/unknown-limit precisely so that everything fails closed until explicitly opened.

## The four operational tables people confuse

* `pipeline_runs` - one row per LOGICAL run (the nightly job's business-level execution). Retries of the same run reuse `run_id`; execution-attempt noise lives elsewhere. This is the row you monitor.
* `query_manifests` - one row per HTTP ATTEMPT (including retries, with `retry_of_request_id` lineage and attempt numbers). Append-only: a request that succeeds on attempt 3 leaves three rows. This is the audit trail for every external side effect.
* `checkpoints` - one row per (source, country, role) scope, holding the last fully VERIFIED processing window. A checkpoint advances only after the entire window was persisted AND validated; a partial run (page 1 of 3) never advances it.
* `posting_observations` - one row per (run, posting_key): the run SAW this posting, with hash-derived NEW/CHANGED/UNCHANGED status, without re-storing payloads.

Why checkpoints matter for incremental ETL: without them, a crash mid-fetch either re-reads everything (waste) or skips data (silent gaps). A checkpoint is the single source of truth for "where we safely are". We deliberately do NOT use `max(published_at)` as coverage proof - a posting published two weeks ago can be first INDEXED by the source today, so max-index-time only proves how far we read, not that we read completely. Late-arriving postings are handled by an `overlap_seconds` re-fetch window: the next run starts slightly BEFORE the last verified watermark, and Bronze-level `(run_id, payload_hash)` idempotency absorbs the overlap without duplication.

## Dictionary versioning and idempotent seeding

`skill_dictionary` and `role_aliases` carry `dictionary_version`. Changing the dictionary (new alias, re-split category) inserts version 2; version 1 rows are preserved. Two reasons:

1. **Reproducibility**: `job_skills` rows carry the version that produced them, so historical aggregates can be explained, and a dictionary change triggers a RECOMPUTE that is visible as such - never masquerading as a source-side change.
2. **Safe rollback**: if v2 mis-aliases, the platform still holds v1 to recompute from.

Seeding is idempotent because operators run it repeatedly and pipelines replay. Our seeds are INSERT-ONLY MERGEs on the business key: a rerun inserts nothing, updates nothing, resets no counters, reactivates nothing, overrides no manual state (proven by META-05, META-16, META-23). The seed script's table whitelist is closed - operational tables can never be seeded, so a reseed can never fabricate runs or checkpoints.

## Failure windows this design already answers

* **Request succeeds, Bronze persistence fails** (Phase 4 preview): the attempt is already in `query_manifests` (append-first), so the budget consumption is recorded and the retry story is auditable; the checkpoint does NOT advance (persistence+validation is the advance condition), so the next run re-fetches the window. Cost: possibly one wasted request (accounted); risk: zero data gaps.
* **Duplicate records during replay** (Phase 4/5 preview): Bronze dedupes on `(run_id, payload_hash)`; `latest_payload_hash` MERGE-upserts on `(source, country, source_job_id)`; silver MERGEs on `posting_key`; observations MERGE on `(run_id, posting_key)`; runs MERGE on `run_id`. Every layer has a deterministic key, so replays converge instead of duplicating.
* **Concurrent budget overspending** (Phase 4 preview; what was built protects the stored counter only, see [ingestion_recovery.md](ingestion_recovery.md#known-limitation---two-writers-at-once)): reservation will be a conditional `UPDATE ... WHERE reserved + 1 <= request_limit - consumed` style delta write - a single-writer conditional update on one small row. On serverless, the nightly job is the only writer; if that ever changes, budget rows become the natural serialization point. Unresolved limitation, documented: the Adzuna credential is SHARED with SkillSignal's past usage patterns, and SkillSignal is out of scope to modify - cross-project true accounting will need a dedicated budget row the future JobLens job owns exclusively.

## Permission evaluation semantics (implemented in permissions.py)

GRANTED requires ALL of: an APPROVED record, active at evaluation time (`effective_from <= now < effective_to-or-infinity`), with non-null `evidence_reference`. Everything else DENIES: missing, unknown type, pending, expired, revoked (an active REVOKED record dominates even an APPROVED one in its window), conflicting overlapping APPROVED intervals, approval without evidence. Attribution fields are pre-configured on public scopes but inert while PENDING. Budgets fail closed identically: no row, disabled row, NULL `request_limit` (unknown - never invented), or exhausted headroom all BLOCK.

## Lifecycle state machines

* pipeline_runs: `CREATED -> RUNNING -> {SUCCESS | PARTIAL | FAILED | CANCELLED}`; `BLOCKED` = terminal-for-now (gate denial). CHECK constraints reject anything outside the enum (META-20).
* snapshot_registry: `CREATED -> BUILDING -> VALIDATING -> VALIDATED -> PUBLISHED`; `FAILED` from any build/validate state; `EXPIRED`/`REVOKED` terminal; `SUPERSEDED` = replaced by a newer PUBLISHED (the rollback target). PUBLISHED without VALIDATED is impossible through the publishing protocol (Phase 7), and rollback restores only SUPERSEDED - never EXPIRED or REVOKED.
* data_quality_results: CRITICAL+FAIL blocks downstream processing and publication; WARNING+FAIL records and reports; INFO never blocks. No raw records are stored - counts, expected/actual scalars, safe codes only.

## Environment and isolation model

Three modes, deliberately separated:

* **A - Provisioning** (`setup/05_seed_metadata.py`): explicit `test`/`production` targets, closed whitelist, creates tables (04 DDL verbatim; test tables via prefix substitution - ONE schema definition, no hand copies) and seeds approved configuration.
* **B - Runtime** (`shared/metadata_reader.py`, `permissions.py`): all reads/writes via `config.settings.resolve_table_name()`; with `ENVIRONMENT='test'` they can only address `joblens.test.metadata_*`. No escape hatch exists in runtime modules.
* **C - Testing** (`tests/metadata/`): simulated runs, attempts, observations, expired/revoked/conflicting permissions, dictionary v2 rows - all in `joblens.test`, verified by META-19 (production operational tables stay empty).

Production metadata tables received ONLY approved safe configuration seeds this phase: disabled Adzuna source, 11 PENDING permissions (no fabricated evidence), UK country config, data_engineer role aliases (10), skill dictionary v1 (38 skills / 65 aliases), disabled unknown-limit zero-test-call budget. Operational tables are empty and can never be seeded.

## Scaling to more countries and sources

The framework is already scoped for growth: `country_config` rows add countries (Adzuna natively supports GB/US/DE/FR/etc.); `source_config` + `source_permissions` + `api_request_budget` rows add sources (Remotive, once terms are checked); `role_aliases` add roles; each adds data, never schema. The run grain (one row per run per source+country+role scope) was chosen as the MVP scope; a multi-source orchestrated night becomes N scoped runs - pipeline_runs holds one row per scope so counters stay unambiguous. If a future need emerges for one logical run spanning scopes, the extension path is a run_groups header table - the current grain does not block it.

## Implemented guarantees vs future pipeline responsibilities

Implemented NOW: table existence/schema/constraints, fail-closed permission and budget evaluation, idempotent seeding, dictionary versioning, test/production isolation, run/attempt/observation writers with replay-dedup, snapshot lifecycle table.

Future phases: actual HTTP fetching and reservation-then-consume budget writes (4), payload validation and SCD2 (5), gold aggregation (6), snapshot build/validate/publish mechanics (7), orchestration and monitoring (8/9). Nothing in the current layer pretends those exist - e.g. `record_query_attempt` records attempts; it does not (and must not) issue them.

## Interview framing

"We run a metadata-first control plane: before any data flows, every contract-bearing decision - source permission, budget, scope - is a versioned, auditable table row, evaluated fail-closed with a single deterministic function. Adzuna licensing means the platform must be able to prove, per row, that no public artifact ever exceeded what was permitted - so permissions have evidence references, effective intervals, revocation semantics, and conflict denial; budgets treat unknown limits as zero, never as infinity. Dictionaries are versioned so analytics are reproducible; seeds are insert-only so operations can rerun them safely; checkpoints advance only on fully verified windows so partial failures can't silently narrow coverage. Delta gave us CHECK constraints for enum integrity at write time, and we did not pretend PK/FK declarations enforce anything in Delta - business keys are enforced by MERGE predicates and validation queries instead."
