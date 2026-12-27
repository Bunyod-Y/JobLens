# SCD Type 2 for Job Postings (`data_platform/silver/scd_type2.py`)

## What is tracked

`job_postings_history` version-records the **business state** of a posting.
A state is the tuple of 17 tracked attributes: `job_title`,
`normalized_title`, `role_id`, `seniority_level`, `work_mode`,
`company_name`, `normalized_company_name`, `location_name`, `region_name`,
`city_name`, `contract_time`, `contract_type`, `salary_min`, `salary_max`,
`salary_currency`, `salary_period`, `salary_is_predicted`.

`business_hash` = SHA-256 over `to_json(named_struct(...))` of exactly
these attributes. Anything not in the tuple - description text,
`original_url`, `published_at`, run ids, timestamps, versions - is
**technical**: a change to it refreshes metadata (Type 1) but never opens
a version.

## Canonical event order

Silver events are Bronze-persisted versions (one per posting per run, the
Phase 4 within-run winner contract). The canonical order is

```
(ingested_at, observation_order, run_id)
```

- `ingested_at` - when the change was observed (Bronze write time)
- `observation_order` - posting-order tiebreaker inside a run
- `run_id` - final deterministic tiebreaker

Because ordering is by observation time - **not** processing/arrival order
- a late-processed older event still lands in its chronological slot. A
late event whose business state equals the then-current version is a
no-op for history (same hash, no new version) and only refreshes
`last_seen_at` metadata.

## Version construction (`build_versions`)

For each posting and exact `ingested_at`, Silver keeps the event with the
greatest `(observation_order, run_id)` for interval construction. All source
events remain in Bronze. Silver then compares the surviving events across
timestamps:

1. `prev_hash = lag(business_hash)`.
2. A **new version opens** when `prev_hash IS NULL` (first event) or
   `prev_hash <> business_hash` (state changed).
3. `version_number` is 1..n in chronological order (row_number over
   version starts).
4. `valid_from` = the opening event's `ingested_at`; `valid_to` = the
   next version's `valid_from` (`lead`); the last version stays open
   (`valid_to NULL`, `is_current true`).

Intervals are therefore **half-open, contiguous, non-overlapping**:
`valid_to` of version *k* equals `valid_from` of version *k+1*, guaranteed
by construction and verified by check SL-DQ-05.

## Reversion (A -> B -> A)

Reverting to an earlier state is a **new third version**, never a re-opening
of the first: history is append-only and never rewritten. The current row
shows A again, and history holds v1(A), v2(B), v3(A) with v1.hash == v3.hash.

## Current projection (`build_current`)

`job_postings` = the open version's business state + refreshed observation
metadata: `first_seen_at`/`last_seen_at` from min/max event `ingested_at`,
`latest_source_run_id`/`latest_payload_hash`/`source_observation_order` from
the newest event, `effective_*` pointing at the event that produced the
open version's business state. `record_status` (ACTIVE / OUT_OF_SCOPE)
follows the version's role match, so role changes open versions too
(`role_id` is a tracked attribute).

## Absence semantics

A posting missing from later fetch responses is **not** deletion evidence:
no event arrives, no version closes, only `last_seen_at` stops advancing.
Versions are never closed by absence.

## Idempotent persistence (`silver_writer.merge_history`)

A two-phase keyed MERGE on (`posting_key`, `version_number`): upsert the
rebuild, then a survivor-set MERGE deletes rows of affected keys that the
rebuild no longer contains (full per-key rebuild semantics). Because the
rebuild is a pure function of durable Bronze state, replaying a run after a
crash converges to the identical version set - no duplicates, no gaps
(verified end-to-end by tests SL-25..SL-33 and recovery suite SL-34..SL-40).
