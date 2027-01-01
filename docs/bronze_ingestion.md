# Bronze Ingestion Framework (Phase 4)

Metadata-driven, idempotent, recoverable ingestion of raw job postings into
`joblens.bronze` (production twins created EMPTY; all Phase 4 processing runs
in `joblens.test`). No Silver/Gold logic exists yet.

## 1. Physical layout

| Table | Grain | Purpose |
| --- | --- | --- |
| `bronze.adzuna_jobs` | one persisted posting VERSION per run | immutable raw history (authoritative) |
| `bronze.latest_payload_hash` | one row per posting key | rebuildable incremental-state helper |

Envelope (exactly six columns, all NOT NULL): `run_id, source, ingested_at,
request_context, payload, payload_hash`.

* `payload` is a VARIANT - schema-flexible; unseen source fields are preserved
  verbatim (BR-10) and never require table migration.
* `request_context` is a VARIANT carrying only non-sensitive request metadata
  (country, role alias, page, lookback). Credentials never reach it (BR-30).
* `posting_key` (`source:country:source_job_id`) is DERIVED AT READ TIME -
  deliberately not a physical Bronze column, so key semantics can evolve
  without rewriting history.
* Delta CHECK constraints (`valid_bronze_envelope`, `valid_latest_payload_hash`)
  enforce 64-char hashes and non-negative observation order. Inline CHECK in
  CREATE TABLE is rejected on Delta; constraints are added via
  `ALTER TABLE ... ADD CONSTRAINT` (re-runs no-op on
  `DELTA_CONSTRAINT_ALREADY_EXISTS`).

DDL: `setup/07_create_bronze_tables.sql`; validation:
`setup/08_validate_bronze.sql`; comment-aware statement splitter:
`shared/sql_utils.py`.

## 2. Deterministic hashing

`bronze/payload_hash.py`: SHA-256 over canonical JSON -
`json.dumps(obj, sort_keys=True, separators=(',',':'), ensure_ascii=False,
allow_nan=False)` encoded UTF-8. Properties enforced and tested:

* object key order irrelevant (BR-11), nested object key order irrelevant (BR-12)
* array order PRESERVED - reordering an array is a real change (BR-12)
* missing field != explicit null (BR-14 keeps nulls verbatim)
* integer 1 != float 1.0; NaN/Infinity rejected

The raw payload is persisted independently of the hash - the hash is derived
data, never a replacement for the original.

## 3. Change detection and the helper

`bronze/change_detection.py`:

1. `extract_batch` accepts nonblank strings and JSON integers, excluding
   booleans. The blank check uses Unicode whitespace. Original spelling,
   spaces in nonblank identifiers and leading zeros are preserved. Other
   JSON values never reach deduplication. Only a reason, source position
   and canonical hash are kept for each rejected record.
2. `resolve_conflicts` deduplicates within the batch via
   `row_number() OVER (PARTITION BY posting_key ORDER BY observation_order
   DESC, payload_hash DESC)` - deterministic tie-breaking, never Spark row order
   (BR-09).
3. `classify` joins fresh winners to `latest_payload_hash`. Recovery instead
   compares each winner to its strict predecessor in authoritative Bronze
   history. No predecessor means NEW, an equal hash means UNCHANGED and
   a different hash means CHANGED.

The normal writer, targeted recovery and full rebuild order durable versions
by `(ingested_at, observation_order, run_id)`. The greatest tuple wins. A
newer version repairs stale helper lineage even if its hash matches the
helper. Healthy UNCHANGED rows do not create versions. Targeted recovery
ranks all versions for affected keys, including later runs. Only the full
rebuild removes orphans. Recovery, observation verification and DQ can scan
Bronze history. The fresh classification path uses the helper.

## 4. Writers - one batched MERGE per table per run

* `persist_bronze_versions`: insert-only MERGE on `(run_id, payload_hash)` -
  replays and recoveries find existing versions and skip (BR-DQ-04).
* `update_latest_hash`: recency-guarded MERGE (above).
* `record_observations` verifies the durable version or predecessor and
  merges on `(run_id, posting_key)`. A matching hash allows a repair to the
  original logical timestamp and classification. A different existing hash
  is never overwritten.
* `persist_rejections` uses the existing `quarantine.rejected_postings` table
  for occurrences rejected before Bronze. For these rows only, the identity
  is `run_id#payload_hash#observation_order` (zero-based across pages).
  Separate occurrences of the same payload remain distinguishable. Silver's
  persisted-version identities remain unchanged. The writer stores the
  source, canonical hash, reason, BR-DQ-02 rule, rule version 1 and logical
  timestamp. Both identity fields and the Bronze reference stay null.
  The insert-only MERGE preserves resolution state. A failed write or
  mismatched readback stops the run before checkpoint advancement.

Batch MERGE rather than blind append: an append cannot deduplicate on replay;
MERGE makes replay safety structural. Cost at page-bounded batches is
negligible; small-file risk is O(3) files per run - documented, not a concern
at pilot scale (an OPTIMIZE schedule is the standard remedy later).

## 5. Adapter architecture

`ingestion/base_adapter.py`: `SourceRequest`/`SourceResponse` dataclasses and a
`BaseAdapter` ABC (`plan_pages`, `fetch_page`, `validate_response`) with an
`external: bool = True` class attribute.

`ingestion/mock_adapter.py`: `MockAdapter` (`external=False`) - deterministic,
network-free, credential-free. Simulates: success, empty, duplicates within
and across pages, conflicting versions, unknown fields, missing ids, null
fields, invalid structure, HTTP 401/403/429 (with Retry-After)/500, transport
timeout, partial pagination, and per-boundary interruption.

`ingestion/ingestion_service.py` REFUSES any adapter with `external=True` by
construction - the fail-closed Phase 3 gates (`ALLOW_EXTERNAL_CALLS=False`,
`APPROVED_TEST_CALLS_REMAINING=0`) are never weakened or bypassed (BR-32).

## 6. Orchestration flow

`ingestion_service.run_ingestion(adapter, config, run_id=None,
failure_injection=None, run_mode="MANUAL")`:

1. Logical run identity (`shared/run_manager.py`): new run row, or replay
   verification. Scope conflicts on `(pipeline_name, source_id, country_code,
   role_id)` raise `RunConflictError`; `run_mode` is deliberately excluded so a
   RECOVERY replay of a MANUAL run is the designed recovery path. Terminal
   runs replay as no-ops (Scenario B: zero new rows, zero charges - BR-02).
2. A RUNNING run is a crashed execution: budget reconciliation runs first.
3. Mock eligibility (separate, test-only check): source configured + enabled,
   API_ACCESS + RAW_STORAGE GRANTED, budget healthy for one request. Blocked
   preflight -> BLOCKED run + one BLOCKED manifest row (evidence, BR-15/16/17).
4. Per planned page: reserve budget -> PENDING manifest attempt -> fetch ->
   validate -> consume -> manifest outcome. Mid-run exhaustion stops issuing
   requests and records a BLOCKED pseudo-attempt (BR-16).
5. Change detection -> rejection evidence -> Bronze persist -> helper update -> observations
   (durable-state metrics) -> Bronze DQ (BR-DQ-01..08) -> coverage evaluation
   -> checkpoint (only when EVERY precondition holds) -> run finalization.

Outcome precedence: critical DQ failure -> FAILED; budget blocked before the
first request -> FAILED; any request failure -> PARTIAL; incomplete coverage
-> PARTIAL; else SUCCESS.

## 7. Budget accounting

`ingestion/request_budget.py` over the Phase 3 `api_request_budget` rows:
reserve-before-call on EVERY active window row of the identity; guarded
single-row optimistic UPDATEs (compare-and-swap on both counters) so racing
reservations cannot overspend a limit (BR-19: 8 racers, limit 3, exactly 3
commit). This holds for the stored counter. In a race a caller can still be told
that it has a reservation although another writer won, see
[ingestion_recovery.md](ingestion_recovery.md#known-limitation---two-writers-at-once). Consume moves reserved->consumed only with an outstanding reservation
(BR-18); release rolls back pre-fetch aborts; `reconcile_run` restores a
crashed run's state. See `docs/ingestion_recovery.md` for the honest limits.

## 8. Request manifest

`ingestion/request_audit.py` reuses Phase 3 `query_manifests` +
`record_query_attempt`: PENDING before the fetch, finalized after; failed
requests (401/403/429/500/timeout) are fully observable with `http_status`,
`error_code`, `retry_after_seconds` (BR-20/21/22). Parameters are allowlisted
and scrubbed (`_SECRET_MARKERS`), capped at 256 chars (BR-30, BR-DQ-08).

## 9. Checkpoints

`shared/checkpoint_manager.py`: watermark = window_end of the last COMPLETE,
fully verified window per scope. Advance requires: complete coverage, durable
Bronze, recorded observations, no critical DQ failure, audit trail, no
unresolved conflicts. Monotonic - an older window_end raises
`CheckpointAdvanceError` (BR-26); same-window same-run replay is a no-op; a
missing job in a listing is NEVER deletion evidence (absence is ambiguous).

## 10. Bronze data quality

`quality/bronze_checks.py` BR-DQ-01..08 recorded per run (idempotent MERGE on
`quality_result_id`); BR-DQ-09/10 are suite-level. Critical failures block
checkpoint advancement and fail the run. BR-DQ-02 reconciles rejection counts
and distinct IDs. BR-DQ-06 checks the applicable version at observation
time using the winning position now stored in `posting_observations`.
Existing tables require `setup/11_observation_order_migration.sql` before
deploying the writer. The migration fills a missing position only from a
unique Bronze version matching the observation's key, run, source, time,
and hash. It leaves legacy rows without that evidence null. BR-DQ-06
fails closed for exact timestamp ties when position evidence is missing.

## 11. Testing

For local Phase 5.1 regressions use standalone PySpark 4.1.1 and Java 21.
Run `python -B -m unittest discover -s tests/review -v` from the repository
root. The suite uses local Spark reads and intercepts MERGEs. The legacy
`reproduce_phase5_inputs.py` characterizes the pre-fix baseline.

`tests/bronze/fixtures.py` (deterministic synthetic data; per-execution
budget identities AND posting-id blocks so the suite runs repeatedly with no
manual test-table reset) and `tests/bronze/test_bronze_ingestion.py`
(BR-01..BR-35) + `tests/bronze/test_bronze_recovery.py` (REC-01/02).

Run (test-only entry point, from any Spark session with the repo on sys.path):

```python
import runpy  # not exec: the script finds its checkout by its file name and refuses modules of another one
```

The suite prints one evidence line per test and `SUMMARY: n/35 PASS`.

## 12. Execution plan observations (EXPLAIN FORMATTED, serverless)

Verified with `EXPLAIN FORMATTED` on read-only replicas of the two hot paths
(2026-12-24, compute 1224-165528-bj480zsz-v2n):

**Change-detection classify join.** `PhotonBroadcastHashJoin LeftOuter` on
`posting_key`, with the helper side scanned through data-skipping dictionary
filters (`posting_key INSET ...`) and a `SinglePartition EXECUTOR_BROADCAST`
exchange - the incoming batch is never shuffled, and only the matching helper
rows are read, not the whole helper table. No `SortMergeJoin`, no full-table
scan. The query is fully Photon-supported. Cost is O(batch size), not
O(helper size) for the probe side; the broadcast build side grows with the
helper, so at pilot scale (thousands of posting keys) it stays healthy - if the
helper ever approaches broadcast limits, the fix is a plain (non-broadcast)
join and letting AQE pick the strategy.

**Bronze persist MERGE.** `Execute MergeIntoCommandEdge` with a single
`Insert [actions: ...]` list, key match on `(run_id, payload_hash)` - Delta
command-style execution on the serverless edge, which is why no classic
Photon join operators appear in this plan. The insert-only action means no
target rows are rewritten on replay (only the matched rows check runs).

**Small-file risk (measured).** After the smoke + suite executions: helper
3 files / ~16 KB, bronze 19 files / ~188 KB. Each ingestion run writes O(3)
files per table (three batched MERGEs) - at nightly pilot cadence this is
negligible; the standard remedy if volume ever grows is a scheduled
`OPTIMIZE` (not needed at Phase 4 scale, deliberately not added).

## 13. Deliberately NOT done (Phase 5+)

Silver/Gold transformations, skill matching, snapshots,
external adapters, secrets, scheduling. Raw payloads stay exactly as received
- invalid-looking business fields (titles, salaries) are a Silver concern.
