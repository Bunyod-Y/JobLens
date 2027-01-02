# Ingestion Failure Recovery (Phase 4)

The Bronze framework provides IDEMPOTENT PERSISTENCE and EFFECTIVE-ONCE durable
state per logical run - deliberately not exactly-once execution. Every failure
boundary leaves a recoverable last durable state; every recovery precondition is
checkable from durable tables alone (never from memory).

## 1. Failure boundaries F01..F08

`ingestion_service.run_ingestion(..., failure_injection={"point": "F0x"})` raises
`IngestionInterrupt` AFTER the boundary's durable write, simulating a hard
process crash (the run row stays RUNNING - a real crash cannot tidy up).

| Point | Boundary (after ...) | Durable state at crash |
| --- | --- | --- |
| F01 | (nothing yet) | run row RUNNING; manifest 0; reserved 0; consumed 0 |
| F02 | reservation + PENDING manifest attempt, before fetch | manifest 1 PENDING; reserved 1; consumed 0 |
| F03 | request attempts completed, before Bronze persist | manifest 1 SUCCESS; reserved 0; consumed 1; Bronze empty |
| F04 | Bronze persist, before helper update | Bronze rows present; helper missing them (Scenario H) |
| F05 | helper update, before observations | helper current; observations missing |
| F06 | observations, before checkpoint | observations present; checkpoint not advanced |
| F07 | checkpoint, before run finalization | checkpoint advanced; run still RUNNING |
| F08 | budget consume, before manifest outcome row | consumed 1; attempt still PENDING (outcome unknown) |

## 2. Recovery path

Recovery = re-running `run_ingestion` with the SAME `run_id` in `run_mode="RECOVERY"`
(run_mode is excluded from the replay conflict scope by design):

1. A RUNNING run is recognized as crashed; `request_budget.reconcile_run`
   releases only that attempt's confirmed uncharged hold before marking
   PENDING manifest attempts SKIPPED.
2. Completed SUCCESS attempts are NOT re-executed, re-reserved or re-charged;
   their records are RE-DERIVED from the deterministic adapter to rebuild the
   in-memory batch (see §4 for the honest limit of this stand-in).
3. Reuse the stored `started_at` for the ingestion window, versions and
   observations. Missing timestamps stop recovery. A checkpoint already
   covering this window is left intact.
4. Compare winners with the greatest strictly earlier
   `(ingested_at, observation_order, run_id)` for their posting. An older
   UNCHANGED run replayed after a change must create zero versions.
   Validate the observation against its own persisted version or that
   predecessor, independently of the current helper.
5. Verify pre-Bronze rejection evidence before continuing. The existing
   quarantine table stores one rejection per run, hash and source position
   with a null Bronze reference. Replay preserves prior resolution state.
   Evidence failure leaves the run RUNNING so it can be recovered.
6. Targeted recovery selects the latest durable version for each affected
   key across all runs. F04 also supports a standalone
   `hash_reconciliation.reconcile_run(run_id)` for keys persisted by that
   run. The helper cannot move backwards during recovery.

<a id="known-limitation---two-writers-at-once"></a>

## 3. Budget reconciliation policy (fail-safe direction)

Phase 9 found that another writer could move the counters in the expected
direction even when our write lost. A crash after fetch could also lead to
a refund. The following change requires migration and runtime verification.

Each budget window stores `attempt_states`, keyed by the JSON array of
run ID, request ID and attempt number. A single guarded Delta MERGE updates
all windows and their counters together. A reserve requires an absent key.
Only the matching hold and count can become consumed or released. Terminal
keys prevent reuse. Dispatch requires the expected affected-row count and
read-back of the exact state on every window, plus a confirmed PENDING row.
No ambiguous write is retried automatically.

F02 recovery can release its own hold. Consumption precedes fetch, so a crash
even immediately before sending can cost one allowance. A lost response or
F08 never refunds that charge. A fresh attempt requires its own allowance.
A hold left before the manifest was recorded requires manual reconciliation.
Stop on missing or inconsistent evidence. Never infer ownership from totals.

### Runtime prerequisites

Before deploying this code, drain old writers and reconcile legacy holds.
Existing production and test budget tables each require an approved
`ALTER TABLE ... ADD COLUMNS (attempt_states MAP<STRING, STRING>)`.
Fresh tables use setup 04. Verify MERGE metrics and concurrent writers on
isolated Delta fixtures (including BR-19), F02 and F08 before enabling use.
Conflicts fail closed and may reduce the number of successful callers.
Keep window configuration fixed while requests are in flight. The map is
for low volume. Retain keys throughout the replay period and establish a
retention policy before sustained use. External adapters remain disabled.

## 4. Deterministic re-derivation is a test stand-in, not a guarantee

For the mock adapter, recovery re-derives SUCCESS responses deterministically,
so replay produces identical records without new charges. A REAL source does
not offer this: after F02 the response was never received, and after a crash
there is no durable copy of what the API returned for F05+. The production
implementation needs DURABLE RESPONSE STAGING (e.g. raw responses landed to a
staging area keyed by request attempt BEFORE Bronze persist), which is
deferred to the live-pilot phase with rationale: it adds a write amplification
step per request and was not needed to demonstrate the recovery contracts.

## 5. What a crash can and cannot lose

* CANNOT lose: Bronze versions (idempotent MERGE), helper state (rebuildable
  from Bronze - `rebuild_latest_hash` is the full-recovery path), observations
  (keyed, re-recordable), checkpoints (monotonic, replay no-op), manifest
  rows (append-only audit).
* CAN need re-execution (new charge): the request whose outcome was uncertain
  at the crash point (F02, F08) - the effective-once state stays correct
  because the replay is charged once more. The first request can stay uncounted,
  see section 3.
* A terminal run (SUCCESS/PARTIAL/FAILED/BLOCKED/CANCELLED) never generates new
  data or charges on re-execution (BR-02).

## 6. Run lifecycle safety

Valid transitions: CREATED -> {RUNNING, BLOCKED, CANCELLED}; RUNNING ->
{SUCCESS, PARTIAL, FAILED, CANCELLED}; terminal states are IMMUTABLE.
Re-finalizing a terminal run with a DIFFERENT outcome raises
`RunConflictError`; reusing a run_id with a conflicting scope raises
`RunConflictError` (run_mode excluded - RECOVERY is the designed replay).
