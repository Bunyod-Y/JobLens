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
   marks its PENDING manifest attempts SKIPPED and releases up to
   `min(pending_attempts, reserved_requests)`.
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

## 3. Budget reconciliation policy (fail-safe direction)

* An outstanding reservation with a SKIPPED (never completed) attempt is
  RELEASED. That is right when the crash came before the fetch. **Between the
  fetch and the consumption it is wrong:** the request was sent and is then
  counted nowhere. None of the failure points F01 to F08 covers that moment.
* An UNCERTAIN outcome (F08: consumed but the outcome row was lost) is NEVER
  refunded: consumption stays consumed. Over-spending is the safer failure.
* F08 therefore intentionally double-consumes on recovery (the crash consumed
  once, the recovery re-executes and consumes again) - documented, tested,
  accepted.

### Known limitation - two writers at once

`request_budget._conditional_update` decides whether its own change took effect
by looking at the counters afterwards. The check that should recognise its own
write never matches, so only the direction of the change decides. With one
writer that is always right. With two at the same time it can be wrong:

| Two changes at once | Possible result |
| --- | --- |
| Two reservations | Both callers believe they hold one. More requests than the limit can be sent, although the stored counter stays within it |
| Two consumptions | One is not stored although both are reported as done |
| Release and consumption | One is not stored although both are reported as done. A sent request can stay uncounted |
| Two releases | One is not stored although both are reported as done. A reservation can stay open |
| Reservation and consumption | A stored change is reported as refused |
| Reservation and release | The change is applied more than once |

Found offline on 2027-01-01 by trying all orders of two calls. The nightly job
has one writer and does not reach this. It must be corrected before several
ingestions run in parallel or a real source is used. Planned: one `UPDATE` with
the limit in its condition, judged by the number of changed rows. That does not
correct the release after a sent request, described above: recovery must count
such an attempt as consumed. This too is required before a real source is used.

### Known limitation - shared budget accounts

Reservation, manifest row and fetch are three separate Delta transactions;
there is no cross-table atomic commit. With ONE budget row shared by several
runs, `reconcile_run` can release at most
`min(pending_attempts_of_this_run, reserved_requests)` - it cannot attribute
an outstanding reservation to ONE specific run without a ledger. Phase 4
tests use ISOLATED per-execution budget identities, where no other run is
affected. If the crash comes between the reservation and its manifest row,
nothing is released and the reservation stays open. Production will share Adzuna quota across runs.

**Proposal (NOT implemented - requires approval before any table is created):**
an append-only reservation ledger (`run_id, request_id, budget_id, reserved_at,
released_at, consumed_at`) would give exact attribution and make release
exact for shared accounts. No schema was created in Phase 4.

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
