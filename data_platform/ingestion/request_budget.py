"""JobLens request budget reservation and consumption (Phase 4).

Reuses Phase 3's metadata.api_request_budget table (per-window rows keyed
source#identity#window with reserved_requests / consumed_requests counters).

EXECUTION MODEL - reserve-before-call, conditional on single UPDATE statements:
  reserve(source_id, budget_identity, needed)  : atomically increment
      reserved_requests on EVERY active window row of the identity, guarded by
      the predicate (enabled AND known limit AND reserved+consumed+needed <=
      limit). Any window that cannot host the reservation blocks the whole
      reservation and already-incremented windows are rolled back (released).
  consume(source_id, budget_identity)         : reserved_requests - 1 AND
      consumed_requests + 1, guarded by reserved_requests >= 1. An attempt can
      only consume what it reserved.
  release(source_id, budget_identity, count)   : reserved_requests - count,
      guarded by reserved_requests >= count (recovery / pre-fetch aborts).

CONCURRENCY: Delta does NOT give multi-row read-then-write atomicity across rows,
and UPDATE is a snapshot-isolated transaction: a concurrent writer between our
read and write would cause CONCURRENT_MODIFY conflicts. Each single-row UPDATE is
however atomic and guarded: the WHERE predicate re-verifies capacity AT WRITE
TIME, so concurrent reservations cannot overspend a limit even when they race
(two racers both pass a stale read; only as many as fit the predicate commit).
Retries on conflict are bounded. This is the concurrency-safe strategy this
workspace (serverless, managed Delta, no locking service) supports; the residual
gaps and the small-ledger proposal that would close them exactly are documented
in docs/ingestion_recovery.md (NOT implemented - requires approval).

CROSS-TABLE ATOMICITY: reservation (api_request_budget), audit row
(query_manifests) and fetch are three separate Delta transactions - there is NO
cross-table atomic commit. Correctness is instead achieved by recoverable
transitions: every step's precondition is checkable from durable state, and
reconcile_run() restores a crashed run's budget state.

RECONCILIATION POLICY (documented, fail-safe direction): a run interrupted before
  its attempt completed leaves PENDING manifest attempts. reconcile_run marks
  them SKIPPED and releases up to min(pending_attempts, reserved_requests)
  reservations. In the Phase 4 test environment each suite uses an ISOLATED budget
  identity, so this release is exact. In a SHARED production budget, exact
  attribution of an outstanding reservation to one run requires a reservation
  ledger (proposal pending approval) - documented as a known limitation, never
  silently papered over. An uncertain outcome (F08: consumed but outcome row
  lost) is NEVER automatically refunded: consumption stays consumed (fail-safe
  against over-spending).

All budget testing in Phase 4 uses isolated mock budgets (fixtures) - the
production adzuna budget row is untouched.
"""

import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md


class BudgetBlockedError(RuntimeError):
    """Reservation blocked - reason carries a safe classification."""

    def __init__(self, reason: str, detail: dict = None):
        super().__init__(reason)
        self.reason = reason
        self.detail = detail or {}


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _budget_table() -> str:
    return md.table("metadata", "api_request_budget")


def get_budget_rows(source_id: str, budget_identity: str = None):
    t = _budget_table()
    where = f"source_id = '{_esc(source_id)}'"
    if budget_identity:
        where += f" AND budget_identity = '{_esc(budget_identity)}'"
    return _spark().sql(f"SELECT * FROM {t} WHERE {where} ORDER BY budget_id").collect()


_CONFLICT_TOKENS = ("ConcurrentAppend", "ConcurrentWrite", "ConcurrentDelete",
                     "ConcurrentTransaction", "DELTA_CONCURRENT", "MetadataChanged",
                     "ProtocolChanged", "ConcurrentDeleteRead")


def _is_delta_conflict(exc: Exception) -> bool:
    """Delta optimistic-concurrency abort (e.g. two guarded UPDATEs committing
    the same budget row at once). The transaction was rolled back - the CAS is
    safe to retry with a fresh pre-read."""
    msg = f"{type(exc).__name__}: {exc}"
    return any(tok in msg for tok in _CONFLICT_TOKENS)


def _conditional_update(budget_id: str, reserved_delta: int, consumed_delta: int,
                        guard_expr: str, max_retries: int = 8) -> int:
    """Optimistic guarded counter update; returns 1 when applied, 0 when rejected.

    Spark UPDATE reports no affected-row count, so application is verified by
    re-reading. The UPDATE's WHERE pins BOTH counters to the values we read
    (compare-and-swap): a concurrent modification makes it match zero rows, so a
    lost update is impossible. Verification then distinguishes three cases:
      * updated_at equals our write stamp        -> our update applied (success)
      * state unchanged from our read            -> guard rejected (0 after retries)
      * state moved past our read by another writer -> direction check: for
        increasing deltas success when the counter reached at least our target;
        for decreasing deltas success when it is at or below our target. The
        remaining ambiguity (two writers, same direction, interleaved re-read)
        is documented as a residual limitation of counter-based budgeting -
        closed exactly by the proposed reservation ledger (not implemented).

    Delta's optimistic concurrency can also abort the UPDATE itself when two
    guarded UPDATEs commit the same row concurrently (BR-19: 8 racing
    reservations). A concurrent-append abort is NOT a budget decision - the
    transaction rolled back - so it is retried with backoff and a fresh
    pre-read, up to max_retries; only guard rejections exhaust into a return 0
    (caller maps it to BudgetBlockedError 'budget_exhausted_or_raced_out').
    """
    t = _budget_table()
    for attempt in range(max_retries):
        pre = _spark().sql(
            f"SELECT reserved_requests AS r, consumed_requests AS c, updated_at AS u "
            f"FROM {t} WHERE budget_id = '{_esc(budget_id)}'").first()
        if pre is None:
            return 0
        new_r, new_c = pre["r"] + reserved_delta, pre["c"] + consumed_delta
        if new_r < 0 or new_c < 0:
            return 0  # would drive a counter negative - reject without writing
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
        try:
            _spark().sql(
                f"UPDATE {t} SET reserved_requests = {new_r}, consumed_requests = {new_c}, "
                f"updated_at = timestamp('{stamp}') "
                f"WHERE budget_id = '{_esc(budget_id)}' AND reserved_requests = {pre['r']} "
                f"AND consumed_requests = {pre['c']} AND {guard_expr}")
        except Exception as exc:  # noqa: BLE001
            if _is_delta_conflict(exc):
                time.sleep(0.05 * (attempt + 1))
                continue  # transaction aborted - retry the CAS with a fresh read
            raise
        try:
            post = _spark().sql(
                f"SELECT reserved_requests AS r, consumed_requests AS c, updated_at AS u "
                f"FROM {t} WHERE budget_id = '{_esc(budget_id)}'").first()
        except Exception as exc:  # noqa: BLE001
            if _is_delta_conflict(exc):
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
        if post is None:
            return 0
        if post["u"] is not None and str(post["u"])[:23] == stamp:
            return 1  # our write is the last applied state
        if post["r"] == pre["r"] and post["c"] == pre["c"]:
            time.sleep(0.05 * (attempt + 1))  # unchanged -> guard rejected; bounded retry
            continue
        # moved by a concurrent writer - arbitrate by direction
        if reserved_delta >= 0 and post["r"] >= new_r:
            return 1
        if reserved_delta < 0 and post["r"] <= new_r:
            return 1
        return 0
    return 0


def _release_ids(budget_ids) -> None:
    for bid in budget_ids:
        _conditional_update(bid, -1, 0, "reserved_requests >= 1")


def reserve(source_id: str, budget_identity: str, needed: int = 1) -> dict:
    """Reserve request allowance on ALL applicable windows of the identity."""
    rows = get_budget_rows(source_id, budget_identity)
    if not rows:
        raise BudgetBlockedError("budget_unknown",
                                 {"source_id": source_id, "identity": budget_identity})
    reserved_ids = []
    for row in rows:
        if not row["is_enabled"]:
            _release_ids(reserved_ids)
            raise BudgetBlockedError("budget_disabled", {"budget_id": row["budget_id"]})
        if row["request_limit"] is None:
            _release_ids(reserved_ids)
            raise BudgetBlockedError("budget_limit_unknown", {"budget_id": row["budget_id"]})
        ok = _conditional_update(
            row["budget_id"], int(needed), 0,
            f"is_enabled AND request_limit IS NOT NULL "
            f"AND reserved_requests + consumed_requests + {int(needed)} <= request_limit")
        if not ok:
            _release_ids(reserved_ids)
            raise BudgetBlockedError(
                "budget_exhausted_or_raced_out",
                {"budget_id": row["budget_id"],
                 "reserved": row["reserved_requests"],
                 "consumed": row["consumed_requests"],
                 "limit": row["request_limit"], "needed": needed})
        reserved_ids.append(row["budget_id"])
    return {"reserved": needed, "windows": reserved_ids}


def consume(source_id: str, budget_identity: str, count: int = 1) -> dict:
    """Move a completed attempt from reserved to consumed (guarded)."""
    rows = get_budget_rows(source_id, budget_identity)
    consumed_ids = []
    for row in rows:
        ok = _conditional_update(
            row["budget_id"], -int(count), int(count),
            f"reserved_requests >= {int(count)} AND is_enabled")
        if not ok:
            raise BudgetBlockedError("consume_without_reservation",
                                     {"budget_id": row["budget_id"]})
        consumed_ids.append(row["budget_id"])
    return {"consumed": count, "windows": consumed_ids}


def release(source_id: str, budget_identity: str, count: int = 1) -> dict:
    """Release outstanding reservations (recovery / pre-fetch aborts). Guarded so
    a release can never drive reserved_requests negative."""
    rows = get_budget_rows(source_id, budget_identity)
    released_ids = []
    for row in rows:
        ok = _conditional_update(
            row["budget_id"], -int(count), 0,
            f"reserved_requests >= {int(count)} AND is_enabled")
        if ok:
            released_ids.append(row["budget_id"])
    return {"released": count if released_ids else 0, "windows": released_ids}


def reconcile_run(run_id: str, source_id: str, budget_identity: str) -> dict:
    """Recovery reconciliation of a crashed run's budget state.

    Marks the run's PENDING manifest attempts SKIPPED (they never completed) and
    releases up to min(pending_count, reserved_requests) - exact for isolated
    budgets (Phase 4 tests), conservative upper bound for shared budgets
    (documented limitation; exact attribution needs the proposed ledger).
    Never touches consumed_requests: an uncertain outcome is not refunded.
    """
    from data_platform.ingestion import request_audit as audit
    pending = audit.pending_attempts(run_id)
    skipped = audit.skip_pending_attempts(run_id)
    rows = get_budget_rows(source_id, budget_identity)
    to_release = min(len(pending), sum(max(0, r["reserved_requests"]) for r in rows))
    if to_release > 0:
        release(source_id, budget_identity, to_release)
    return {"pending_found": len(pending), "skipped": skipped, "released": to_release}


def budget_state(source_id: str, budget_identity: str) -> dict:
    rows = get_budget_rows(source_id, budget_identity)
    return {r["budget_id"]: {"limit": r["request_limit"], "reserved": r["reserved_requests"],
                             "consumed": r["consumed_requests"],
                             "enabled": r["is_enabled"]} for r in rows}
