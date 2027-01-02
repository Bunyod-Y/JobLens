"""Attempt-owned budget transitions. Each Delta MERGE writes the counters
and evidence together. Only a confirmed transition on every window can
authorize the next step. Uncertain charges are never automatically refunded.
"""

import json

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


def attempt_key(run_id: str, request_id: str, attempt_number: int) -> str:
    return json.dumps([run_id, request_id, attempt_number], separators=(",", ":"))


def _evidence(row):
    """Legacy consumption stays charged. Unattributed holds freeze this identity."""
    if "attempt_states" not in row:
        raise BudgetBlockedError("budget_schema_missing")
    states = row["attempt_states"] or {}
    held = 0
    for value in states.values():
        status, _, count = (value or "").partition(":")
        if status not in ("reserved", "consumed", "released") or not count.isdecimal() or int(count) < 1:
            raise BudgetBlockedError("budget_evidence_invalid")
        if status == "reserved":
            held += int(count)
    if held != row["reserved_requests"]:
        raise BudgetBlockedError("budget_unattributed_reservation")
    return states


def _transition(source_id, budget_identity, key, count, action):
    if not isinstance(key, str) or not key.strip() or not budget_identity:
        raise BudgetBlockedError("budget_identity_missing")
    if type(count) is not int or count <= 0:
        raise BudgetBlockedError("invalid_request_count")

    rows = get_budget_rows(source_id, budget_identity)
    ids = [row["budget_id"] for row in rows]
    if not ids:
        raise BudgetBlockedError("budget_unknown")
    if len(set(ids)) != len(ids) or len({r["budget_window"] for r in rows}) != len(ids):
        raise BudgetBlockedError("duplicate_budget_window")

    reserving = action == "reserved"
    held = f"reserved:{count}"
    state = f"{action}:{count}"
    for row in rows:
        evidence = _evidence(row)
        if reserving:
            if key in evidence:
                raise BudgetBlockedError("duplicate_reservation")
            if not row["is_enabled"]:
                raise BudgetBlockedError("budget_disabled")
            if row["request_limit"] is None:
                raise BudgetBlockedError("budget_limit_unknown")
            if row["reserved_requests"] + row["consumed_requests"] + count > row["request_limit"]:
                raise BudgetBlockedError("budget_exhausted_or_raced_out")
        elif evidence.get(key) != held:
            raise BudgetBlockedError("missing_reservation")

    # Guard the transition itself. No timestamp or counter comparison can
    # identify the winning writer. Keep terminal keys to reject delayed retries.
    guard = ("element_at(attempt_states, :key) IS NULL AND is_enabled "
             "AND reserved_requests + consumed_requests + :n <= request_limit"
             if reserving else
             "element_at(attempt_states, :key) = :held AND reserved_requests >= :n")
    if action == "consumed":
        guard += " AND is_enabled AND reserved_requests + consumed_requests <= request_limit"
    args = {"key": key, "state": state, "source": source_id, "identity": budget_identity,
            "n": count, "reserved_delta": count if reserving else -count,
            "consumed_delta": count if action == "consumed" else 0}
    if not reserving:
        args["held"] = held
    # A single source row exists only when *all* windows qualify in the
    # transaction snapshot. A capacity race must not leave a partial hold.
    args["windows"] = len(ids)
    table = _budget_table()
    statement = f"""
        MERGE INTO {table} AS target
        USING (
          SELECT count(*) AS eligible FROM {table}
          WHERE source_id = :source AND budget_identity = :identity
          HAVING count(*) = :windows AND count_if({guard}) = :windows
        ) AS ready
        ON target.source_id = :source AND target.budget_identity = :identity
        WHEN MATCHED AND {guard} THEN UPDATE SET
          reserved_requests = reserved_requests + :reserved_delta,
          consumed_requests = consumed_requests + :consumed_delta,
          attempt_states = map_concat(
            map_filter(coalesce(attempt_states, cast(map() as map<string,string>)),
                       (k, v) -> k <> :key), map(:key, :state)),
          updated_at = current_timestamp()
    """
    try:
        result = _spark().sql(statement, args=args).collect()
        affected = result[0]["num_affected_rows"] if len(result) == 1 else None
        if type(affected) is not int:
            raise BudgetBlockedError("budget_write_unknown")
        if affected != len(ids):
            raise BudgetBlockedError("budget_write_rejected" if affected == 0
                                     else "budget_write_unknown")
        evidence = get_budget_rows(source_id, budget_identity)
        if ([r["budget_id"] for r in evidence] != ids or
                any(_evidence(r).get(key) != state for r in evidence)):
            raise BudgetBlockedError("budget_write_unknown")
    except BudgetBlockedError:
        raise
    except Exception as exc:
        # Includes lost acknowledgements and failed verification. Never retry
        # or compensate a statement that might have committed.
        raise BudgetBlockedError("budget_write_unknown") from exc
    return {action: count, "windows": ids, "reservation_id": key}


def reserve(source_id, budget_identity, needed=1, *, reservation_id):
    return _transition(source_id, budget_identity, reservation_id, needed, "reserved")


def consume(source_id, budget_identity, count=1, *, reservation_id):
    """Charge before dispatch, even if the response never arrives."""
    return _transition(source_id, budget_identity, reservation_id, count, "consumed")


def release(source_id, budget_identity, count=1, *, reservation_id):
    return _transition(source_id, budget_identity, reservation_id, count, "released")


def reconcile_run(run_id: str, source_id: str, budget_identity: str) -> dict:
    """Only this run's provably uncharged holds can be released."""
    from data_platform.ingestion import request_audit as audit
    pending = audit.pending_attempts(run_id)
    released = 0
    for row in pending:
        key = attempt_key(run_id, row["request_id"], row["attempt_number"])
        windows = get_budget_rows(source_id, budget_identity)
        states = {_evidence(w).get(key) for w in windows}
        if states == {"reserved:1"}:
            release(source_id, budget_identity, reservation_id=key)
            released += 1
        elif states not in ({"consumed:1"}, {"released:1"}):
            raise BudgetBlockedError("budget_evidence_missing")
    skipped = audit.skip_pending_attempts(run_id)
    return {"pending_found": len(pending), "skipped": skipped, "released": released}


def budget_state(source_id: str, budget_identity: str) -> dict:
    rows = get_budget_rows(source_id, budget_identity)
    return {r["budget_id"]: {"limit": r["request_limit"], "reserved": r["reserved_requests"],
                             "consumed": r["consumed_requests"],
                             "enabled": r["is_enabled"]} for r in rows}
