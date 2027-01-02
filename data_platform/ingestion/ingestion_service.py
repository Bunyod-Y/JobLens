"""JobLens Bronze ingestion orchestration (Phase 4).

Runs the complete mock ingestion flow, metadata-driven and idempotent:

  eligibility -> run lifecycle -> per request: [reserve -> audit PENDING -> consume -> fetch
  -> validate -> audit outcome] -> change detection -> Bronze persist
  -> helper update -> observations -> Bronze DQ -> coverage -> checkpoint ->
  finalize run.

SAFETY: only network-free adapters (adapter.external == False) are accepted. A
future external AdzunaAdapter will additionally require
settings.ALLOW_EXTERNAL_CALLS=True and an approved call allowance - the external
adapter is refused here by construction, so the existing fail-closed gates stay
intact without weakening.

MOCK ELIGIBILITY (explicitly separate from the external path, which remains
blocked by permissions.is_ingestion_allowed): source_config row exists, is
unique and enabled; API_ACCESS and RAW_STORAGE permissions GRANTED (Phase 3
evaluate_source_permission); budget known, enabled, with capacity for one request
(Phase 3 evaluate_request_budget + guarded reserve). The mock path never touches
ALLOW_EXTERNAL_CALLS / APPROVED_TEST_CALLS_REMAINING because those gates exist to
prevent EXTERNAL network effects, and the mock has none.

FAILURE INJECTION F01..F08 (test-only): each point raises IngestionInterrupt AFTER
its boundary's durable write, simulating a hard process crash (the run row is left
RUNNING - a real crash cannot tidy up). Recovery = re-running with the same run_id
in RECOVERY mode: completed attempts are NOT re-charged, persisted Bronze versions
are not duplicated, missing helper/observation/checkpoint state is reconciled, and
stale PENDING attempts are SKIPPED with their outstanding reservations released.

DELIVERY GUARANTEE (honest): idempotent, effectively-once STATE per logical run;
NOT exactly-once execution. See docs/ingestion_recovery.md for the F01..F08 matrix
and what a real source would additionally need (durable response staging).
"""

from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from data_platform.bronze import bronze_writer as bw, hash_reconciliation
from data_platform.bronze.change_detection import extract_batch, build_incoming_df, \
    resolve_conflicts, classify
from data_platform.ingestion import request_audit as audit
from data_platform.ingestion import request_budget
from data_platform.ingestion.base_adapter import SourceRequest
from data_platform.quality import bronze_checks
from data_platform.shared import checkpoint_manager as cm
from data_platform.shared import metadata_reader as md
from data_platform.shared import run_manager as rm
from data_platform.shared.permissions import evaluate_source_permission, \
    evaluate_request_budget


FAIL_POINTS = ("F01", "F02", "F03", "F04", "F05", "F06", "F07", "F08")


class IngestionInterrupt(RuntimeError):
    """Injected hard-crash at a boundary; carries the last durable state summary."""

    def __init__(self, point: str, state: dict):
        super().__init__(f"injected failure at {point}")
        self.point = point
        self.state = state


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _spark():
    return SparkSession.getActiveSession()


def _inject(point: str, injection: dict, state: dict):
    if injection and injection.get("point") == point:
        raise IngestionInterrupt(point, state)


class _AlreadyCounted:
    """Budget of an adapter that replays stored answers: its requests were counted when sent."""
    BudgetBlockedError = request_budget.BudgetBlockedError
    attempt_key = staticmethod(request_budget.attempt_key)

    @staticmethod
    def reserve(*args, reservation_id=None):
        return None

    consume = release = budget_state = reserve

    @staticmethod
    def reconcile_run(run_id, *args):
        return {"skipped": audit.skip_pending_attempts(run_id)}


def check_mock_eligibility(source_id: str, needs_budget: bool = True) -> dict:
    """Separate, explicitly test-only eligibility for network-free adapters."""
    reasons = []
    try:
        cfg = md.get_source_config(source_id)
        if not cfg["is_enabled"]:
            reasons.append("source_disabled")
    except Exception:
        reasons.append("source_config_missing_or_duplicate")

    for permission_type in ("API_ACCESS", "RAW_STORAGE"):
        decision = evaluate_source_permission(source_id, permission_type)
        if decision["decision"] != "GRANTED":
            reasons.append(f"{permission_type}_not_granted:{decision['reason']}")

    try:
        budget = evaluate_request_budget(source_id, needed=1) if needs_budget else {"allowed": True}
        if not budget["allowed"]:
            reasons.append(f"budget_not_allowed:{budget['reason']}")
    except Exception:
        reasons.append("budget_evaluation_failed")

    return {"allowed": not reasons, "reasons": reasons}


def _next_attempt_number(run_id: str, request_id: str) -> int:
    rows = _spark().sql(
        f"SELECT MAX(attempt_number) AS m FROM {md.table('metadata', 'query_manifests')} "
        f"WHERE run_id = '{_esc(run_id)}' AND request_id = '{_esc(request_id)}'").collect()
    return (rows[0]["m"] or 0) + 1


def run_ingestion(adapter, config: dict, run_id: str = None,
                   failure_injection: dict = None, run_mode: str = "MANUAL") -> dict:
    """Execute one complete mock ingestion run (or replay/recover a run).

    config keys: pipeline_name, source_id, country_code, role_id, role_alias,
    page_size, lookback_days, budget_identity, request_params (optional),
    overlap_seconds (optional).
    """
    if adapter.external:
        raise ValueError(
            "external adapters are not permitted in Phase 4; only network-free "
            "adapters (external=False) may run while ALLOW_EXTERNAL_CALLS=False")
    injection = failure_injection or {}
    replays = adapter.replays_stored_answers is True  # anything else is charged
    budget = _AlreadyCounted if replays else request_budget
    source_id = adapter.source_id
    country = config["country_code"]
    role_id = config["role_id"]
    scope_id = f"{source_id}:{country}:{role_id}"
    budget_identity = config["budget_identity"]
    page_size = int(config["page_size"])
    lookback_days = int(config["lookback_days"])
    params = audit.sanitize_params(config.get("request_params") or {
        "country": country, "country_alias": country, "page_size": page_size,
        "lookback_days": lookback_days, "role_alias": config["role_alias"],
        "what": config["role_alias"], "content_type": "application/json",
        "simulated": not replays})

    # ---- 1. Logical run identity (replay reuses it; scope conflict raises) ----
    run = rm.initialize_run(config["pipeline_name"], run_mode, source_id, country,
                            role_id, run_id=run_id)
    run_id = run["run_id"]
    if run["status"] in ("SUCCESS", "PARTIAL", "FAILED", "BLOCKED", "CANCELLED"):
        return {"run_id": run_id, "status": run["status"], "replay": True,
                "message": "completed run replayed - no new rows, requests or charges",
                "manifest_rows_for_run": len(audit.attempts_for_run(run_id))}

    recovery = None
    recovering = run["status"] == "RUNNING"
    if recovering:
        # A previous execution crashed mid-run: reconcile stale state first.
        recovery = budget.reconcile_run(run_id, source_id, budget_identity)

    # ---- 2. Eligibility ----
    eligibility = (check_mock_eligibility(source_id, needs_budget=False) if replays
                   else check_mock_eligibility(source_id))
    if not eligibility["allowed"]:
        reason = "+".join(eligibility["reasons"])[:120]
        if run["status"] == "CREATED":
            audit.block_manifest_row(f"{run_id[:8]}-preflight", run_id, source_id,
                                      f"preflight_blocked:{reason}")
            rm.block_run(run_id, f"preflight_blocked:{reason}")
        return {"run_id": run_id, "status": "BLOCKED", "replay": False,
                "eligibility": eligibility, "recovery": recovery}

    # ---- 3. RUNNING ----
    if run["status"] == "CREATED":
        rm.update_run_status(run_id, "RUNNING")
    run_row = md.get_pipeline_run(run_id)
    ingested_at = run_row["started_at"]
    if ingested_at is None:
        raise ValueError("Missing logical run timestamp; refusing to invent a new window")
    window_end = ingested_at
    window_start = ingested_at - timedelta(days=lookback_days)

    # ---- 4. Plan pages ----
    plan = adapter.plan_pages(country, config["role_alias"], lookback_days, page_size)
    requests = [SourceRequest(request_id=f"{run_id[:8]}-p{page}", request_sequence=seq,
                               page=page, page_size=page_size, lookback_days=lookback_days)
                for seq, page in enumerate(range(1, plan.pages + 1), start=1)]

    # ---- 5. Execute requests (reserve -> audit PENDING -> consume -> fetch -> outcome) ----
    collected_eligible, collected_rejected = [], []
    order_cursor = 0
    requests_attempted = 0
    successful_pages = 0
    all_succeeded = True
    budget_blocked = False

    for req in requests:
        existing = audit.latest_attempt_status(req.request_id, run_id)
        if existing is not None and existing["request_status"] == "SUCCESS":
            # Recovery replay of a completed request: re-derive the records from the
            # deterministic adapter WITHOUT a new reservation, charge or manifest
            # row. (For a real source this requires durable response staging -
            # documented limitation, deliberately not assumed as a guarantee.)
            resp = adapter.fetch_page(req, country, config["role_alias"])
            if resp.success:
                eligible, rejected = extract_batch(
                    resp.records, source_id, country, req.request_id, order_cursor,
                    {"scope_id": scope_id, "role_alias": config["role_alias"],
                     "page": req.page, "page_size": page_size,
                     "lookback_days": lookback_days})
                order_cursor += len(resp.records)
                collected_eligible += eligible
                collected_rejected += rejected
                successful_pages += 1
            # The request WAS attempted (durable manifest evidence) - a replay
            # must report the same requests_attempted the crash's manifest shows,
            # or BR-DQ-07 reconciliation would fail the recovered run.
            requests_attempted += 1
            continue

        attempt_number = _next_attempt_number(run_id, req.request_id)
        _inject("F01", injection, {"run_id": run_id, "request": req.request_id,
                                   "last_durable": "run_row_running"})
        key = budget.attempt_key(run_id, req.request_id, attempt_number)
        try:
            budget.reserve(source_id, budget_identity, reservation_id=key)
        except budget.BudgetBlockedError as exc:
            if exc.reason not in ("budget_exhausted_or_raced_out", "budget_disabled",
                                  "budget_limit_unknown", "budget_unknown"):
                raise
            # Budget exhausted (or raced out) mid-run: record a BLOCKED pseudo-attempt
            # (no budget interaction), stop issuing requests, never advance coverage.
            all_succeeded = False
            budget_blocked = True
            audit.block_manifest_row(f"{req.request_id}-budget", run_id, source_id,
                                      f"budget_blocked:{exc.reason}")
            break
        try:
            audit.record_pending_attempt(
                req.request_id, run_id, source_id, req.request_sequence, attempt_number,
                scope_id=scope_id, request_params=dict(params, page=req.page))
        except Exception:
            budget.release(source_id, budget_identity, reservation_id=key)  # rollback reservation
            raise
        _inject("F02", injection, {"run_id": run_id, "request": req.request_id,
                                   "last_durable": "reserved_and_pending_audit"})

        budget.consume(source_id, budget_identity, reservation_id=key)
        started = _now()
        resp = adapter.fetch_page(req, country, config["role_alias"])
        valid, reason = adapter.validate_response(resp)
        duration_ms = int((datetime.now(timezone.utc).replace(tzinfo=None) - started)
                          .total_seconds() * 1000)
        if not valid:
            resp.success = False
            resp.error_code = resp.error_code or f"INVALID_RESPONSE:{reason}"

        _inject("F08", injection, {"run_id": run_id, "request": req.request_id,
                                   "last_durable": "consumed_pending_outcome"})
        audit.complete_attempt(
            req.request_id, attempt_number, run_id,
            request_status="SUCCESS" if resp.success else "FAILED",
            http_status=resp.status if resp.status else None,
            records_received=len(resp.records) if resp.success else 0,
            duration_ms=duration_ms, error_code=resp.error_code,
            retry_after_seconds=resp.retry_after_seconds)
        requests_attempted += 1

        if resp.success:
            eligible, rejected = extract_batch(
                resp.records, source_id, country, req.request_id, order_cursor,
                {"scope_id": scope_id, "role_alias": config["role_alias"],
                 "page": req.page, "page_size": page_size,
                 "lookback_days": lookback_days})
            order_cursor += len(resp.records)
            collected_eligible += eligible
            collected_rejected += rejected
            successful_pages += 1
        else:
            all_succeeded = False

    _inject("F03", injection, {"run_id": run_id, "last_durable": "attempts_completed"})

    # ---- 6. Change detection ----
    winners = None
    if collected_eligible:
        incoming = build_incoming_df(collected_eligible)
        winners, conflicts = resolve_conflicts(incoming)
        if recovering:
            bw.verify_replay_observations(winners, run_id)
        as_of = {"run_id": run_id, "ingested_at": ingested_at} if recovering else {}
        classified = classify(winners, bw.helper_table(), **as_of)
        conflict_count = conflicts.count()
    else:
        classified = None
        conflict_count = 0

    # ---- 7. Persist (idempotent; replays no-op) ----
    # Write and verify evidence first, including batches with no usable identity.
    # Exceptions leave the run recoverable (RUNNING) and never reach the checkpoint.
    bw.persist_rejections(collected_rejected, run_id, source_id, ingested_at)
    bronze_result = (bw.persist_bronze_versions(classified, run_id, source_id, ingested_at)
                     if classified is not None
                     else {"attempted": 0, "inserted": 0, "present_for_run": 0})
    _inject("F04", injection, {"run_id": run_id, "last_durable": "bronze_persisted",
                               "bronze_result": bronze_result})
    if classified is None:
        helper_result = {"fed": 0, "current_for_run": 0}
    elif recovering:
        # A missing helper may already have a newer authoritative winner.
        rec = hash_reconciliation.reconcile_run(run_id, winners)
        helper_result = {"fed": winners.count(), "current_for_run": rec["run_versions_reconciled"]}
    else:
        helper_result = bw.update_latest_hash(classified, run_id, source_id, ingested_at)
    _inject("F05", injection, {"run_id": run_id, "last_durable": "helper_updated",
                               "helper_result": helper_result})
    obs_result = (bw.record_observations(winners, run_id, source_id, ingested_at)
                  if classified is not None else {"observed": 0, "recorded": 0})
    _inject("F06", injection, {"run_id": run_id, "last_durable": "observations_recorded",
                               "obs_result": obs_result})

    # Run-level truth is read back from the DURABLE observation rows (recovery-safe
    # metrics: a replay of a crashed run reports what actually happened, not the
    # recomputed in-memory classification).
    counts = {"NEW": 0, "CHANGED": 0, "UNCHANGED": 0}
    for r in _spark().sql(
            f"SELECT observation_status, COUNT(*) AS c FROM "
            f"{md.table('metadata', 'posting_observations')} "
            f"WHERE run_id = '{_esc(run_id)}' GROUP BY observation_status").collect():
        counts[r["observation_status"]] = r["c"]

    # ---- 8. Bronze DQ (critical failures block the checkpoint) ----
    dq = bronze_checks.run_bronze_checks(
        run_id, source_id, expected_records_received=order_cursor,
        expected_requests_attempted=requests_attempted,
        rejected_count=len(collected_rejected))

    # ---- 9. Coverage + checkpoint ----
    coverage = cm.evaluate_coverage(
        planned_pages=len(requests), completed_pages=successful_pages,
        source_reported_total=plan.total_available or 0,
        records_retrieved=order_cursor, all_requests_succeeded=all_succeeded)

    records_seen = (counts["NEW"] + counts["CHANGED"] + counts["UNCHANGED"])
    if not (obs_result["recorded"] == records_seen == obs_result["observed"]):
        raise RuntimeError("Bronze observation counts did not reconcile")
    pre = cm.can_advance_checkpoint(
        coverage=coverage,
        bronze_persisted=True,
        observations_recorded=True,
        no_critical_dq_failure=not dq["critical_failures"],
        audit_available=True,
        no_unresolved_conflicts=True)  # conflicts are resolved deterministically
    checkpoint_result = {"advanced": False, "reason": pre["blocking_reasons"] or "ok"}
    current = md.get_checkpoint(source_id, country, role_id) if recovering and pre["can_advance"] else None
    if (current is not None and current["last_complete_window_end"] is not None
            and window_end <= current["last_complete_window_end"]
            and current["last_successful_run_id"] != run_id):
        checkpoint_result = {"advanced": False, "reason": "already covered by a later run"}
    elif pre["can_advance"]:
        checkpoint_result = cm.advance_checkpoint(
            scope_id, run_id, window_start, window_end,
            overlap_seconds=int(config.get("overlap_seconds", 0)), preconditions=pre)
        _inject("F07", injection, {"run_id": run_id, "last_durable": "checkpoint_advanced",
                                   "checkpoint": checkpoint_result})

    # ---- 10. Finalize ----
    metrics = {"records_received": order_cursor, "records_inserted": counts["NEW"],
               "records_updated": counts["CHANGED"], "records_unchanged": counts["UNCHANGED"],
               "records_quarantined": len(collected_rejected),
               "requests_attempted": requests_attempted}
    if dq["critical_failures"]:
        outcome, error_code = "FAILED", "critical_dq_failure"
    elif budget_blocked and requests_attempted == 0:
        outcome, error_code = "FAILED", "budget_blocked_before_first_request"
    elif not all_succeeded:
        outcome, error_code = "PARTIAL", "request_failure"
    elif coverage["coverage"] != "COMPLETE":
        outcome, error_code = "PARTIAL", "incomplete_coverage"
    else:
        outcome, error_code = "SUCCESS", None
    rm.finalize_run(run_id, outcome, metrics, error_code=error_code)

    return {
        "run_id": run_id, "status": outcome, "replay": False, "recovery": recovery,
        "coverage": coverage, "classification_counts": counts,
        "conflicts": conflict_count, "bronze": bronze_result, "helper": helper_result,
        "observations": obs_result, "dq": dq, "checkpoint": checkpoint_result,
        "metrics": metrics, "rejected": len(collected_rejected),
        "budget": budget.budget_state(source_id, budget_identity),
    }
