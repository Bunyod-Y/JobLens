"""JobLens safe request manifest tracking (Phase 4).

Reuses Phase 3's metadata.query_manifests (append-only per-attempt rows) via
metadata_reader.record_query_attempt, and adds the Phase 4 completion update:

  record_pending_attempt(...) : append one PENDING row BEFORE the request executes
      (durable attempt identity; the reservation is already held when this runs).
  complete_attempt(...)        : conditional UPDATE of the PENDING row to its final
      status. Replay of a completed attempt finds the existing non-PENDING row and
      skips (no duplicate charge, no duplicate row).
  attempt_status(...)          : replay/eligibility lookup for one (request_id,
      attempt_number) - the ingestion service uses it to decide whether a request
      still needs executing during recovery.

ALLOWLISTED PARAMETERS ONLY (BR-30): request_params keeps exclusively keys in
SAFE_PARAM_KEYS whose values are scalar-safe (str/int/float/bool/None). Anything
else - credentials, app ids/keys, auth headers, credential-bearing URLs, raw
exception messages - never enters storage. sanitize_params() is applied at the
boundary; values that merely LOOK like secrets are rejected defensively.

FAILURE OBSERVABILITY: a failed request MUST remain observable - failures are
recorded with a safe error_code classification and full timing/duration; retry
lineage is preserved via retry_of_request_id and attempt_number (every simulated
retry counts as a separate attempt row). If request auditing itself fails
(failure F08), the caller stops issuing further requests until reconciliation is
possible - the audit write precedes every fetch.
"""

from datetime import datetime, timezone

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md


SAFE_PARAM_KEYS = ("country", "country_alias", "page", "page_size",
                   "lookback_days", "results", "role_alias", "what",
                   "content_type", "simulated")

_SECRET_MARKERS = ("secret", "token", "password", "credential", "authorization",
                   "api_key", "app_key", "apikey", "client_secret")


class AuditWriteError(RuntimeError):
    """Request manifest write/update failed - stop subsequent requests."""


def _spark():
    return SparkSession.getActiveSession()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _sql_str(v) -> str:
    return "NULL" if v is None else chr(39) + _esc(v) + chr(39)


def _manifest() -> str:
    return md.table("metadata", "query_manifests")


def sanitize_params(params: dict) -> dict:
    """Allowlist + defensive scrub. Non-allowlisted keys and secret-looking
    material are dropped entirely (never stored, even redacted)."""
    if not params:
        return {}
    safe = {}
    for key, value in params.items():
        key_l = str(key).lower()
        if key_l not in SAFE_PARAM_KEYS:
            continue
        if any(marker in key_l for marker in _SECRET_MARKERS):
            continue
        if isinstance(value, (str, int, float, bool)) or value is None:
            text = str(value)
            if any(marker in text.lower() for marker in _SECRET_MARKERS) \
                    or len(text) > 256:
                continue
            safe[key] = value
    return safe


def record_pending_attempt(request_id: str, run_id: str, source_id: str,
                             request_sequence: int, attempt_number: int,
                             scope_id: str = None, retry_of_request_id: str = None,
                             request_params: dict = None, started_at=None):
    """Durable PENDING attempt identity before the request executes."""
    started_at = started_at or _now()
    md.record_query_attempt(
        request_id=request_id, run_id=run_id, source_id=source_id,
        request_sequence=request_sequence, attempt_number=attempt_number,
        request_status="PENDING", scope_id=scope_id,
        retry_of_request_id=retry_of_request_id,
        request_params=sanitize_params(request_params),
        request_started_at=started_at)
    row = attempt_status(request_id, attempt_number, run_id)
    if row is None or row["request_status"] != "PENDING" or row["source_id"] != source_id:
        raise AuditWriteError("pending attempt not confirmed")


def attempt_status(request_id: str, attempt_number: int, run_id: str):
    """Row for one attempt, or None if it does not exist (replay/eligibility)."""
    rows = _spark().sql(
        f"SELECT * FROM {_manifest()} WHERE run_id = '{_esc(run_id)}' "
        f"AND request_id = '{_esc(request_id)}' "
        f"AND attempt_number = {int(attempt_number)}").collect()
    if len(rows) > 1:
        raise AuditWriteError(
            f"duplicate manifest rows for {request_id}#{attempt_number} in run {run_id}")
    return rows[0] if rows else None


def complete_attempt(request_id: str, attempt_number: int, run_id: str,
                       request_status: str, request_completed_at=None, http_status=None,
                       records_received=None, duration_ms=None, error_code=None,
                       retry_after_seconds=None):
    """PENDING -> final outcome (conditional; a completed row is never re-written).

    Idempotent: completing an already-completed attempt with the same status is a
    no-op; with a DIFFERENT status it raises (divergent replays are surfaced, not
    merged silently).
    """
    existing = attempt_status(request_id, attempt_number, run_id)
    if existing is None:
        raise AuditWriteError(
            f"attempt {request_id}#{attempt_number} not found for completion")
    if existing["request_status"] != "PENDING":
        if existing["request_status"] == request_status:
            return {"updated": 0, "already": existing["request_status"]}
        raise AuditWriteError(
            f"attempt {request_id}#{attempt_number} already completed as "
            f"{existing['request_status']}; refusing divergent completion to {request_status}")
    completed_at = request_completed_at or _now()
    _spark().sql(
        f"UPDATE {_manifest()} SET request_status = '{_esc(request_status)}', "
        f"  request_completed_at = timestamp('"
        f"{completed_at.strftime('%Y-%m-%d %H:%M:%S.%f')}'), "
        f"  http_status = {int(http_status) if http_status is not None else 'NULL'}, "
        f"  records_received = {int(records_received) if records_received is not None else 'NULL'}, "
        f"  duration_ms = {int(duration_ms) if duration_ms is not None else 'NULL'}, "
        f"  error_code = {_sql_str(error_code)}, "
        f"  retry_after_seconds = {int(retry_after_seconds) if retry_after_seconds is not None else 'NULL'} "
        f"WHERE run_id = '{_esc(run_id)}' AND request_id = '{_esc(request_id)}' "
        f"AND attempt_number = {int(attempt_number)} AND request_status = 'PENDING'")
    return {"updated": 1, "already": None}


def latest_attempt_status(request_id: str, run_id: str):
    """Highest-attempt-number row for a request in a run, or None. Used by the
    ingestion service to decide replay vs re-execution during recovery."""
    rows = _spark().sql(
        f"SELECT * FROM {_manifest()} WHERE run_id = '{_esc(run_id)}' "
        f"AND request_id = '{_esc(request_id)}' ORDER BY attempt_number DESC "
        f"LIMIT 1").collect()
    return rows[0] if rows else None


def attempts_for_run(run_id: str):
    return _spark().sql(
        f"SELECT * FROM {_manifest()} WHERE run_id = '{_esc(run_id)}' "
        f"ORDER BY request_sequence, attempt_number").collect()


def pending_attempts(run_id: str):
    return _spark().sql(
        f"SELECT * FROM {_manifest()} WHERE run_id = '{_esc(run_id)}' "
        f"AND request_status = 'PENDING'").collect()


def skip_pending_attempts(run_id: str) -> int:
    """Recovery: a PENDING attempt never completed - mark SKIPPED (observable)."""
    return _spark().sql(
        f"UPDATE {_manifest()} SET request_status = 'SKIPPED' "
        f"WHERE run_id = '{_esc(run_id)}' AND request_status = 'PENDING'").count()


def block_manifest_row(request_id: str, run_id: str, source_id: str, reason: str):
    """Record a BLOCKED pseudo-attempt when preflight eligibility fails before any
    request executes (observable, but no budget interaction)."""
    md.record_query_attempt(
        request_id=request_id, run_id=run_id, source_id=source_id,
        request_sequence=1, attempt_number=1, request_status="BLOCKED",
        request_params={}, request_started_at=_now(), request_completed_at=_now(),
        error_code=reason)
