"""JobLens source permission and budget evaluation - RUNTIME (mode B). FAIL CLOSED.

Every external side effect (fetch, persist, publish) must pass these gates first.
Evaluation rules (blueprint v1.0):
  * Only an ACTIVE, UNEXPIRED, explicitly APPROVED record with evidence_reference grants.
  * Missing permission   = DENIED
  * Unknown permission   = DENIED (not in PERMISSION_TYPES)
  * Expired permission   = DENIED (effective_to passed)
  * Revoked permission   = DENIED (an active REVOKED record dominates)
  * Conflicting records   = DENIED (multiple active rows of any status)
  * Approval without evidence_reference = DENIED (evidence is mandatory)
Overlapping APPROVED intervals for the same (source, permission_type) are a data-quality
violation by construction; they DENY rather than guess.

Budgets fail closed too:
  * Missing budget record = BLOCKED (unknown budget)
  * Disabled budget       = BLOCKED
  * request_limit NULL    = BLOCKED (unknown limit - never invented)
  * reserved+consumed+needed > request_limit = BLOCKED (exhausted)
All reads go through config.settings.resolve_table_name() (test mode -> joblens.test.*).
"""

from datetime import datetime, timezone

from pyspark.sql import SparkSession

PERMISSION_TYPES = (
    "API_ACCESS", "RAW_STORAGE", "HISTORICAL_RETENTION", "INTERNAL_TRANSFORMATION",
    "INTERNAL_ANALYTICS", "PUBLIC_LISTINGS", "PUBLIC_JSON_REDISTRIBUTION",
    "PUBLIC_AGGREGATES", "PUBLIC_SALARY_DATA", "PUBLIC_SKILL_ANALYTICS", "CDN_DISTRIBUTION",
)


def _bootstrap_settings():
    """Load config/settings.py without requiring a package install (repo layout)."""
    import importlib.util
    from pathlib import Path

    settings_path = Path(__file__).resolve().parent.parent / "config" / "settings.py"
    spec = importlib.util.spec_from_file_location("jl_settings", settings_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_settings = _bootstrap_settings()


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(value: str) -> str:
    return str(value).replace("'", "''")


def _table(name: str) -> str:
    return _settings.resolve_table_name("metadata", name)


GRANTED = "GRANTED"
DENIED = "DENIED"


def epoch_micros(at: datetime) -> int:
    """Naive timestamps follow the repository UTC convention, never local time."""
    instant = (at.replace(tzinfo=timezone.utc) if at.utcoffset() is None
               else at.astimezone(timezone.utc))
    delta = instant - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def evaluate_source_permission(source_id: str, permission_type: str,
                               at: datetime = None) -> dict:
    """Resolve one source right across its entire history at [from, to).

    Keep legacy decision fields. Record the evaluated instant, applicable
    IDs and versions, and the winning interval without disclosing evidence text.
    """
    instant = epoch_micros(datetime.now(timezone.utc) if at is None else at)
    decision = dict(source_id=source_id, permission_type=permission_type,
                    evaluated_at_us=instant, decision=DENIED, permission_id=None,
                    permission_version=None, permission_status=None,
                    effective_from_us=None, effective_to_us=None, active_records=[])

    def deny(reason, status=None):
        return dict(decision, reason=reason, permission_status=status)

    if permission_type not in PERMISSION_TYPES or not isinstance(source_id, str) or not source_id.strip():
        return deny("unknown permission type or missing source")

    rows = _spark().sql(
        f"SELECT permission_id, permission_version, permission_status, evidence_reference, "
        f"unix_micros(effective_from) AS effective_from_us, "
        f"unix_micros(effective_to) AS effective_to_us FROM {_table('source_permissions')} "
        "WHERE source_id = :source AND permission_type = :right",
        args={"source": source_id, "right": permission_type}
    ).collect()
    if not rows:
        return deny("no permission record (missing = denied)")

    active = []
    expired = False
    for row in rows:
        start, end = row["effective_from_us"], row["effective_to_us"]
        if start is None or (end is not None and end < start):
            return deny("invalid permission interval")
        if end is not None and end <= instant:
            expired |= row["permission_status"] == "APPROVED"
        elif start <= instant:
            active.append(row)

    decision["active_records"] = sorted(
        (dict(permission_id=r["permission_id"], permission_version=r["permission_version"],
              permission_status=r["permission_status"]) for r in active),
        key=lambda r: (str(r["permission_id"]), str(r["permission_version"]), str(r["permission_status"])))
    if any(r["permission_status"] == "REVOKED" for r in active):
        return deny("active REVOKED record", "REVOKED")
    if len(active) > 1:
        return deny("conflicting active permission records")
    if not active:
        return deny("approval expired" if expired else "no active permission (possibly future)")
    row = active[0]
    status = row["permission_status"]
    if status != "APPROVED":
        return deny("approval expired" if expired else "active permission is not APPROVED", status)
    if not (row["evidence_reference"] or "").strip():
        return deny("APPROVED without evidence_reference", status)
    if not (row["permission_id"] or "").strip() or not row["permission_version"] or row["permission_version"] < 1:
        return deny("missing permission identity or version", status)
    return dict(decision, decision=GRANTED, reason="active APPROVED with evidence",
                permission_status=status, permission_id=row["permission_id"],
                permission_version=row["permission_version"],
                effective_from_us=row["effective_from_us"], effective_to_us=row["effective_to_us"])


def evaluate_request_budget(source_id: str, needed: int = 1) -> dict:
    """Evaluate whether `needed` requests may be reserved against the source budget.

    Fail-closed: unknown budget, disabled budget, unknown limit, or exhausted budget
    all BLOCK. Does NOT reserve anything - reservation is a Phase 4 write operation.
    """
    rows = _spark().sql(
        f"SELECT * FROM {_table('api_request_budget')} "
        f"WHERE source_id = '{_esc(source_id)}' LIMIT 10"
    ).collect()
    if not rows:
        return {"allowed": False, "reason": "no budget record (unknown budget blocks requests)"}

    blocked_by = []
    for r in rows:
        if not r["is_enabled"]:
            blocked_by.append(f"budget {r['budget_id']} disabled")
        elif r["request_limit"] is None:
            blocked_by.append(f"budget {r['budget_id']} has UNKNOWN request_limit")
        elif r["reserved_requests"] + r["consumed_requests"] + needed > r["request_limit"]:
            blocked_by.append(f"budget {r['budget_id']} exhausted")

    if blocked_by:
        return {"allowed": False, "reason": "; ".join(blocked_by), "budgets": len(rows)}
    return {"allowed": True, "reason": "budget available", "budgets": len(rows)}


def is_ingestion_allowed(source_id: str) -> dict:
    """Composite gate for the fetch task: source enabled + API_ACCESS granted + budget OK.

    Returns {allowed, reasons: [...]}. ALL conditions must hold; any failure is listed.
    """
    reasons = []

    cfg_rows = _spark().sql(
        f"SELECT is_enabled FROM {_table('source_config')} "
        f"WHERE source_id = '{_esc(source_id)}' LIMIT 2"
    ).collect()
    if not cfg_rows:
        reasons.append("source not configured")
    elif len(cfg_rows) > 1:
        reasons.append("duplicate source_config rows - refusing to guess")
    elif not cfg_rows[0]["is_enabled"]:
        reasons.append("source disabled")

    perm = evaluate_source_permission(source_id, "API_ACCESS")
    if perm["decision"] != GRANTED:
        reasons.append(f"API_ACCESS denied: {perm['reason']}")

    budget = evaluate_request_budget(source_id)
    if not budget["allowed"]:
        reasons.append(f"budget blocked: {budget['reason']}")

    # Application-config hard floor: no live external calls are authorized at all yet.
    if _settings.ALLOW_EXTERNAL_CALLS is False:
        reasons.append("application config ALLOW_EXTERNAL_CALLS=False")
    if _settings.APPROVED_TEST_CALLS_REMAINING <= 0:
        reasons.append("approved test calls remaining = 0")

    return {"allowed": not reasons, "reasons": reasons}
