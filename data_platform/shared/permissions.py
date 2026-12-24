"""JobLens source permission and budget evaluation - RUNTIME (mode B). FAIL CLOSED.

Every external side effect (fetch, persist, publish) must pass these gates first.
Evaluation rules (blueprint v1.0):
  * Only an ACTIVE, UNEXPIRED, explicitly APPROVED record with evidence_reference grants.
  * Missing permission   = DENIED
  * Unknown permission   = DENIED (not in PERMISSION_TYPES)
  * Expired permission   = DENIED (effective_to passed)
  * Revoked permission   = DENIED (an active REVOKED record dominates)
  * Conflicting records   = DENIED (more than one overlapping APPROVED interval)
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


def evaluate_source_permission(source_id: str, permission_type: str,
                               at: datetime = None) -> dict:
    """Evaluate one permission scope at a point in time (default: now, UTC).

    Returns {decision, reason, permission_status, permission_id}. The decision is
    GRANTED only when every fail-closed rule passes.
    """
    at = at or datetime.now(timezone.utc)
    at_naive = at.astimezone(timezone.utc).replace(tzinfo=None)

    if permission_type not in PERMISSION_TYPES:
        return {"decision": DENIED, "reason": f"unknown permission type {permission_type!r}",
                "permission_status": None, "permission_id": None}

    rows = _spark().sql(
        f"SELECT permission_id, permission_status, effective_from, effective_to, "
        f"evidence_reference FROM {_table('source_permissions')} "
        f"WHERE source_id = '{_esc(source_id)}' "
        f"AND permission_type = '{_esc(permission_type)}' LIMIT 10"
    ).collect()
    if not rows:
        return {"decision": DENIED, "reason": "no permission record (missing = denied)",
                "permission_status": None, "permission_id": None}

    def active(r):
        if r["effective_to"] is not None:
            return r["effective_from"] <= at_naive < r["effective_to"]
        return r["effective_from"] <= at_naive

    active_rows = [r for r in rows if active(r)]

    # 1. An active REVOKED record dominates everything in its window.
    if any(r["permission_status"] == "REVOKED" for r in active_rows):
        return {"decision": DENIED, "reason": "active REVOKED record",
                "permission_status": "REVOKED", "permission_id": None}

    # 2. Multiple overlapping APPROVED intervals = conflict = denied.
    approved = [r for r in active_rows if r["permission_status"] == "APPROVED"]
    if len(approved) > 1:
        return {"decision": DENIED, "reason": "conflicting overlapping APPROVED records",
                "permission_status": "APPROVED", "permission_id": None}

    if len(approved) == 1:
        rec = approved[0]
        # 3. Approved but expired at evaluation time cannot happen (active filter), yet
        # keep the expiry check explicit for clarity and future direct calls.
        if rec["effective_to"] is not None and rec["effective_to"] <= at_naive:
            return {"decision": DENIED, "reason": "permission expired",
                    "permission_status": "APPROVED", "permission_id": rec["permission_id"]}
        # 4. Approval evidence is mandatory - never fabricate it.
        if not rec["evidence_reference"]:
            return {"decision": DENIED, "reason": "APPROVED without evidence_reference",
                    "permission_status": "APPROVED", "permission_id": rec["permission_id"]}
        return {"decision": GRANTED, "reason": "active APPROVED with evidence",
                "permission_status": "APPROVED", "permission_id": rec["permission_id"]}

    # 5. No active approved record: classify precisely for observability.
    any_approved_expired = any(
        r["permission_status"] == "APPROVED" and not active(r) for r in rows
    )
    if any_approved_expired:
        reason = "no APPROVED record active at evaluation time (expired or not yet effective)"
    elif any(r["permission_status"] == "DENIED" for r in active_rows):
        reason = "active DENIED record"
    elif any(r["permission_status"] == "PENDING" for r in active_rows):
        reason = "permission still PENDING (not approved)"
    else:
        reason = "no APPROVED record active at evaluation time"
    return {"decision": DENIED, "reason": reason,
            "permission_status": (active_rows or rows)[0]["permission_status"],
            "permission_id": None}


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
