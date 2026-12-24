"""JobLens checkpoint management (Phase 4).

Checkpoints are the INGESTION watermark per scope (source:country:role): the end of
the last COMPLETE, fully-verified search window. They are deliberately distinct from
future Silver/publication checkpoints (Phase 5+) and from per-request audit state
(query_manifests) - a checkpoint says 'this window is fully covered', a manifest row
says 'this request happened and what it returned'.

ADVANCEMENT RULES (all must hold - evaluate via can_advance_checkpoint):
  1. All planned required pages of the window completed successfully.
  2. Source-reported total reconciles with retrieved records (coverage evaluation).
  3. Eligible records durably persisted (Bronze MERGE succeeded).
  4. Required observations recorded.
  5. No CRITICAL DQ failure for the run.
  6. Audit trail available (request manifest rows exist for the window).
  7. No unresolved conflicts.

EXPLICIT NON-ADVANCEMENT: request failed; only first page fetched with more
available (Scenario G); source totals changed unresolved; critical validation
failed; unresolved duplicate conflict; source-reported total > retrieved (PARTIAL
coverage). A missing job in one search response is NEVER treated as deletion
evidence - checkpoints are window-completion marks, not completeness-of-listing
claims (listings close; absence is ambiguous).

MONOTONICITY: advance_checkpoint rejects an older window_end than the stored one
(older runs never rewind newer checkpoints), and replaying the same successful
window is a no-op. Watermark = window_end (enforced by the valid_checkpoint
constraint); overlap_seconds adds deliberate replay overlap for late-arriving data;
checkpoint_version increments on every advance.
"""

from datetime import datetime, timedelta, timezone

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (IntegerType, StringType, StructField, StructType,
                               TimestampType)

from data_platform.shared import metadata_reader as md


class CheckpointAdvanceError(RuntimeError):
    """Checkpoint advancement preconditions failed."""


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v: str) -> str:
    return str(v).replace("'", "''")


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _existing(scope_id: str):
    """Read the scope's checkpoint via the Phase 3 reader (3-arg signature)."""
    source_id, country_code, role_id = scope_id.split(":")
    return md.get_checkpoint(source_id, country_code, role_id)


def _ts(dt) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


def _as_ts(v):
    """Coerce a datetime-or-string window bound to a naive datetime (UTC)."""
    if isinstance(v, datetime):
        return v.replace(tzinfo=None) if v.tzinfo else v
    if isinstance(v, str):
        s = v.replace("T", " ").replace("Z", "")
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.strptime(s, fmt)
            except ValueError:
                continue
    raise ValueError(f"cannot coerce {v!r} to a timestamp")


_CKPT_SCHEMA = StructType([
    StructField("checkpoint_id", StringType()),
    StructField("source_id", StringType()),
    StructField("country_code", StringType()),
    StructField("role_id", StringType()),
    StructField("scope_id", StringType()),
    StructField("last_successful_run_id", StringType()),
    StructField("last_successful_watermark", TimestampType()),
    StructField("last_complete_window_start", TimestampType()),
    StructField("last_complete_window_end", TimestampType()),
    StructField("overlap_seconds", IntegerType()),
    StructField("checkpoint_version", IntegerType()),
    StructField("created_at", TimestampType()),
    StructField("updated_at", TimestampType()),
])


def evaluate_coverage(planned_pages: int, completed_pages: int, source_reported_total: int,
                      records_retrieved: int, all_requests_succeeded: bool,
                      unresolved_total_change: bool = False) -> dict:
    """Coverage evaluation for one run's search window.

    Returns {coverage, reason, can_advance}: coverage COMPLETE/PARTIAL/EMPTY.
    """
    if not all_requests_succeeded:
        return {"coverage": "PARTIAL", "reason": "request_failure", "can_advance": False}
    if planned_pages <= 0:
        return {"coverage": "EMPTY", "reason": "no_pages_planned", "can_advance": False}
    if completed_pages < planned_pages:
        return {"coverage": "PARTIAL", "reason": "pages_missing", "can_advance": False}
    if unresolved_total_change:
        return {"coverage": "PARTIAL", "reason": "source_total_changed", "can_advance": False}
    if records_retrieved < source_reported_total:
        return {"coverage": "PARTIAL", "reason": "retrieved_below_total", "can_advance": False}
    return {"coverage": "COMPLETE", "reason": "all_pages_full", "can_advance": True}


def can_advance_checkpoint(coverage: dict, bronze_persisted: bool,
                           observations_recorded: bool, no_critical_dq_failure: bool,
                           audit_available: bool, no_unresolved_conflicts: bool) -> dict:
    """Evaluate ALL advancement preconditions; returns {can_advance, blocking_reasons}."""
    reasons = []
    if coverage.get("coverage") != "COMPLETE":
        reasons.append(f"coverage_not_complete:{coverage.get('reason', 'unknown')}")
    if not bronze_persisted:
        reasons.append("bronze_not_persisted")
    if not observations_recorded:
        reasons.append("observations_missing")
    if not no_critical_dq_failure:
        reasons.append("critical_dq_failure")
    if not audit_available:
        reasons.append("audit_trail_missing")
    if not no_unresolved_conflicts:
        reasons.append("unresolved_conflicts")
    return {"can_advance": not reasons, "blocking_reasons": reasons}


def advance_checkpoint(scope_id: str, run_id: str, window_start, window_end,
                        overlap_seconds: int = 0, preconditions: dict = None) -> dict:
    """Advance the ingestion checkpoint for a scope - all preconditions permitting.

    Monotonic: a window_end older than the stored one raises CheckpointAdvanceError
    (older runs never rewind newer checkpoints); an identical window_end from the
    same run is an idempotent no-op. Same-run, same-window replays therefore have no
    additional effect (BR-02).
    """
    window_start = _as_ts(window_start)
    window_end = _as_ts(window_end)
    pre = preconditions or {"can_advance": False,
                            "blocking_reasons": ["preconditions_not_supplied"]}
    if not pre.get("can_advance"):
        raise CheckpointAdvanceError(
            f"checkpoint advancement blocked: {pre.get('blocking_reasons')}")
    existing = _existing(scope_id)
    if existing is not None:
        if existing["last_complete_window_end"] is not None:
            if window_end == existing["last_complete_window_end"] \
                    and existing["last_successful_run_id"] == run_id:
                return {"advanced": False, "reason": "already_at_window (replay no-op)",
                        "state": existing}
            if window_end <= existing["last_complete_window_end"]:
                raise CheckpointAdvanceError(
                    f"non-monotonic advance: window_end {window_end} <= stored "
                    f"{existing['last_complete_window_end']}")
        new_version = (existing["checkpoint_version"] or 0) + 1
    else:
        new_version = 1

    row = {
        "checkpoint_id": scope_id, "source_id": scope_id.split(":")[0],
        "country_code": scope_id.split(":")[1], "role_id": scope_id.split(":")[2],
        "scope_id": scope_id, "last_successful_run_id": run_id,
        "last_successful_watermark": window_end, "last_complete_window_start": window_start,
        "last_complete_window_end": window_end, "overlap_seconds": int(overlap_seconds),
        "checkpoint_version": new_version, "created_at": _now(), "updated_at": _now(),
    }
    t = md.table("metadata", "checkpoints")
    _spark().createDataFrame([Row(**row)], _CKPT_SCHEMA).createOrReplaceTempView("jl_ckpt_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_ckpt_src AS src ON tgt.scope_id = src.scope_id "
        f"WHEN MATCHED THEN UPDATE SET "
        f"  last_successful_run_id = src.last_successful_run_id, "
        f"  last_successful_watermark = src.last_successful_watermark, "
        f"  last_complete_window_start = src.last_complete_window_start, "
        f"  last_complete_window_end = src.last_complete_window_end, "
        f"  overlap_seconds = src.overlap_seconds, "
        f"  checkpoint_version = src.checkpoint_version, "
        f"  updated_at = src.updated_at "
        f"WHEN NOT MATCHED THEN INSERT *"
    )
    return {"advanced": True, "reason": "advanced", "state": row}
