"""JobLens logical run management (Phase 4).

One logical pipeline run = one row in metadata.pipeline_runs (Phase 3 table, reused).
Distinctions enforced here:
  - LOGICAL RUN (pipeline_runs row): the business unit of work, identified by run_id.
  - EXECUTION ATTEMPT (notebook/task execution): may crash; replayed executions REUSE
    the same logical run identity. A completed run never generates new data or
    duplicate budget charges on re-execution (BR-02/BR-18).
  - API REQUEST ATTEMPT (query_manifests row): per-attempt physical audit;
    replay of a COMPLETED attempt must not double-charge (guard in request_budget.py).
  - POSTING OBSERVATION (posting_observations row): per posting per run.

State machine - valid transitions (enforced by update_run_status):
  CREATED -> RUNNING, BLOCKED, CANCELLED
  RUNNING -> SUCCESS, PARTIAL, FAILED, CANCELLED
  terminal states (SUCCESS/PARTIAL/FAILED/BLOCKED/CANCELLED) are IMMUTABLE; a
  terminal run cannot transition to anything (incompatible reuse rejected).

Run ID reuse policy: initialize_run(run_id=...) accepts a known run_id ONLY when the
existing row has identical scope (pipeline_name, run_mode, source_id, country_code,
  role_id) - a replay of the same logical run. Any conflicting scope on the same
  run_id raises RunConflictError. New runs default to a fresh uuid4.

Metrics: request-level counters (requests_attempted) are kept separate from
  posting-level counters; both are set at finalize time from measured facts, never
  incremented optimistically (final numbers always reconcile with query_manifests,
  verified by BR-DQ-07).

Delivery guarantees (honest statement): this framework provides IDEMPOTENT
  persistence and effective-once Bronze writes via keyed insert-only MERGE +
  deterministic hashing + recovery reconciliation - NOT exactly-once. Under failure
  injection F01-F08, every boundary leaves a recoverable last durable state; cases
  that cannot be fully resolved without the response data are documented in
  docs/ingestion_recovery.md and would require a durable response staging area in
  the live implementation (deferred with rationale).
"""

import uuid
from datetime import datetime, timedelta, timezone

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from data_platform.shared import metadata_reader as md


VALID_RUN_STATUSES = ("CREATED", "RUNNING", "SUCCESS", "PARTIAL", "FAILED", "BLOCKED", "CANCELLED")
VALID_RUN_MODES = ("SCHEDULED", "MANUAL", "BACKFILL", "RECOVERY")

_TRANSITIONS = {
    "CREATED": {"RUNNING", "BLOCKED", "CANCELLED"},
    "RUNNING": {"RUNNING", "SUCCESS", "PARTIAL", "FAILED", "CANCELLED"},
    "SUCCESS": set(), "PARTIAL": set(), "FAILED": set(),
    "BLOCKED": set(), "CANCELLED": set(),
}


_RUN_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("pipeline_name", StringType()),
    StructField("environment", StringType()),
    StructField("run_mode", StringType()),
    StructField("source_id", StringType()),
    StructField("country_code", StringType()),
    StructField("role_id", StringType()),
    StructField("scope_id", StringType()),
    StructField("status", StringType()),
    StructField("started_at", TimestampType()),
    StructField("completed_at", TimestampType()),
    StructField("duration_ms", LongType()),
    StructField("requests_attempted", IntegerType()),
    StructField("records_received", IntegerType()),
    StructField("records_inserted", IntegerType()),
    StructField("records_updated", IntegerType()),
    StructField("records_unchanged", IntegerType()),
    StructField("records_quarantined", IntegerType()),
    StructField("snapshot_id", StringType()),
    StructField("transformation_version", IntegerType()),
    StructField("dictionary_version", IntegerType()),
    StructField("error_code", StringType()),
    StructField("created_at", TimestampType()),
    StructField("updated_at", TimestampType()),
])


class RunConflictError(RuntimeError):
    """A run_id was reused with a conflicting scope, or a terminal run was mutated."""


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v: str) -> str:
    return str(v).replace("'", "''")


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _ts(dt) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


def _sql_str(v) -> str:
    return "NULL" if v is None else chr(39) + _esc(v) + chr(39)


def _run_dict(run) -> dict:
    """metadata_reader returns immutable Spark Rows; managers mutate run state."""
    return run.asDict() if hasattr(run, "asDict") else dict(run)


def initialize_run(pipeline_name: str, run_mode: str, source_id: str, country_code: str,
                    role_id: str, run_id: str = None) -> dict:
    """Create a logical run, or verify+reuse identity on replay.

    Raises RunConflictError when run_id exists with a different scope. A terminal
    existing row is returned as-is: the caller's replay path then relies on
    idempotent writers, producing no new rows or charges (Scenario B).
    """
    if run_mode not in VALID_RUN_MODES:
        raise ValueError(f"invalid run_mode {run_mode!r}; expected one of {VALID_RUN_MODES}")
    run_id = run_id or str(uuid.uuid4())

    existing = None
    try:
        existing = md.get_pipeline_run(run_id)
    except Exception:
        existing = None

    if existing is not None:
        # run_mode is deliberately NOT part of the conflict scope: a RECOVERY
        # replay of a MANUAL/SCHEDULED run is the designed recovery path.
        expected = (pipeline_name, source_id, country_code, role_id)
        actual = (existing["pipeline_name"], existing["source_id"],
                  existing["country_code"], existing["role_id"])
        if actual != expected:
            raise RunConflictError(
                f"run_id {run_id!r} already exists with conflicting scope: "
                f"stored={actual}, requested={expected}")
        return existing

    started = _now()
    row = {
        "run_id": run_id, "pipeline_name": pipeline_name,
        "environment": md._settings.ENVIRONMENT,
        "run_mode": run_mode, "source_id": source_id, "country_code": country_code,
        "role_id": role_id, "scope_id": f"{source_id}:{country_code}:{role_id}",
        "status": "CREATED", "started_at": started, "completed_at": None,
        "duration_ms": None, "requests_attempted": 0, "records_received": 0,
        "records_inserted": 0, "records_updated": 0, "records_unchanged": 0,
        "records_quarantined": 0, "snapshot_id": None, "transformation_version": None,
        "dictionary_version": None, "error_code": None,
        "created_at": started, "updated_at": started,
    }
    t = md.table("metadata", "pipeline_runs")
    spark = _spark()
    # Explicit schema: the row carries NULLs (completed_at, metrics), which make
    # createDataFrame type inference fail (CANNOT_DETERMINE_TYPE) on Spark Connect.
    spark.createDataFrame([Row(**row)], _RUN_SCHEMA).createOrReplaceTempView("jl_run_src")
    columns = _RUN_SCHEMA.fieldNames()
    values = ", ".join(f"src.{name}" for name in columns)
    spark.sql(
        f"MERGE INTO {t} AS tgt USING jl_run_src AS src "
        f"ON tgt.run_id = src.run_id "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) VALUES ({values})"
    )
    return row


def update_run_status(run_id: str, new_status: str, error_code: str = None) -> dict:
    """Transition a run's status; enforces the valid-transition matrix."""
    if new_status not in VALID_RUN_STATUSES:
        raise ValueError(f"invalid status {new_status!r}")
    run = _run_dict(md.get_pipeline_run(run_id))
    current = run["status"]
    if current not in _TRANSITIONS:
        raise RunConflictError(f"run {run_id!r} has unknown status {current!r}")
    if current == new_status:
        run["error_code"] = error_code if error_code else run.get("error_code")
        return run
    if new_status not in _TRANSITIONS[current]:
        raise RunConflictError(
            f"invalid transition {current!r} -> {new_status!r} for run {run_id!r}")

    terminal = new_status in ("SUCCESS", "PARTIAL", "FAILED", "CANCELLED")
    completed = _now() if terminal else None
    duration_ms = int((completed - run["started_at"]).total_seconds() * 1000) if terminal else None
    t = md.table("metadata", "pipeline_runs")
    _spark().sql(
        f"UPDATE {t} SET status = '{_esc(new_status)}', "
        f"  completed_at = {_sql_str(_ts(completed)) if completed else 'NULL'}, "
        f"  duration_ms = {duration_ms if duration_ms is not None else 'NULL'}, "
        f"  error_code = {_sql_str(error_code)}, "
        f"  updated_at = timestamp('{_ts(_now())}') WHERE run_id = '{_esc(run_id)}'"
    )
    run["status"] = new_status
    run["error_code"] = error_code
    return run


def finalize_run(run_id: str, outcome: str, metrics: dict, error_code: str = None) -> dict:
    """Set final measured metrics and transition RUNNING -> terminal.

    metrics keys (all optional, defaulting to 0): records_received,
    records_inserted, records_updated, records_unchanged, records_quarantined,
    requests_attempted. Idempotent: finalizing an already-terminal run with the SAME
    outcome returns unchanged state; a DIFFERENT outcome raises RunConflictError
    (a completed run is never silently re-finalized).
    """
    if outcome not in ("SUCCESS", "PARTIAL", "FAILED", "CANCELLED"):
        raise ValueError(f"invalid finalize outcome {outcome!r}")
    run = _run_dict(md.get_pipeline_run(run_id))
    if run["status"] in ("SUCCESS", "PARTIAL", "FAILED", "CANCELLED", "BLOCKED"):
        if run["status"] == outcome:
            return run
        raise RunConflictError(
            f"run {run_id!r} is already terminal ({run['status']}); refusing re-finalization to {outcome}")
    t = md.table("metadata", "pipeline_runs")
    sets = [f"records_received = {int(metrics.get('records_received', 0))}",
            f"records_inserted = {int(metrics.get('records_inserted', 0))}",
            f"records_updated = {int(metrics.get('records_updated', 0))}",
            f"records_unchanged = {int(metrics.get('records_unchanged', 0))}",
            f"records_quarantined = {int(metrics.get('records_quarantined', 0))}",
            f"requests_attempted = {int(metrics.get('requests_attempted', 0))}",
            f"error_code = {_sql_str(error_code)}"]
    _spark().sql(
        f"UPDATE {t} SET {', '.join(sets)}, "
        f"  updated_at = timestamp('{_ts(_now())}') WHERE run_id = '{_esc(run_id)}'"
    )
    return update_run_status(run_id, outcome, error_code)


def block_run(run_id: str, reason: str) -> dict:
    """CREATED/RUNNING -> BLOCKED with a safe classification code."""
    return update_run_status(run_id, "BLOCKED", error_code=reason)
