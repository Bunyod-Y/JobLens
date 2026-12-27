"""JobLens Silver transformation orchestration (Phase 5).

Transforms raw Bronze payloads into typed, standardized, historically
traceable business entities. One call = one logical Silver run:

  eligibility -> run lifecycle -> Bronze-watermark incremental selection ->
  per-key authoritative rebuild (ALL events of each affected posting_key) ->
  parse -> standardize -> role classify (metadata) -> salary validate ->
  quarantine rejections -> SCD2 versions -> history/current/skills MERGEs ->
  quarantine resolution for corrected postings -> DQ (SL-DQ-01..14) ->
  checkpoint advance -> finalize.

INCREMENTAL, NEVER FULL REBUILD: the Silver checkpoint (scope
  source:country:silver, its own row - Bronze checkpoints are NEVER touched
  from Silver code) stores the processed Bronze watermark. A run selects only
  posting_keys observed in newer Bronze events (plus an overlap window for
  late-arriving data), then rebuilds each affected key AUTHORITATIVELY from all
  of its Bronze history - so late-arriving older events renumber versions
  correctly once a key is affected.

ELIGIBILITY (fail closed): source configured AND enabled, INTERNAL_TRANSFORMATION
permission GRANTED (Phase 3 evaluator), role/skill dictionaries resolvable and
version-aligned. Blocked otherwise - never a partial write.

FAILURE INJECTION S-F01..S-F08 (test-only): each point raises SilverInterrupt
AFTER its boundary's durable write, simulating a hard crash (the run row stays
RUNNING). Recovery = re-run with the SAME run_id in RECOVERY mode: every writer
is a keyed MERGE, DQ evidence is MERGE-idempotent, and the checkpoint rejects
non-monotonic windows - so the recovery converges without duplication.

Outcome precedence: critical DQ failure -> FAILED; eligibility block -> BLOCKED;
new Bronze events but nothing durable (defensive) -> PARTIAL; else SUCCESS
(quarantined records are DESIGNED handling, reported via records_quarantined,
not a failure).
"""

from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from data_platform.quarantine import rejection_handler
from data_platform.quality import silver_checks
from data_platform.shared import checkpoint_manager as cm
from data_platform.shared import metadata_reader as md
from data_platform.shared import run_manager as rm
from data_platform.shared.permissions import evaluate_source_permission
from data_platform.silver import parser, role_classifier, salary_parser, \
    scd_type2, silver_writer, skill_extractor, standardization


FAIL_POINTS = ("S-F01", "S-F02", "S-F03", "S-F04", "S-F05", "S-F06",
               "S-F07", "S-F08")

TRANSFORMATION_SPEC_VERSION = 1  # SL-T-SPEC; bump => full per-key rebuild

SILVER_ROLE_ID = "silver"  # run/checkpoint scope discriminator for Silver


class SilverInterrupt(RuntimeError):
    """Injected hard crash at a boundary; carries the last durable state."""

    def __init__(self, point: str, state: dict):
        super().__init__(f"injected failure at {point}")
        self.point = point
        self.state = state


def _utc_ts(value) -> str:
    """UTC-exact SQL literal independent of Spark session timezone."""
    return f"timestamp_micros({md._epoch_micros(md._normalize_reference_time(value))})"


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _inject(point: str, injection: dict, state: dict):
    if injection and injection.get("point") == point:
        raise SilverInterrupt(point, state)


def resolve_dictionary_version(reference_time=None, dictionary_version=None) -> int:
    """Latest COMMON role/skill dictionary version eligible at reference_time.

    The two dictionaries are used as an aligned pair. Without a pin, the
    highest version having enabled aliases effective at reference_time in BOTH
    is selected (a version in only one dictionary is never a transformation
    input). A pin validates that exact version in both at the same reference
    time. Nothing eligible is a MetadataConfigurationError, never a silent
    fallback to an unrelated version.
    """
    return md.resolve_common_dictionary_version(
        reference_time=reference_time, dictionary_version=dictionary_version)


def _read_silver_run(run_id: str) -> dict:
    """Read absolute instants without a Spark client local-time conversion."""
    rows = _spark().sql(
        f"SELECT run_id, status, transformation_version, dictionary_version, "
        f"unix_micros(dictionary_reference_time) AS reference_us, "
        f"unix_micros(started_at) AS started_us "
        f"FROM {md.table('metadata', 'pipeline_runs')} "
        f"WHERE run_id = '{_esc(run_id)}' LIMIT 2").collect()
    if len(rows) != 1:
        raise rm.RunConflictError(f"expected one Silver run row for {run_id!r}")
    run = rows[0].asDict()
    epoch = datetime(1970, 1, 1)
    for key, micros in (("started_at", "started_us"), ("dictionary_reference_time", "reference_us")):
        value = run.pop(micros)
        run[key] = None if value is None else epoch + timedelta(microseconds=value)
    return run


def _resolve_dictionary_context(run: dict, config: dict):
    """Resolve overrides for a new run or validate them against the stored pair."""
    run_id = run["run_id"]
    stored_ref = run.get("dictionary_reference_time")
    stored_version = run.get("dictionary_version")
    requested_ref = config.get("reference_time")
    requested_version = config.get("dictionary_version")
    if requested_ref in (None, ""):
        requested_ref = None
    else:
        requested_ref = md._normalize_reference_time(requested_ref)
    if requested_version in (None, ""):
        requested_version = None
    else:
        requested_version = md._dictionary_version_arg(requested_version)

    if stored_ref is not None and stored_version is not None:
        stored_ref = md._normalize_reference_time(stored_ref)
        if requested_ref is not None and requested_ref != stored_ref:
            raise rm.RunConflictError(f"run {run_id!r} has a conflicting dictionary reference_time")
        if requested_version is not None and requested_version != stored_version:
            raise rm.RunConflictError(f"run {run_id!r} has a conflicting dictionary_version")
        return stored_ref, stored_version

    if (run["status"] != "CREATED" or stored_ref is not None or stored_version is not None
            or run.get("transformation_version") is not None):
        raise rm.RunConflictError(f"run {run_id!r} lacks a complete durable dictionary context")
    reference_time = requested_ref if requested_ref is not None else run.get("started_at")
    if reference_time is None:
        raise rm.RunConflictError(f"run {run_id!r} lacks a dictionary reference time and started_at")
    return md._normalize_reference_time(reference_time), requested_version


def _transformation_version(run: dict, config: dict) -> int:
    requested = config.get("transformation_version")
    stored = run.get("transformation_version")
    if stored is None:
        if run["status"] == "RUNNING":
            raise rm.RunConflictError(f"run {run['run_id']!r} lacks a durable transformation_version")
        return TRANSFORMATION_SPEC_VERSION if requested is None else int(requested)
    if requested is not None and int(requested) != stored:
        raise rm.RunConflictError(f"run {run['run_id']!r} has a conflicting transformation_version")
    return stored


def _start_silver_run(run_id: str, reference_time: datetime, version: int, transformation_version: int):
    """Pin the entire context atomically with the CREATED -> RUNNING transition."""
    reference_us = md._epoch_micros(reference_time)
    _spark().sql(
        f"UPDATE {md.table('metadata', 'pipeline_runs')} SET "
        f"status = 'RUNNING', transformation_version = {transformation_version}, "
        f"dictionary_version = {version}, "
        f"dictionary_reference_time = timestamp_micros({reference_us}), "
        f"updated_at = current_timestamp() "
        f"WHERE run_id = '{_esc(run_id)}' AND status = 'CREATED' "
        f"AND dictionary_version IS NULL AND dictionary_reference_time IS NULL "
        f"AND transformation_version IS NULL")
    stored = _read_silver_run(run_id)
    if (stored["status"] != "RUNNING" or stored["dictionary_reference_time"] != reference_time
            or stored["dictionary_version"] != version
            or stored["transformation_version"] != transformation_version):
        raise rm.RunConflictError(f"run {run_id!r} did not persist the selected Silver context")


def check_silver_eligibility(source_id: str, reference_time=None,
                             dictionary_version=None) -> dict:
    """Fail-closed gate for Silver processing (no network, no publication).

    Mirrors permissions.is_ingestion_allowed's source_config pattern (exactly
    one enabled row) instead of a metadata_reader call that does not exist.
    """
    reasons = []
    cfg_rows = _spark().sql(
        f"SELECT is_enabled FROM {md.table('metadata', 'source_config')} "
        f"WHERE source_id = '{_esc(source_id)}' LIMIT 2").collect()
    if not cfg_rows:
        reasons.append("source not configured")
    elif len(cfg_rows) > 1:
        reasons.append("duplicate source_config rows - refusing to guess")
    elif not cfg_rows[0]["is_enabled"]:
        reasons.append("source disabled")

    decision = evaluate_source_permission(source_id, "INTERNAL_TRANSFORMATION")
    if decision["decision"] != "GRANTED":
        reasons.append(
            f"INTERNAL_TRANSFORMATION denied: {decision['reason']}")

    version = None
    try:
        version = resolve_dictionary_version(
            reference_time=reference_time, dictionary_version=dictionary_version)
        # R08: a resolved version is only usable when BOTH required dictionaries
        # actually have enabled, effective aliases at the same reference time.
        # Otherwise every posting would silently classify as OUT_OF_SCOPE.
        role_rows = md.get_active_role_aliases(
            version, reference_time=reference_time)
        skill_rows = md.get_active_skill_dictionary(
            version, reference_time=reference_time)
        if not role_rows or not skill_rows:
            raise md.MetadataConfigurationError(
                f"dictionary version {version} has no enabled, effective rows "
                f"in role_aliases and skill_dictionary")
    except Exception as exc:
        reasons.append(
            f"dictionaries unusable: {str(exc).splitlines()[0][:80]}")

    return {"allowed": not reasons, "reasons": reasons,
            "dictionary_version": version if not reasons else None}


def _counts() -> dict:
    """Durable Silver row counts, including only Bronze-linked quarantine."""
    return {
        "job_postings": _spark().sql(
            f"SELECT COUNT(*) AS n FROM {silver_writer.current_table()}").first()["n"],
        "job_postings_history": _spark().sql(
            f"SELECT COUNT(*) AS n FROM {silver_writer.history_table()}").first()["n"],
        "job_skills": _spark().sql(
            f"SELECT COUNT(*) AS n FROM {silver_writer.skills_table()}").first()["n"],
        "rejected_postings": rejection_handler.bronze_linked_rejections().count(),
    }


def _quality_flags(salary_df: DataFrame) -> DataFrame:
    """Attach the per-version quality_flags array (INVALID_SALARY when fired)."""
    salary_df.createOrReplaceTempView("jl_flags_in")
    return _spark().sql("""
        SELECT * EXCEPT (has_salary_evidence, salary_rules_hold, has_invalid_salary),
               CASE WHEN has_invalid_salary
                    THEN array('INVALID_SALARY')
                    ELSE cast(array() AS array<string>) END AS quality_flags
        FROM jl_flags_in
    """)


def _current_evidence(versions_df: DataFrame, events_df: DataFrame) -> DataFrame:
    """(posting_key, normalized_title, description) of each open version's
    effective event - the text skills are extracted from (current state only)."""
    return versions_df.where("is_current").select(
        "posting_key", F.col("effective_source_run_id").alias("run_id"),
        F.col("effective_payload_hash").alias("payload_hash"), "is_current") \
        .join(events_df.select("posting_key", "run_id", "payload_hash",
                               "normalized_title", "description"),
              ["posting_key", "run_id", "payload_hash"], "inner") \
        .select("posting_key", "normalized_title", "description")


def _bronze_window_predicate(watermark_micros: int | None, overlap_seconds: int) -> str:
    if watermark_micros is None:
        return "true"
    return f"ingested_at >= timestamp_micros({watermark_micros}) - INTERVAL {overlap_seconds} SECONDS"


def run_silver_processing(config: dict, run_id: str = None,
                          failure_injection: dict = None,
                          run_mode: str = "MANUAL") -> dict:
    """Execute one complete Silver transformation run (or recover/replay).

    config keys: source_id, country_code, pipeline_name (default
    'silver_transform'), transformation_version (default SL-T-SPEC),
    dictionary_version (default: latest common eligible at reference_time),
    reference_time (default: logical run started_at, explicit UTC/ISO allowed),
    overlap_seconds (default 0).
    """
    injection = failure_injection or {}
    source_id = config["source_id"]
    country = config["country_code"]
    scope_id = f"{source_id}:{country}:{SILVER_ROLE_ID}"
    pipeline_name = config.get("pipeline_name", "silver_transform")
    overlap = int(config.get("overlap_seconds", 0))

    # ---- 1. Logical run identity (replay of a terminal run is a no-op) ----
    registered = rm.initialize_run(pipeline_name, run_mode, source_id, country,
                                   SILVER_ROLE_ID, run_id=run_id)
    run_id = registered["run_id"]
    run = _read_silver_run(run_id)
    if run["status"] in ("SUCCESS", "PARTIAL", "FAILED", "BLOCKED", "CANCELLED"):
        if run["dictionary_reference_time"] is not None:
            _resolve_dictionary_context(run, config)
            _transformation_version(run, config)
        return {"run_id": run_id, "status": run["status"], "replay": True,
                "message": "completed Silver run replayed - no new rows",
                "counts": _counts()}
    recovery = run["status"] == "RUNNING"  # crashed execution being recovered

    # Dictionary context is fixed by the logical run: one explicit UTC
    # reference time, and a pinned version when recovering an older run.
    reference_time, pinned_version = _resolve_dictionary_context(run, config)
    tv = _transformation_version(run, config)

    # ---- 2. Eligibility (fail closed -> BLOCKED, no writes) ----
    eligibility = check_silver_eligibility(
        source_id, reference_time=reference_time,
        dictionary_version=pinned_version)
    if not eligibility["allowed"]:
        reason = "+".join(eligibility["reasons"])[:120]
        if run["status"] == "CREATED":
            rm.block_run(run_id, f"silver_blocked:{reason}")
        return {"run_id": run_id, "status": "BLOCKED", "replay": False,
                "eligibility": eligibility}
    dv = eligibility["dictionary_version"]
    if run["status"] == "CREATED":
        _start_silver_run(run_id, reference_time, dv, tv)
    now = _now()

    # ---- 3. Incremental selection from the Silver checkpoint ----
    existing = md.get_checkpoint(source_id, country, SILVER_ROLE_ID,
                                 include_watermark_micros=True)
    watermark = existing["last_successful_watermark"] if existing else None
    watermark_micros = existing["watermark_micros"] if existing else None

    # Include the boundary so late events tied with the watermark are rebuilt.
    # Null watermark selects the full source history.
    cond = _bronze_window_predicate(watermark_micros, overlap)
    # Scope = the INGESTION scope (source, country): rows fetched under this
    # scope are this run's responsibility even when their payload country
    # evidence is invalid - the scope that ingested a version quarantines it.
    new_events = _spark().sql(
        f"SELECT * FROM {md.table('bronze', 'adzuna_jobs')} "
        f"WHERE source = '{_esc(source_id)}' "
        f"AND upper(variant_get(request_context, '$.country_code', 'string')) "
        f"    = '{_esc(country.upper())}' AND {cond}")
    new_events.createOrReplaceTempView("jl_silver_new_events")
    if new_events.isEmpty():
        metrics = {"records_received": 0, "records_inserted": 0,
                   "records_updated": 0, "records_unchanged": 0,
                   "records_quarantined": 0, "requests_attempted": 0}
        rm.finalize_run(run_id, "SUCCESS", metrics)
        return {"run_id": run_id, "status": "SUCCESS", "replay": recovery,
                "no_new_events": True, "watermark": str(watermark),
                "metrics": metrics, "counts": _counts()}

    # Affected keys = posting_keys derivable from the NEW rows (null-derived
    # orphans have no per-key identity and are handled as quarantine-only).
    affected_keys = _spark().sql(
        "SELECT DISTINCT posting_key FROM ("
        "  SELECT concat(source, ':', coalesce(upper(variant_get("
        "    request_context, '$.country_code', 'string')), upper(variant_get("
        "    payload, '$.location.country', 'string'))), ':', "
        "    variant_get(payload, '$.id', 'string')) AS posting_key "
        "  FROM jl_silver_new_events) WHERE posting_key IS NOT NULL")
    affected_keys.createOrReplaceTempView("jl_silver_affected_keys")

    _inject("S-F01", injection, {"run_id": run_id,
                                 "last_durable": "affected_keys_selected"})

    # ---- 4. Rebuild input: ALL history of the affected keys + new orphans ----
    # Orphan rows (no derivable posting_key: invalid country or identity in
    # the payload) cannot be per-key rebuilt, but they are this scope's
    # quarantine duty: they ride along so rejection derivation sees every NEW
    # version. is_new (added after validation) separates new from history.
    keyed_events = parser.bronze_events(source_id, country,
                                       posting_keys_df=affected_keys)
    orphans = parser.bronze_events(source_id, country).where(
        f"posting_key IS NULL AND {cond}")
    all_events = keyed_events.unionByName(orphans)
    parsed = parser.parse_events(all_events)
    _inject("S-F02", injection, {"run_id": run_id,
                                 "last_durable": "parsed (nothing persisted yet)"})

    # ---- 5. Standardize -> classify role -> validate salary -> flags ----
    std = standardization.apply_standardization(parsed)
    with_role = role_classifier.classify_roles(
        std, dictionary_version=dv, reference_time=reference_time)
    with_salary = salary_parser.apply_salary_validation(with_role)
    validated = _quality_flags(with_salary).withColumn("is_new", F.expr(cond))

    # ---- 6. Quarantine rejections (Bronze-persisted versions only) ----
    # Derived from NEW versions only (old rejected versions are already
    # durable; re-derivation is a no-op). SCD input excludes BOTH the newly
    # rejected pairs AND every durably quarantined (run_id, hash) pair - so a
    # posting's older bad versions never become business versions.
    rejections = rejection_handler.derive_rejections(
        validated.where("is_new"), tv, now)
    rejected_pairs = rejections.select(
        "run_id", F.col("bronze_payload_hash").alias("payload_hash"))
    durable_rejected = rejection_handler.bronze_linked_rejections().select(
        "run_id", F.col("bronze_payload_hash").alias("payload_hash"))
    valid = validated \
        .join(rejected_pairs, ["run_id", "payload_hash"], "left_anti") \
        .join(durable_rejected, ["run_id", "payload_hash"], "left_anti") \
        .drop("is_new")

    # ---- 7. SCD2: business hash -> versions -> history + current ----
    hashed = scd_type2.with_business_hash(valid)
    versions = scd_type2.build_versions(hashed, tv, dv, now)
    pre_current = {r["posting_key"]: r["business_hash"] for r in _spark().sql(
        f"SELECT c.posting_key, c.business_hash FROM {silver_writer.current_table()} c "
        f"WHERE c.posting_key IN (SELECT posting_key "
        f"FROM jl_silver_affected_keys)").collect()}
    pre_hist_counts = {r["posting_key"]: r["c"] for r in _spark().sql(
        f"SELECT h.posting_key, COUNT(*) AS c FROM {silver_writer.history_table()} h "
        f"WHERE h.posting_key IN (SELECT posting_key "
        f"FROM jl_silver_affected_keys) GROUP BY h.posting_key").collect()}
    rejection_ids = rejections.select("rejection_id")
    rejection_count = rejection_ids.count()
    new_rejections = (rejection_ids.join(
        rejection_handler.bronze_linked_rejections(), "rejection_id", "left_anti").count()
        if rejection_count else 0)

    silver_writer.merge_history(versions, affected_keys)
    _inject("S-F03", injection, {"run_id": run_id,
                                 "last_durable": "history_persisted"})

    current = scd_type2.build_current(versions, hashed, tv, dv, now)
    silver_writer.merge_current(current)
    _inject("S-F04", injection, {"run_id": run_id,
                                 "last_durable": "current_persisted"})

    # ---- 8. Resolve corrected postings (later valid version accepted) ----
    current.select("posting_key").distinct().createOrReplaceTempView(
        "jl_silver_accepted_keys")
    _spark().sql(
        f"UPDATE {silver_writer.quarantine_table()} SET "
        f"  resolution_status = 'RESOLVED', resolved_at = {_utc_ts(now)} "
        f"WHERE resolution_status = 'UNRESOLVED' AND bronze_reference IS NOT NULL "
        f"AND posting_key IN "
        f"  (SELECT posting_key FROM jl_silver_accepted_keys)")

    # ---- 9. Skills from the current state (stale rows removed by writer) ----
    evidence = _current_evidence(versions, hashed)
    skills = skill_extractor.extract_skills(
        evidence, dictionary_version=dv, reference_time=reference_time)
    silver_writer.merge_skills(skills, affected_keys, now, now)
    _inject("S-F05", injection, {"run_id": run_id,
                                 "last_durable": "skills_persisted"})

    # ---- 10. Quarantine persist (idempotent; resolution state preserved) ----
    quarantine_result = rejection_handler.record_rejections(rejections)
    _inject("S-F06", injection, {"run_id": run_id,
                                 "last_durable": "quarantine_persisted",
                                 "quarantine": quarantine_result})

    # ---- 11. DQ (durable state only; MERGE-idempotent evidence) ----
    # Convergence pairs: authoritative recompute vs stored - equality proves a
    # replay of the same window would change nothing (idempotent processing).
    versions2 = scd_type2.build_versions(hashed, tv, dv, now)
    current2 = scd_type2.build_current(versions2, hashed, tv, dv, now)
    evidence2 = _current_evidence(versions2, hashed)
    skills2 = skill_extractor.extract_skills(
        evidence2, dictionary_version=dv, reference_time=reference_time)
    convergence = {
        "job_postings_history": {
            "before": versions2.count(),
            "after": _spark().sql(
                f"SELECT COUNT(*) AS n FROM {silver_writer.history_table()} h "
                f"WHERE h.posting_key IN (SELECT posting_key "
                f"FROM jl_silver_affected_keys)").first()["n"]},
        "job_postings": {
            "before": current2.count(),
            "after": _spark().sql(
                f"SELECT COUNT(*) AS n FROM {silver_writer.current_table()} c "
                f"WHERE c.posting_key IN (SELECT posting_key "
                f"FROM jl_silver_affected_keys)").first()["n"]},
        "job_skills": {
            "before": skills2.join(affected_keys, "posting_key").count(),
            "after": _spark().sql(
                f"SELECT COUNT(*) AS n FROM {silver_writer.skills_table()} s "
                f"WHERE s.posting_key IN (SELECT posting_key "
                f"FROM jl_silver_affected_keys)").first()["n"]},
        "rejected_postings": {
            "before": rejection_count,
            "after": rejection_handler.bronze_linked_rejections()
            .join(rejection_ids, "rejection_id", "left_semi").count() if rejection_count else 0},
    }
    dq = silver_checks.run_silver_checks(run_id, affected_keys_df=affected_keys,
                                          before_after=convergence)
    _inject("S-F07", injection, {"run_id": run_id,
                                 "last_durable": "dq_recorded",
                                 "dq": dq})

    # ---- 12. Metrics from durable state ----
    affected_list = [r["posting_key"] for r in affected_keys.collect()]
    post_current = {r["posting_key"]: r["business_hash"] for r in _spark().sql(
        f"SELECT posting_key, business_hash FROM {silver_writer.current_table()} "
        f"WHERE posting_key IN (SELECT posting_key "
        f"FROM jl_silver_affected_keys)").collect()}
    post_hist_counts = {r["posting_key"]: r["c"] for r in _spark().sql(
        f"SELECT h.posting_key, COUNT(*) AS c FROM {silver_writer.history_table()} h "
        f"WHERE h.posting_key IN (SELECT posting_key "
        f"FROM jl_silver_affected_keys) GROUP BY h.posting_key").collect()}
    inserted = len(post_current.keys() - pre_current.keys())
    updated = sum(1 for k in post_current.keys() & pre_current.keys()
                  if post_current[k] != pre_current[k]
                  or post_hist_counts.get(k, 0) != pre_hist_counts.get(k, 0))
    no_current = len({k for k in affected_list} - post_current.keys())
    unchanged = max(0, len(affected_list) - inserted - updated - no_current)
    metrics = {"records_received": new_events.count(),
               "records_inserted": inserted, "records_updated": updated,
               "records_unchanged": unchanged,
               "records_quarantined": new_rejections,
               "requests_attempted": 0}

    # ---- 13. Checkpoint (Silver scope only; monotonic, replay no-op) ----
    # Watermark advances to the newest ingested_at actually processed. If no
    # event beyond the stored watermark exists (pure overlap replay - e.g.
    # late-arriving older rows only), the checkpoint is deliberately left
    # alone: advancing to an older-or-equal window_end is non-monotonic, and
    # the overlap window re-reads those rows on the next run anyway.
    window_end_row = _spark().sql(
        "SELECT MAX(ingested_at) AS m FROM jl_silver_new_events").first()["m"]
    window_end = window_end_row if window_end_row else now
    beyond_watermark = watermark is None or window_end > watermark
    window_start = watermark if watermark is not None \
        else window_end - timedelta(days=1)
    pre = {"can_advance": not dq["critical_failures"] and beyond_watermark,
           "blocking_reasons": [f"critical_dq_failure:{c}"
                                 for c in dq["critical_failures"]] +
                                ([] if beyond_watermark else
                                 ["no_events_beyond_watermark"])}
    checkpoint_result = {"advanced": False, "reason": pre["blocking_reasons"]}
    if pre["can_advance"]:
        checkpoint_result = cm.advance_checkpoint(
            scope_id, run_id, window_start, window_end,
            overlap_seconds=overlap, preconditions=pre)
    _inject("S-F08", injection, {"run_id": run_id,
                                 "last_durable": "checkpoint_advanced",
                                 "checkpoint": checkpoint_result})

    # ---- 14. Finalize ----
    if dq["critical_failures"]:
        outcome, error_code = "FAILED", "critical_dq_failure"
    else:
        outcome, error_code = "SUCCESS", None
    rm.finalize_run(run_id, outcome, metrics, error_code=error_code)
    return {"run_id": run_id, "status": outcome, "replay": recovery,
            "metrics": metrics, "dq": dq,
            "checkpoint": checkpoint_result, "counts": _counts(),
            "affected_keys": len(affected_list),
            "transformation_version": tv, "dictionary_version": dv,
            "dictionary_reference_time": reference_time.isoformat() + "Z"}
