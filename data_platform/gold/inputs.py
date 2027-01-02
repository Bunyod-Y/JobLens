"""Fail-closed Delta input capture and synthetic authorization."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Lock

from pyspark.sql import functions as F

from data_platform.config import settings
from data_platform.quality import bronze_checks, silver_checks
from data_platform.shared import metadata_reader as md, permissions

SILVER = ("job_postings", "job_postings_history", "job_skills")
META = ("source_permissions", "country_config", "source_config", "role_aliases",
        "skill_dictionary", "pipeline_runs", "data_quality_results", "posting_observations",
        "checkpoints", "query_manifests")
RIGHTS = ("INTERNAL_TRANSFORMATION", "INTERNAL_ANALYTICS", "HISTORICAL_RETENTION")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def isolated():
    """Every copy of the settings names one environment. In test every safety switch is off."""
    for cfg in (settings, md._settings, permissions._settings):
        cfg.validate_settings()
        switches = (cfg.ALLOW_EXTERNAL_CALLS, cfg.ALLOW_PUBLICATION) if cfg.ENVIRONMENT == "test" else ()
        require(cfg.ENVIRONMENT == settings.ENVIRONMENT and cfg.CATALOG_NAME == "joblens"
                and not any((*switches, cfg.ALLOW_PUBLIC_METRICS, cfg.APPROVED_TEST_CALLS_REMAINING)),
                "Mock Gold requires isolated test defaults")


def table(layer, key):
    name = md.table(layer, key)
    expected = f"joblens.test.{layer}_{key}" if settings.ENVIRONMENT == "test" else f"joblens.{layer}.{key}"
    require(name == expected, "Cross-environment target")
    return name


def dependencies():
    return {key: table(layer, key) for layer, names in (("silver", SILVER), ("metadata", META))
            for key in names}


def one(df, message):
    rows = df.limit(2).collect()
    require(len(rows) == 1, message)
    return rows[0]


def permission_guard(rows, shared_decision):
    # Keep the pinned Gold check independent of the live shared resolver.
    require(len(rows) == 1, "Missing or ambiguous active grant")
    grant = rows[0]
    require(grant.permission_status == "APPROVED" and (grant.evidence_reference or "").strip()
            and shared_decision["decision"] == permissions.GRANTED
            and shared_decision["permission_id"] == grant.permission_id
            and shared_decision["permission_version"] == grant.permission_version, "Grant denied")
    return [grant.permission_id, grant.permission_version]


def authorize(frames, spec, at):
    source = F.col("source_id") == spec.source_id
    config = one(frames["source_config"].where(source), "Source config ambiguous")
    country = one(frames["country_config"].where(
        source & (F.col("country_code") == spec.country_code)), "Country config ambiguous")
    require(config.is_enabled and country.is_enabled, "Disabled scope")
    grants = {}
    for right in RIGHTS:
        history = frames["source_permissions"].where(source & (F.col("permission_type") == right))
        instant = permissions.epoch_micros(at)
        active = history.where((F.unix_micros("effective_from") <= instant) & (
            F.col("effective_to").isNull() | (F.unix_micros("effective_to") > instant)))
        rows = active.limit(2).collect()
        verdict = permissions.evaluate_source_permission(spec.source_id, right, at=at)
        grants[right] = permission_guard(rows, verdict)
        if right == "HISTORICAL_RETENTION" and rows[0].retention_days is not None:
            # The pilot scans the full available history, including earlier observations.
            raise ValueError("Finite retention requires bounded historical inputs")
    return grants


def live_grants(spark, spec):
    isolated()
    frames = {k: spark.table(table("metadata", k))
              for k in ("source_config", "country_config", "source_permissions")}
    return authorize(frames, spec, datetime.now(timezone.utc))


def _empty_noop(frames, spec, bronze, silver):
    """Silver exits before SL checks on a no-event run. Require positive proof."""
    if not (spec.source_reported_total == 0 and spec.stable_total is True
            and bronze.records_received == 0 and silver.records_received == 0):
        return False
    evidence = coverage_evidence(frames, spec, {"bronze_end_us": bronze.end_us})
    from .datasets import coverage_decision
    if coverage_decision(spec, evidence) != ("COMPLETE", "verified_empty"):
        return False
    # No prior unchecked current state may be carried through a no-op exception.
    prefix = f"{spec.source_id}:{spec.country_code}:"
    return not any(frames[name].where(F.col("posting_key").startswith(prefix)).take(1)
                   for name in (*SILVER, "posting_observations"))


def upstream(frames, spec):
    runs = frames["pipeline_runs"]
    checks = frames["data_quality_results"]
    expected = (("bronze", spec.bronze_run_id, spec.scope_id, bronze_checks.CRITICAL_CHECKS),
                ("silver", spec.silver_run_id, f"{spec.source_id}:{spec.country_code}:silver",
                 silver_checks.CRITICAL_CHECKS))
    found = []
    for layer, rid, scope, required in expected:
        run = one(runs.where(F.col("run_id") == rid).selectExpr(
            "*", "unix_micros(dictionary_reference_time) as ref_us",
            "unix_micros(started_at) as start_us", "unix_micros(completed_at) as end_us"),
            "Missing or duplicate upstream run")
        require(run.environment == settings.ENVIRONMENT and run.status == "SUCCESS" and run.scope_id == scope
                and run.source_id == spec.source_id and run.country_code == spec.country_code
                and run.end_us is not None and run.start_us <= run.end_us, "Upstream barrier failed")
        competing = runs.where((F.col("source_id") == spec.source_id)
                               & (F.col("country_code") == spec.country_code)
                               & (F.col("role_id") != "gold") & (F.col("run_id") != rid)
                               & ((F.col("role_id") == "silver") if layer == "silver" else
                                  (F.col("role_id") != "silver"))
                               & (F.col("status").isin("CREATED", "RUNNING")
                                  | (F.expr("unix_micros(completed_at)") >= run.end_us)))
        require(not competing.take(1), "Unsettled upstream writes or stale upstream run")
        dq = checks.where((F.col("run_id") == rid) & (F.col("layer") == layer))
        results = dq.select("check_id", "result_status", "severity").collect()
        if layer == "silver" and not results and _empty_noop(frames, spec, found[0], run):
            found.append(run)
            continue
        passed = [r.check_id for r in results if r.result_status == "PASS"]
        require(all(passed.count(k) == 1 and sum(r.check_id == k for r in results) == 1 for k in required) and all(
            r.result_status == "PASS" for r in results if r.severity == "CRITICAL"),
            "Incomplete upstream quality evidence")
        found.append(run)
    bronze, silver = found
    require(bronze.end_us <= silver.start_us and silver.ref_us is not None
            and bronze.start_us <= permissions.epoch_micros(spec.cutoff)
            and silver.dictionary_version == spec.dictionary_version
            and silver.transformation_version is not None, "Silver context mismatch")
    return {"reference_us": silver.ref_us, "silver_version": silver.transformation_version,
            "bronze_end_us": bronze.end_us, "silver_end_us": silver.end_us}


def _sweep(spark, read):
    """One fresh inventory. Join every in-flight read before returning or raising."""
    tables = dependencies()
    lock = Lock()
    failure = None

    def fetch(name):
        nonlocal failure
        with lock:
            if failure is not None:
                return  # skip queued work once this sweep is unusable
        try:
            return read(spark, name)
        except Exception as exc:
            # map yields in input order, which need not be the order of failures.
            with lock:
                if failure is None:
                    failure = exc

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = dict(zip(tables, pool.map(fetch, tables.values()), strict=True))
    if failure is not None:
        raise failure
    return results


def versions(spark):
    return _sweep(spark, lambda session, name:
                  session.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version)


def identities(spark):
    # Replacement of a table can reuse version numbers under the same name.
    return _sweep(spark, lambda session, name: session.sql(f"DESCRIBE DETAIL {name}").first().id)


def read_pins(spark, pins):
    require(set(pins) == set(dependencies()), "Dependency inventory mismatch")
    return {key: spark.read.option("versionAsOf", int(pins[key])).table(name)
            for key, name in dependencies().items()}


def capture(spark, spec):
    # All versions in the first sweep precede the second sweep. Equality proves
    # there was a common stable instant, including the pipeline run ledger.
    before = live_grants(spark, spec)
    barrier = upstream({k: spark.table(name) for k, name in dependencies().items()}, spec)
    ids = identities(spark)
    pins = versions(spark)
    frames = read_pins(spark, pins)
    require(upstream(frames, spec) == barrier, "Barrier changed")
    grants = authorize(frames, spec, spec.cutoff)
    require(grants == before == live_grants(spark, spec), "Permission drift")
    require(versions(spark) == pins and identities(spark) == ids, "Concurrent input write during Gold capture")
    return {"pins": pins, "grants": grants, "barrier": barrier, "identities": ids}


def coverage_evidence(frames, spec, barrier):
    cp = frames["checkpoints"].where(F.col("scope_id") == spec.scope_id).selectExpr(
        "last_successful_run_id", "unix_micros(last_complete_window_start) as start_us",
        "unix_micros(last_complete_window_end) as end_us").limit(2).collect()
    if len(cp) != 1 or cp[0].last_successful_run_id != spec.bronze_run_id:
        return {}
    def utc(us):
        return None if us is None else datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)
    result = dict(window_start=utc(cp[0].start_us), window_end=utc(cp[0].end_us),
                  last_complete_at=utc(barrier["bronze_end_us"]))
    requests = frames["query_manifests"].where(F.col("run_id") == spec.bronze_run_id)
    rows = requests.selectExpr("source_id", "scope_id", "request_status", "records_received",
                               "CASE WHEN schema_of_variant(variant_get(request_params, '$.page', 'variant'))"
                               " = 'BIGINT' THEN try_variant_get(request_params, '$.page', 'int') END page").collect()
    if not rows or any(r.page is None or r.records_received is None for r in rows):
        return result
    pages = [r.page for r in rows if r.request_status == "SUCCESS"]
    result.update(completed_pages=len(set(pages)), retrieved_records=sum(r.records_received for r in rows),
                  requests_ok=all(r.source_id == spec.source_id and r.scope_id == spec.scope_id
                                  and r.request_status == "SUCCESS" for r in rows)
                  and sorted(pages) == list(range(1, len(rows) + 1)))
    return result
