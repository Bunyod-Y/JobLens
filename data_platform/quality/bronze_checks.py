"""JobLens Bronze data quality checks (Phase 4) - BR-DQ-01..BR-DQ-10.

Scope: INGESTION quality only (raw envelope integrity, identity, hashing, write
idempotency, helper consistency, observation durability, request reconciliation,
credential hygiene). Silver validation (titles, salary ranges, skill matching) is
Phase 5+ - and by design, records missing titles or carrying invalid salaries must
NOT be altered or dropped at Bronze; raw payloads stay exactly as received.

Severity policy: BR-DQ-01..08 failures are CRITICAL and block checkpoint
advancement; records missing source identity are counted as a WARNING
(BR-DQ-02 evidence) with a reprocessing/quarantine strategy recorded in the
result - never silently discarded. Results are recorded into
metadata.data_quality_results (test env; the resolver routes writes).

Verification style: every check reads DURABLE state only (tables, not in-memory
run state) so results are independently replayable.
"""

import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from data_platform.shared import metadata_reader as md


CRITICAL_CHECKS = ("BR-DQ-01", "BR-DQ-03", "BR-DQ-04", "BR-DQ-05", "BR-DQ-06",
                   "BR-DQ-07", "BR-DQ-08")


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _bronze():
    return md.table("bronze", "adzuna_jobs")


def _helper():
    return md.table("bronze", "latest_payload_hash")


def _observations():
    return md.table("metadata", "posting_observations")


def _manifest():
    return md.table("metadata", "query_manifests")


def _record(run_id, check_id, check_name, severity, status, table_name,
            expected=None, actual=None, failed_count=0, error_code=None):
    """Idempotent evidence write: MERGE on quality_result_id (run#check#table),
    so recovery re-runs refresh rather than duplicate rows."""
    t = md.table("metadata", "data_quality_results")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    error_code_sql = "NULL" if error_code is None else f"'{_esc(error_code)}'"
    _spark().sql(
        f"SELECT concat('{_esc(run_id)}', '#', '{_esc(check_id)}', '#', '{_esc(table_name)}') "
        f"  AS quality_result_id, "
        f"'{_esc(run_id)}' AS run_id, 'bronze' AS layer, "
        f"'{_esc(table_name)}' AS table_name, '{_esc(check_id)}' AS check_id, "
        f"'{_esc(check_name)}' AS check_name, '{_esc(severity)}' AS severity, "
        f"'{_esc(str(expected) if expected is not None else '')}' AS expected_value, "
        f"'{_esc(str(actual) if actual is not None else '')}' AS actual_value, "
        f"{int(failed_count)} AS failed_record_count, '{_esc(status)}' AS result_status, "
        f"timestamp('{now}') AS checked_at, {error_code_sql} AS error_code, "
        f"timestamp('{now}') AS created_at"
    ).createOrReplaceTempView("jl_dq_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_dq_src AS src "
        f"ON tgt.quality_result_id = src.quality_result_id "
        f"WHEN MATCHED THEN UPDATE SET result_status = src.result_status, "
        f"  expected_value = src.expected_value, actual_value = src.actual_value, "
        f"  failed_record_count = src.failed_record_count, checked_at = src.checked_at "
        f"WHEN NOT MATCHED THEN INSERT *"
    )
    return {"check_id": check_id, "status": status, "failed_record_count": failed_count,
            "severity": severity, "expected": expected, "actual": actual}


def br_dq_01_envelope_populated(run_id: str):
    """Required envelope fields populated for every persisted row of the run."""
    n = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {_bronze()} WHERE run_id = '{_esc(run_id)}' "
        f"AND (run_id IS NULL OR source IS NULL OR ingested_at IS NULL "
        f"OR request_context IS NULL OR payload IS NULL OR payload_hash IS NULL)") \
        .first()["n"]
    return _record(run_id, "BR-DQ-01", "envelope_fields_populated", "CRITICAL",
                  "PASS" if n == 0 else "FAIL", "adzuna_jobs",
                  expected="0 rows with missing envelope fields", actual=f"{n} rows",
                  failed_count=n)


def br_dq_02_identity_usable(run_id: str, rejected_count: int):
    """Every Bronze row has a usable source identity; missing-identity records
    were counted (severity WARNING) with an explicit reprocessing strategy -
    never silently discarded. Reprocessing strategy (Phase 4): records lacking
    identity cannot participate in incremental processing; they are preserved
    as DQ evidence here and will be routed to quarantine at Silver (Phase 5+).

    Note: result_status stays within the Phase 3 enum (PASS/FAIL/SKIPPED/
    ERROR - the valid_quality_result constraint enforces it); a rejected-record
    warning is carried by SEVERITY, failed_record_count and the actual value,
    not by the status (a persisted WARNING status would violate the constraint
    and fail the whole DQ write)."""
    n = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {_bronze()} WHERE run_id = '{_esc(run_id)}' "
        f"AND (variant_get(payload, '$.id', 'string') IS NULL "
        f"     OR variant_get(payload, '$.id', 'string') = '')").first()["n"]
    if n > 0:
        return _record(run_id, "BR-DQ-02", "usable_source_identity", "CRITICAL", "FAIL",
                       "adzuna_jobs", expected="0 Bronze rows without identity",
                       actual=f"{n} rows", failed_count=n)
    # Rejected (no-identity) source records are a WARNING by design, not a
    # check failure: the check itself passes - every PERSISTED row has identity.
    return _record(run_id, "BR-DQ-02", "usable_source_identity", "WARNING", "PASS",
                   "adzuna_jobs",
                   expected="0 rejected (no-identity) records",
                   actual=f"{rejected_count} rejected; evidence hashes recorded; "
                          "quarantine routing at Silver (Phase 5+)",
                   failed_count=rejected_count)


def br_dq_03_hash_recomputes(run_id: str, sample_limit: int = 50):
    """Stored payload hashes recompute correctly from the persisted payload
    (VARIANT -> to_json -> parse -> canonicalize; page-bounded, driver-safe)."""
    from data_platform.bronze.payload_hash import recompute_hash_from_stored
    rows = _spark().sql(
        f"SELECT payload_hash, to_json(payload) AS payload_json FROM {_bronze()} "
        f"WHERE run_id = '{_esc(run_id)}' LIMIT {int(sample_limit)}").collect()
    bad = 0
    for row in rows:
        try:
            if recompute_hash_from_stored(row["payload_json"]) != row["payload_hash"]:
                bad += 1
        except Exception:
            bad += 1
    return _record(run_id, "BR-DQ-03", "payload_hash_recomputes", "CRITICAL",
                  "PASS" if bad == 0 else "FAIL", "adzuna_jobs",
                  expected="0 mismatching hashes",
                  actual=f"{bad} mismatching of {len(rows)} sampled",
                  failed_count=bad)


def br_dq_04_no_duplicate_writes(run_id: str):
    """No duplicated logical Bronze write for a run and posting version."""
    n = _spark().sql(
        f"SELECT COUNT(*) AS n FROM ("
        f"  SELECT run_id, payload_hash FROM {_bronze()} "
        f"  WHERE run_id = '{_esc(run_id)}' "
        f"  GROUP BY run_id, payload_hash HAVING COUNT(*) > 1)").first()["n"]
    return _record(run_id, "BR-DQ-04", "no_duplicate_bronze_writes", "CRITICAL",
                  "PASS" if n == 0 else "FAIL", "adzuna_jobs",
                  expected="0 duplicated (run_id, payload_hash) groups",
                  actual=f"{n} duplicated groups", failed_count=n)


def br_dq_05_helper_references_bronze(run_id: str):
    """Every helper row pointing at this run references an existing persisted
    Bronze version (the helper must never point at an unpersisted version)."""
    n = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {_helper()} h "
        f"LEFT JOIN {_bronze()} b "
        f"  ON b.run_id = h.latest_bronze_run_id AND b.payload_hash = h.latest_payload_hash "
        f"WHERE h.latest_bronze_run_id = '{_esc(run_id)}' AND b.run_id IS NULL").first()["n"]
    return _record(run_id, "BR-DQ-05", "helper_references_bronze", "CRITICAL",
                  "PASS" if n == 0 else "FAIL", "latest_payload_hash",
                  expected="0 dangling helper rows", actual=f"{n} dangling rows",
                  failed_count=n)


def br_dq_06_observations_reference_durable(run_id: str):
    """Every successful observation references a durable posting version:
    NEW/CHANGED -> Bronze version of this run with the observed hash;
    UNCHANGED -> helper latest hash equals the observed hash."""
    bad_nc = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {_observations()} o "
        f"LEFT JOIN {_bronze()} b ON b.run_id = o.run_id "
        f"  AND b.payload_hash = o.observed_payload_hash "
        f"WHERE o.run_id = '{_esc(run_id)}' AND o.observation_status IN ('NEW','CHANGED') "
        f"AND b.run_id IS NULL").first()["n"]
    bad_u = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {_observations()} o "
        f"LEFT JOIN {_helper()} h ON h.posting_key = o.posting_key "
        f"WHERE o.run_id = '{_esc(run_id)}' AND o.observation_status = 'UNCHANGED' "
        f"AND (h.posting_key IS NULL OR h.latest_payload_hash <> o.observed_payload_hash) ") \
        .first()["n"]
    n = bad_nc + bad_u
    return _record(run_id, "BR-DQ-06", "observations_reference_durable", "CRITICAL",
                  "PASS" if n == 0 else "FAIL", "posting_observations",
                  expected="0 dangling observations", actual=f"{n} dangling",
                  failed_count=n)


def br_dq_07_request_reconciliation(run_id: str, expected_records_received: int,
                                      expected_requests_attempted: int):
    """Manifest counts reconcile with received records: sum(records_received)
    equals the run's measured received count; SUCCESS attempts equal the run's
    request counter."""
    row = _spark().sql(
        f"SELECT SUM(CASE WHEN request_status = 'SUCCESS' THEN 1 ELSE 0 END) AS ok, "
        f"  SUM(CASE WHEN request_status IN ('SUCCESS','FAILED') THEN 1 ELSE 0 END) AS finalized, "
        f"  SUM(CASE WHEN request_status = 'SUCCESS' THEN COALESCE(records_received, 0) "
        f"    ELSE 0 END) AS received, "
        f"  COUNT(*) AS attempts FROM {_manifest()} "
        f"WHERE run_id = '{_esc(run_id)}' AND request_status <> 'BLOCKED'").first()
    received_ok = (row["received"] or 0) == expected_records_received
    attempts_ok = (row["finalized"] or 0) == expected_requests_attempted
    status = "PASS" if received_ok and attempts_ok else "FAIL"
    return _record(run_id, "BR-DQ-07", "request_reconciliation", "CRITICAL", status,
                   "query_manifests",
                   expected=f"received={expected_records_received}, "
                            f"finalized_attempts={expected_requests_attempted}",
                   actual=f"received={row['received'] or 0}, finalized={row['finalized'] or 0}, "
                          f"attempts={row['attempts']}")


def br_dq_08_no_sensitive_params(run_id: str):
    """No sensitive request parameters persisted: every stored request_params
    key is allowlisted and no value looks like a secret (bounded collect - mock
    volumes only)."""
    from data_platform.ingestion.request_audit import SAFE_PARAM_KEYS, _SECRET_MARKERS
    rows = _spark().sql(
        f"SELECT to_json(request_params) AS p FROM {_manifest()} "
        f"WHERE run_id = '{_esc(run_id)}'").collect()
    bad = 0
    for row in rows:
        try:
            params = json.loads(row["p"]) if row["p"] else {}
        except Exception:
            bad += 1
            continue
        for key, value in params.items():
            if str(key).lower() not in SAFE_PARAM_KEYS:
                bad += 1
            elif any(m in str(value).lower() for m in _SECRET_MARKERS):
                bad += 1
    return _record(run_id, "BR-DQ-08", "no_sensitive_request_params", "CRITICAL",
                  "PASS" if bad == 0 else "FAIL", "query_manifests",
                  expected="0 non-allowlisted or secret-looking params",
                  actual=f"{bad} violations", failed_count=bad)


def br_dq_09_production_empty(spark=None):
    """Suite-level: production Bronze tables contain ZERO business records.
    Read-only cross-catalog count (no production writes of any kind)."""
    counts = {}
    spark = spark or _spark()
    for table in ("joblens.bronze.adzuna_jobs", "joblens.bronze.latest_payload_hash"):
        counts[table] = spark.sql(f"SELECT COUNT(*) AS n FROM {table}").first()["n"]
    ok = all(v == 0 for v in counts.values())
    return {"check_id": "BR-DQ-09", "status": "PASS" if ok else "FAIL",
            "production_counts": counts}


def br_dq_10_partial_no_checkpoint(run_id: str, scope_id: str):
    """Suite-level: a run without COMPLETE coverage did not advance its scope's
    checkpoint (last_successful_run_id must not equal this run_id when coverage
    was incomplete)."""
    parts = scope_id.split(":")
    ck = md.get_checkpoint(parts[0], parts[1], parts[2]) if len(parts) == 3 else None
    advanced_by_this_run = ck is not None and ck["last_successful_run_id"] == run_id
    ck_dict = dict(ck.asDict()) if ck is not None and hasattr(ck, "asDict") else ck
    return {"check_id": "BR-DQ-10", "advanced_by_incomplete_run": advanced_by_this_run,
            "status": "FAIL" if advanced_by_this_run else "PASS",
            "checkpoint": ck_dict}


def run_bronze_checks(run_id: str, source_id: str, expected_records_received: int,
                        expected_requests_attempted: int, rejected_count: int = None) -> dict:
    """Per-run BR-DQ-01..08 (recorded into metadata.data_quality_results).
    Returns {results, critical_failures}."""
    if rejected_count is None:
        try:
            run = md.get_pipeline_run(run_id)
            rejected_count = (run["records_quarantined"] or 0) if run else 0
        except Exception:
            rejected_count = 0
    results = [
        br_dq_01_envelope_populated(run_id),
        br_dq_02_identity_usable(run_id, rejected_count),
        br_dq_03_hash_recomputes(run_id),
        br_dq_04_no_duplicate_writes(run_id),
        br_dq_05_helper_references_bronze(run_id),
        br_dq_06_observations_reference_durable(run_id),
        br_dq_07_request_reconciliation(run_id, expected_records_received,
                                          expected_requests_attempted),
        br_dq_08_no_sensitive_params(run_id),
    ]
    critical_failures = [r["check_id"] for r in results
                         if r["severity"] == "CRITICAL" and r["status"] == "FAIL"]
    return {"results": results, "critical_failures": critical_failures}
