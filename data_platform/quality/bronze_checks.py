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

Checks read durable state, including the original winner positions in DQ-06.
"""

import json
from contextvars import ContextVar
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from data_platform.bronze.timeline import expected_status, references
from data_platform.quality._merge_source import merge_source
from data_platform.shared import metadata_reader as md


CRITICAL_CHECKS = ("BR-DQ-01", "BR-DQ-02", "BR-DQ-03", "BR-DQ-04", "BR-DQ-05", "BR-DQ-06",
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


# A direct check writes immediately. Only the suite defers its rows until all
# checks return. Keep concurrent and nested suite calls in separate contexts.
_pending = ContextVar("bronze_quality_rows", default=None)


def _merge(rows):
    t = md.table("metadata", "data_quality_results")
    spark = _spark()
    with merge_source(spark, rows, "jl_dq_src") as view:
        spark.sql(
            f"MERGE INTO {t} AS tgt USING {view} AS src "
            f"ON tgt.quality_result_id = src.quality_result_id "
            f"WHEN MATCHED THEN UPDATE SET result_status = src.result_status, severity = src.severity, "
            f"  expected_value = src.expected_value, actual_value = src.actual_value, "
            f"  failed_record_count = src.failed_record_count, checked_at = src.checked_at "
            f"WHEN NOT MATCHED THEN INSERT *"
        )


def _record(run_id, check_id, check_name, severity, status, table_name,
            expected=None, actual=None, failed_count=0, error_code=None):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    error_code_sql = "NULL" if error_code is None else f"'{_esc(error_code)}'"
    row = (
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
    )
    pending = _pending.get()
    if pending is None:
        _merge([row])
    else:
        pending.append(row)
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
    """Only verified pre-Bronze rejections are warnings. Invalid persisted IDs fail."""
    n = _spark().sql(rf"""
        SELECT COUNT(*) AS n FROM (
            SELECT variant_get(payload, '$.id', 'variant') AS id
            FROM {_bronze()} WHERE run_id = '{_esc(run_id)}'
        ) ids
        WHERE id IS NULL OR is_variant_null(id)
           OR NOT (schema_of_variant(id) IN ('STRING', 'BIGINT')
                   OR schema_of_variant(id) RLIKE r'^DECIMAL\([0-9]+,0\)$')
           OR cast(id AS string) RLIKE r'(?U)^[\s\x1c-\x1f]*$'
    """).first()["n"]
    evidence = _spark().sql(f"""
        SELECT count(*) AS n, count(DISTINCT rejection_id) AS ids
        FROM {md.table('quarantine', 'rejected_postings')}
        WHERE run_id = '{_esc(run_id)}' AND bronze_reference IS NULL
          AND array_contains(failed_rule_ids, 'BR-DQ-02')
    """).first()
    if n or evidence.n != rejected_count or evidence.ids != rejected_count:
        return _record(run_id, "BR-DQ-02", "usable_source_identity", "CRITICAL", "FAIL",
                       "adzuna_jobs", expected=f"0 invalid IDs, {rejected_count} distinct rejects",
                       actual=f"{n} invalid IDs, {evidence.ids} distinct of {evidence.n} rejects",
                       failed_count=n + abs(evidence.ids - rejected_count) + evidence.n - evidence.ids)
    return _record(run_id, "BR-DQ-02", "usable_source_identity", "WARNING", "PASS",
                   "adzuna_jobs", expected="0 rejected records",
                   actual=f"{rejected_count} rejected, verified in quarantine",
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
    """Recheck each event by key, time, status and hash, independent of today's helper."""
    observations = _spark().sql(
        f"SELECT posting_key, run_id, observed_at AS ingested_at, observation_status, "
        f"observation_order, observed_payload_hash AS payload_hash FROM {_observations()} "
        f"WHERE run_id = '{_esc(run_id)}'")
    history = references(_spark(), observations)
    n = (observations.join(history, "posting_key")
         .filter((observations.observation_order < 0)
                 | ~expected_status().eqNullSafe(observations.observation_status)).count())
    return _record(run_id, "BR-DQ-06", "observations_reference_durable", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "posting_observations",
                   expected="0 invalid observations", actual=f"{n} invalid",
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
    rows = []
    token = _pending.set(rows)
    try:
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
    finally:
        _pending.reset(token)
    _merge(rows)
    critical_failures = [r["check_id"] for r in results
                         if r["severity"] == "CRITICAL" and r["status"] == "FAIL"]
    return {"results": results, "critical_failures": critical_failures}
