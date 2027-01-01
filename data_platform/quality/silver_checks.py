"""JobLens Silver data quality checks (Phase 5) - SL-DQ-01..SL-DQ-14.

Scope: TRANSFORMATION quality (identity, SCD2 integrity, business-hash
stability, salary consistency, skill dictionary integrity, quarantine
consistency, Bronze<->Silver reconciliation, replay idempotency). Bronze
envelope quality is Phase 4 (BR-DQ-*); publication quality is Phase 6+.

Severity policy: structural Silver integrity failures are CRITICAL and block
the Silver checkpoint advancement (mirroring Phase 4: critical failure -> run
outcome FAILED/PARTIAL, no checkpoint). Invalid-salary PRESENCE is not a
failure (posting retained with flag); its consistency is checked.

Evidence writes are idempotent. Preserve the original Silver quality_result_id
(run_id + "#" + check_id + table_name) so recovery updates the existing row.
Warnings use severity and counts within the Phase 3 result_status enum.

Verification style: every check reads DURABLE state only (Silver/quarantine/
Bronze tables), never in-memory run state - results are independently
replayable.
"""

from contextvars import ContextVar
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession

from data_platform.quality._merge_source import merge_source
from data_platform.shared import metadata_reader as md
from data_platform.silver import silver_writer as sw
from data_platform.silver.scd_type2 import business_hash_expr


def _utc_ts(value) -> str:
    """UTC-exact SQL literal independent of Spark session timezone."""
    return f"timestamp_micros({md._epoch_micros(md._normalize_reference_time(value))})"


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def _now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


# Checks whose failure blocks the Silver checkpoint.
CRITICAL_CHECKS = tuple(f"SL-DQ-{i:02d}" for i in range(1, 15))


# A direct check writes immediately. Only the suite defers its rows until all
# checks return. Keep concurrent and nested suite calls in separate contexts.
_pending = ContextVar("silver_quality_rows", default=None)


def _merge(rows):
    t = md.table("metadata", "data_quality_results")
    spark = _spark()
    with merge_source(spark, rows, "jl_sdq_src") as view:
        spark.sql(
            f"MERGE INTO {t} AS tgt USING {view} AS src "
            f"ON tgt.quality_result_id = src.quality_result_id "
            f"WHEN MATCHED THEN UPDATE SET result_status = src.result_status, "
            f"  expected_value = src.expected_value, actual_value = src.actual_value, "
            f"  failed_record_count = src.failed_record_count, checked_at = src.checked_at "
            f"WHEN NOT MATCHED THEN INSERT *"
        )


def _record(run_id, check_id, check_name, severity, status, table_name,
            expected=None, actual=None, failed_count=0, error_code=None):
    now = _now()
    error_code_sql = "NULL" if error_code is None else f"'{_esc(error_code)}'"
    row = (
        f"SELECT concat('{_esc(run_id)}', '#', '{_esc(check_id)}', "
        f"  '{_esc(table_name)}') AS quality_result_id, "
        f"'{_esc(run_id)}' AS run_id, 'silver' AS layer, "
        f"'{_esc(table_name)}' AS table_name, '{_esc(check_id)}' AS check_id, "
        f"'{_esc(check_name)}' AS check_name, '{_esc(severity)}' AS severity, "
        f"'{_esc(str(expected) if expected is not None else '')}' AS expected_value, "
        f"'{_esc(str(actual) if actual is not None else '')}' AS actual_value, "
        f"{int(failed_count)} AS failed_record_count, '{_esc(status)}' AS result_status, "
        f"{_utc_ts(now)} AS checked_at, {error_code_sql} AS error_code, "
        f"{_utc_ts(now)} AS created_at"
    )
    pending = _pending.get()
    if pending is None:
        _merge([row])
    else:
        pending.append(row)
    return {"check_id": check_id, "status": status, "severity": severity,
            "failed_record_count": failed_count}


def _count(sql: str) -> int:
    return _spark().sql(sql).first()["n"]


def sl_dq_01_unique_current_keys(run_id):
    n = _count(f"SELECT COUNT(*) AS n FROM (SELECT posting_key "
               f"FROM {sw.current_table()} GROUP BY posting_key HAVING COUNT(*) > 1)")
    return _record(run_id, "SL-DQ-01", "unique_current_posting_keys", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings",
                   expected="0 duplicated posting_keys", actual=f"{n} duplicated keys",
                   failed_count=n)


def sl_dq_02_business_hash_recomputes(run_id):
    cur = sw.current_table()
    n = _count(f"SELECT COUNT(*) AS n FROM {cur} "
               f"WHERE business_hash <> {business_hash_expr()} "
               f"  OR business_hash IS NULL")
    return _record(run_id, "SL-DQ-02", "business_hash_recomputes", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings",
                   expected="0 business_hash mismatches vs tracked attributes",
                   actual=f"{n} mismatching rows", failed_count=n)


def sl_dq_03_version_continuity(run_id):
    hist = sw.history_table()
    n = _count(f"SELECT COUNT(*) AS n FROM (SELECT posting_key "
               f"FROM {hist} GROUP BY posting_key "
               f"HAVING min(version_number) <> 1 "
               f"    OR max(version_number) <> count(*) "
               f"    OR count(DISTINCT version_number) <> count(*))")
    return _record(run_id, "SL-DQ-03", "version_number_continuity", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings_history",
                   expected="version numbers 1..n per key, no gaps, no dups",
                   actual=f"{n} keys with gaps/duplicates", failed_count=n)


def sl_dq_04_single_current_version(run_id):
    hist = sw.history_table()
    n = _count(f"SELECT COUNT(*) AS n FROM (SELECT posting_key "
               f"FROM {hist} GROUP BY posting_key "
               f"HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1 "
               f"    OR sum(CASE WHEN is_current AND valid_to IS NULL THEN 1 "
               f"              ELSE 0 END) <> 1 "
               f"    OR sum(CASE WHEN (NOT is_current) AND valid_to IS NULL "
               f"              THEN 1 ELSE 0 END) <> 0)")
    return _record(run_id, "SL-DQ-04", "single_open_current_version", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings_history",
                   expected="exactly 1 open current version per key",
                   actual=f"{n} keys violating", failed_count=n)


def sl_dq_05_validity_windows(run_id):
    hist = sw.history_table()
    n = _count(f"""
        SELECT COUNT(*) AS n FROM (
          SELECT posting_key, version_number, valid_from, valid_to,
                 lead(valid_from) OVER (PARTITION BY posting_key
                     ORDER BY version_number) AS next_from
          FROM {hist})
        WHERE (valid_to IS NOT NULL AND (valid_to <= valid_from
                                        OR valid_to <> next_from))
           OR (valid_to IS NULL AND next_from IS NOT NULL)
    """)
    return _record(run_id, "SL-DQ-05", "validity_window_continuity", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings_history",
                   expected="valid_to = next valid_from > valid_from; last open",
                   actual=f"{n} violating versions", failed_count=n)


def sl_dq_06_distinct_consecutive_versions(run_id):
    hist = sw.history_table()
    n = _count(f"""
        SELECT COUNT(*) AS n FROM (
          SELECT posting_key, version_number, business_hash,
                 lag(business_hash) OVER (PARTITION BY posting_key
                     ORDER BY version_number) AS prev_hash
          FROM {hist})
        WHERE prev_hash IS NOT NULL AND prev_hash = business_hash
    """)
    return _record(run_id, "SL-DQ-06", "distinct_consecutive_versions",
                   "CRITICAL", "PASS" if n == 0 else "FAIL",
                   "job_postings_history",
                   expected="0 consecutive versions sharing a business_hash",
                   actual=f"{n} redundant versions", failed_count=n)


def sl_dq_07_current_matches_open_version(run_id):
    cur, hist = sw.current_table(), sw.history_table()
    n = _count(f"SELECT COUNT(*) AS n FROM {cur} c LEFT JOIN {hist} h "
               f"ON h.posting_key = c.posting_key AND h.is_current "
               f"WHERE h.business_hash IS NULL "
               f"   OR h.business_hash <> c.business_hash")
    return _record(run_id, "SL-DQ-07", "current_matches_open_version",
                   "CRITICAL", "PASS" if n == 0 else "FAIL", "job_postings",
                   expected="current row = open history version",
                   actual=f"{n} mismatching keys", failed_count=n)


_ENUMS = ("work_mode IN ('remote','hybrid','onsite','unknown')",
          "seniority_level IN ('intern','junior','mid','senior','lead',"
          "'principal','unknown')",
          "salary_period IS NULL OR salary_period IN "
          "('annual','monthly','weekly','daily','hourly')",
          "record_status IN ('ACTIVE','OUT_OF_SCOPE')")


def sl_dq_08_enum_domains(run_id):
    bad = 0
    for t in (sw.current_table(), sw.history_table()):
        conds = " OR ".join(f"NOT ({c})" for c in _ENUMS)
        bad += _count(f"SELECT COUNT(*) AS n FROM {t} WHERE {conds}")
    return _record(run_id, "SL-DQ-08", "enum_domains", "CRITICAL",
                   "PASS" if bad == 0 else "FAIL", "job_postings",
                   expected="0 rows outside enum domains",
                   actual=f"{bad} violating rows", failed_count=bad)


def sl_dq_09_salary_consistency(run_id):
    cur = sw.current_table()
    violations = _count(f"""
        SELECT COUNT(*) AS n FROM {cur} WHERE
          (salary_is_valid = false AND NOT array_contains(quality_flags,
               'INVALID_SALARY'))
       OR (salary_is_valid = false AND salary_midpoint IS NOT NULL)
       OR (salary_is_valid = true AND (salary_midpoint IS NULL
               OR salary_min IS NULL OR salary_max IS NULL))
       OR (salary_is_valid IS NULL AND (salary_min IS NOT NULL
               OR salary_max IS NOT NULL OR salary_midpoint IS NOT NULL))
    """)
    invalid_present = _count(f"SELECT COUNT(*) AS n FROM {cur} "
                            f"WHERE salary_is_valid = false")
    sev = "CRITICAL" if violations else "INFO"
    return _record(run_id, "SL-DQ-09", "salary_flag_consistency", sev,
                   "PASS" if violations == 0 else "FAIL", "job_postings",
                   expected="flags/midpoints consistent with validity",
                   actual=f"{violations} inconsistencies; {invalid_present} "
                          f"postings carry invalid salary (retained)",
                   failed_count=violations)


def sl_dq_10_skills_reference_dictionary(run_id):
    skills = sw.skills_table()
    dict_table = md.table("metadata", "skill_dictionary")
    n = _count(f"""
        SELECT COUNT(*) AS n FROM (
          SELECT DISTINCT s.skill_id, s.dictionary_version FROM {skills} s
          LEFT JOIN {dict_table} d
            ON d.skill_id = s.skill_id
           AND d.dictionary_version = s.dictionary_version
           AND d.is_enabled = true
          WHERE d.skill_id IS NULL)
    """)
    return _record(run_id, "SL-DQ-10", "skills_reference_dictionary",
                   "CRITICAL", "PASS" if n == 0 else "FAIL", "job_skills",
                   expected="every skill_id exists in its dictionary version",
                   actual=f"{n} unknown skill references", failed_count=n)


def sl_dq_11_skill_rows_wellformed(run_id):
    skills = sw.skills_table()
    dups = _count(f"SELECT COUNT(*) AS n FROM (SELECT posting_key, skill_id, "
                  f"dictionary_version FROM {skills} GROUP BY posting_key, "
                  f"skill_id, dictionary_version HAVING COUNT(*) > 1)")
    empty = _count(f"SELECT COUNT(*) AS n FROM {skills} "
                   f"WHERE size(matched_aliases) = 0 OR matched_aliases IS NULL")
    n = dups + empty
    return _record(run_id, "SL-DQ-11", "skill_rows_wellformed", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_skills",
                   expected="unique keys, non-empty matched_aliases",
                   actual=f"{dups} duplicated, {empty} empty", failed_count=n)


_TAXONOMY = "('MISSING_SOURCE_ID','MISSING_TITLE','INVALID_COUNTRY'," \
            "'INVALID_POSTING_IDENTITY','UNRESOLVABLE_DUPLICATE'," \
            "'UNSUPPORTED_PAYLOAD_STRUCTURE')"


def sl_dq_12_quarantine_consistency(run_id):
    q = sw.quarantine_table()
    n = _count(f"""
        SELECT COUNT(*) AS n FROM {q} WHERE
          rejection_reason NOT IN {_TAXONOMY}
       OR resolution_status NOT IN ('UNRESOLVED','RESOLVED')
       OR (resolution_status = 'RESOLVED' AND resolved_at IS NULL)
       OR (resolution_status = 'UNRESOLVED' AND resolved_at IS NOT NULL)
       OR length(bronze_payload_hash) <> 64
       OR transformation_version <= 0
    """)
    duplicates = _count(f"""
        SELECT count(*) AS n FROM (
          SELECT rejection_id FROM {q}
          GROUP BY rejection_id HAVING count(*) > 1
        )
    """)
    unresolved = _count(f"SELECT COUNT(*) AS n FROM {q} "
                        f"WHERE resolution_status = 'UNRESOLVED'")
    return _record(run_id, "SL-DQ-12", "quarantine_consistency", "CRITICAL",
                   "PASS" if not (n or duplicates) else "FAIL", "rejected_postings",
                   expected="valid taxonomy, resolution and hash; unique rejection IDs",
                   actual=f"{n} invalid rows, {duplicates} duplicate IDs, {unresolved} unresolved",
                   failed_count=n + duplicates)


def sl_dq_13_bronze_silver_reconciliation(run_id, affected_keys_df: DataFrame):
    """Every affected posting key is either current in Silver or quarantined."""
    if affected_keys_df is None or affected_keys_df.isEmpty():
        return _record(run_id, "SL-DQ-13", "bronze_silver_reconciliation",
                       "INFO", "SKIPPED", "rejected_postings",
                       expected="n/a", actual="no affected keys")
    affected_keys_df.select("posting_key").distinct().createOrReplaceTempView(
        "jl_sdq_affected")
    n = _count(f"""
        SELECT COUNT(*) AS n FROM jl_sdq_affected a
        WHERE a.posting_key IS NULL
           OR (NOT EXISTS (SELECT 1 FROM {sw.current_table()} c
                           WHERE c.posting_key = a.posting_key)
          AND NOT EXISTS (SELECT 1 FROM {sw.quarantine_table()} q
                          WHERE q.posting_key = a.posting_key
                            AND q.bronze_reference IS NOT NULL))
    """)
    return _record(run_id, "SL-DQ-13", "bronze_silver_reconciliation",
                   "CRITICAL", "PASS" if n == 0 else "FAIL",
                   "rejected_postings",
                   expected="every affected key current or quarantined",
                   actual=f"{n} keys neither current nor quarantined",
                   failed_count=n)


def sl_dq_14_replay_idempotency(run_id, before_after: dict = None):
    """Row counts of all four Silver/quarantine tables unchanged by the replay
    (before/after passed by the service - durable state only)."""
    if not before_after:
        return _record(run_id, "SL-DQ-14", "replay_idempotency", "INFO",
                       "SKIPPED", "job_postings",
                       expected="n/a", actual="no before/after counts supplied")
    diffs = {k: (before_after[k]["before"], before_after[k]["after"])
             for k in before_after
             if before_after[k]["before"] != before_after[k]["after"]}
    n = len(diffs)
    return _record(run_id, "SL-DQ-14", "replay_idempotency", "CRITICAL",
                   "PASS" if n == 0 else "FAIL", "job_postings",
                   expected="row counts identical before/after replay",
                   actual="stable" if n == 0 else f"{diffs}",
                   failed_count=n)


def run_silver_checks(run_id: str, affected_keys_df: DataFrame = None,
                      before_after: dict = None) -> dict:
    """Run all SL-DQ checks for a Silver run.

    Returns {results: [...], critical_failures: [check_ids], checks_run: n}.
    Only durable tables are read, so the aggregator is safe in recovery.
    """
    rows = []
    token = _pending.set(rows)
    try:
        results = [
            sl_dq_01_unique_current_keys(run_id),
            sl_dq_02_business_hash_recomputes(run_id),
            sl_dq_03_version_continuity(run_id),
            sl_dq_04_single_current_version(run_id),
            sl_dq_05_validity_windows(run_id),
            sl_dq_06_distinct_consecutive_versions(run_id),
            sl_dq_07_current_matches_open_version(run_id),
            sl_dq_08_enum_domains(run_id),
            sl_dq_09_salary_consistency(run_id),
            sl_dq_10_skills_reference_dictionary(run_id),
            sl_dq_11_skill_rows_wellformed(run_id),
            sl_dq_12_quarantine_consistency(run_id),
            sl_dq_13_bronze_silver_reconciliation(run_id, affected_keys_df),
            sl_dq_14_replay_idempotency(run_id, before_after),
        ]
    finally:
        _pending.reset(token)
    _merge(rows)
    failures = [r["check_id"] for r in results if r["status"] == "FAIL"]
    return {"results": results, "critical_failures": failures,
            "checks_run": len(results)}
