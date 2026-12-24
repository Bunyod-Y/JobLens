"""JobLens latest-hash helper reconciliation (Phase 4).

bronze.latest_payload_hash is a REBUILDABLE optimization - bronze.adzuna_jobs is the
authoritative history. This module provides:

  verify_latest_hash() : read-only consistency check - recomputes the helper state
      from Bronze and reports any business-field mismatches (both directions).
  rebuild_latest_hash(): full authoritative rebuild - MERGE recomputed state over the
      helper (update matching, insert missing, DELETE helper rows that no longer
      correspond to any Bronze version - the only path that removes helper rows,
      e.g. after controlled legal deletion). Not used during normal ingestion.
  reconcile_run()     : targeted recovery reconciliation - brings helper state up to
      date for the Bronze versions of ONE run (Scenario H / failure F04), applying
      the same recency guard as the normal writer (an older run can never rewind).

Normal ingestion NEVER scans bronze.adzuna_jobs wholesale: it joins the small
incoming batch against the helper only. Full-table scans happen exclusively in
these maintenance/recovery functions - that is the documented performance trade-off
of keeping Bronze authoritative while avoiding per-run Bronze scans.

Deterministic rebuild ordering: ingested_at DESC, observation_order DESC, run_id
DESC - the mirror of the writer's recency guard, so a rebuild and normal writes can
never disagree about which version is 'latest'.
"""

from pyspark.sql import SparkSession

from data_platform.bronze import bronze_writer as bw


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(value: str) -> str:
    return str(value).replace("'", "''")


_DERIVED_SQL = """
SELECT run_id, source, ingested_at, payload_hash, posting_key, source2, country_code,
       source_job_id, observation_order,
       row_number() OVER (PARTITION BY posting_key
                          ORDER BY ingested_at DESC, observation_order DESC, run_id DESC) AS rn
FROM (
  SELECT run_id, source, ingested_at, payload_hash,
         concat(source, ':', variant_get(request_context, '$.country_code', 'string'),
                ':', cast(payload:id AS string)) AS posting_key,
         source AS source2,
         variant_get(request_context, '$.country_code', 'string') AS country_code,
         cast(payload:id AS string) AS source_job_id,
         cast(variant_get(request_context, '$.observation_order', 'string') AS int) AS observation_order
  FROM {bronze}
) d
"""


def _recomputed(view_name: str, where: str = "1=1"):
    bronze = bw.bronze_table()
    return _spark().sql(_DERIVED_SQL.format(bronze=bronze)).filter(where) \
        .withColumnRenamed("payload_hash", "latest_payload_hash") \
        .withColumnRenamed("run_id", "latest_bronze_run_id") \
        .withColumnRenamed("ingested_at", "latest_ingested_at") \
        .withColumnRenamed("observation_order", "latest_observation_order") \
        .filter("rn = 1").drop("rn")


def verify_latest_hash() -> dict:
    """Read-only: compare helper business fields against recomputed-from-Bronze state."""
    helper = bw.helper_table()
    recomputed = _recomputed("verify").select(
        "posting_key", "latest_payload_hash", "latest_bronze_run_id",
        "latest_ingested_at", "latest_observation_order")
    recomputed.createOrReplaceTempView("jl_helper_verify_src")
    drift = _spark().sql(
        f"SELECT COUNT(*) AS n FROM ("
        f"  SELECT 'helper_newer_or_stale' AS side, t.posting_key FROM {helper} t "
        f"  LEFT JOIN jl_helper_verify_src s ON t.posting_key = s.posting_key "
        f"  WHERE t.latest_payload_hash <> s.latest_payload_hash "
        f"     OR t.latest_bronze_run_id <> s.latest_bronze_run_id "
        f"     OR t.latest_ingested_at <> s.latest_ingested_at "
        f"     OR t.latest_observation_order <> s.latest_observation_order "
        f"     OR s.posting_key IS NULL"
        f"  UNION ALL"
        f"  SELECT 'bronze_newer' AS side, s.posting_key FROM jl_helper_verify_src s "
        f"  LEFT JOIN {helper} t ON t.posting_key = s.posting_key "
        f"  WHERE t.posting_key IS NULL)")
    row = drift.first()
    return {"mismatches": row["n"], "consistent": row["n"] == 0}


def rebuild_latest_hash() -> dict:
    """Full authoritative rebuild of the helper from Bronze history."""
    helper = bw.helper_table()
    before = _spark().sql(f"SELECT COUNT(*) AS n FROM {helper}").first()["n"]
    recomputed = _recomputed("rebuild").selectExpr(
        "posting_key", "source2 AS source", "country_code", "source_job_id",
        "latest_payload_hash", "latest_bronze_run_id", "latest_ingested_at",
        "latest_observation_order")
    recomputed.createOrReplaceTempView("jl_helper_rebuild_src")
    _spark().sql(
        f"MERGE INTO {helper} AS tgt USING jl_helper_rebuild_src AS src "
        f"ON tgt.posting_key = src.posting_key "
        f"WHEN MATCHED THEN UPDATE SET "
        f"  latest_payload_hash = src.latest_payload_hash, "
        f"  latest_bronze_run_id = src.latest_bronze_run_id, "
        f"  latest_ingested_at = src.latest_ingested_at, "
        f"  latest_observation_order = src.latest_observation_order, "
        f"  updated_at = current_timestamp() "
        f"WHEN NOT MATCHED THEN INSERT (posting_key, source, country_code, source_job_id, "
        f"  latest_payload_hash, latest_bronze_run_id, latest_ingested_at, "
        f"  latest_observation_order, updated_at) VALUES (src.posting_key, src.source, "
        f"  src.country_code, src.source_job_id, src.latest_payload_hash, "
        f"  src.latest_bronze_run_id, src.latest_ingested_at, "
        f"  src.latest_observation_order, current_timestamp()) "
        f"WHEN NOT MATCHED BY SOURCE THEN DELETE"
    )
    after = _spark().sql(f"SELECT COUNT(*) AS n FROM {helper}").first()["n"]
    verification = verify_latest_hash()
    return {"helper_before": before, "helper_after": after,
            "post_rebuild_consistent": verification["consistent"]}


def reconcile_run(run_id: str) -> dict:
    """Targeted recovery: sync helper state for the Bronze versions of ONE run.

    Used after a crash between Bronze persistence and the helper update (failure F04,
    Scenario H). Applies the writer's recency guard, so a reconciled older run can
    never rewind a newer helper state.
    """
    helper = bw.helper_table()
    run_rows = _recomputed("reconcile").filter(f"latest_bronze_run_id = '{_esc(run_id)}'")
    missing_before = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {helper} "
        f"WHERE latest_bronze_run_id = '{_esc(run_id)}'").first()["n"]
    run_rows.createOrReplaceTempView("jl_helper_reconcile_src")
    _spark().sql(
        f"MERGE INTO {helper} AS tgt USING jl_helper_reconcile_src AS src "
        f"ON tgt.posting_key = src.posting_key "
        f"WHEN MATCHED AND src.latest_payload_hash <> tgt.latest_payload_hash "
        f"  AND (src.latest_ingested_at > tgt.latest_ingested_at "
        f"       OR (src.latest_ingested_at = tgt.latest_ingested_at "
        f"           AND src.latest_observation_order > tgt.latest_observation_order)) "
        f"THEN UPDATE SET latest_payload_hash = src.latest_payload_hash, "
        f"  latest_bronze_run_id = src.latest_bronze_run_id, "
        f"  latest_ingested_at = src.latest_ingested_at, "
        f"  latest_observation_order = src.latest_observation_order, "
        f"  updated_at = current_timestamp() "
        f"WHEN NOT MATCHED THEN INSERT (posting_key, source, country_code, source_job_id, "
        f"  latest_payload_hash, latest_bronze_run_id, latest_ingested_at, "
        f"  latest_observation_order, updated_at) VALUES (src.posting_key, src.source2, "
        f"  src.country_code, src.source_job_id, src.latest_payload_hash, "
        f"  src.latest_bronze_run_id, src.latest_ingested_at, "
        f"  src.latest_observation_order, current_timestamp())"
    )
    current_for_run = _spark().sql(
        f"SELECT COUNT(*) AS n FROM {helper} "
        f"WHERE latest_bronze_run_id = '{_esc(run_id)}'").first()["n"]
    return {"run_versions_reconciled": current_for_run, "pre_existing_current": missing_before}
