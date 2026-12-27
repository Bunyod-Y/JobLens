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

Rebuilds and targeted reconciliation both rank authoritative versions before
the helper MERGE. Only the full rebuild removes orphan rows.
"""

from pyspark.sql import SparkSession, Window, functions as F

from data_platform.bronze import bronze_writer as bw
from data_platform.bronze.timeline import position, versions


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _recomputed(keys=None):
    history = versions(_spark())
    if keys is not None:
        history = history.join(keys.select("posting_key"), "posting_key", "left_semi")
    window = Window.partitionBy("posting_key").orderBy(F.expr(position("v")).desc())
    return (history.alias("v").withColumn("rn", F.row_number().over(window))
            .filter("rn = 1").drop("rn")
            .withColumnRenamed("payload_hash", "latest_payload_hash")
            .withColumnRenamed("run_id", "latest_bronze_run_id")
            .withColumnRenamed("ingested_at", "latest_ingested_at")
            .withColumnRenamed("observation_order", "latest_observation_order"))


def verify_latest_hash() -> dict:
    """Read-only: compare helper business fields against recomputed-from-Bronze state."""
    helper = bw.helper_table()
    recomputed = _recomputed().select(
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
    _recomputed().createOrReplaceTempView("jl_helper_rebuild_src")
    bw.merge_helper("jl_helper_rebuild_src", rebuild=True)
    after = _spark().sql(f"SELECT COUNT(*) AS n FROM {helper}").first()["n"]
    verification = verify_latest_hash()
    return {"helper_before": before, "helper_after": after,
            "post_rebuild_consistent": verification["consistent"]}


def reconcile_run(run_id: str, keys=None) -> dict:
    """Reconcile affected keys to their global winner, even if the helper is missing.

    Recovery may supply the original winners to include UNCHANGED observations.
    The standalone F04 path derives keys from the run's persisted versions.
    """
    if keys is None:
        keys = versions(_spark()).filter(F.col("run_id") == run_id)
    where = f"latest_bronze_run_id = '{bw._esc(run_id)}'"
    before = bw._count(bw.helper_table(), where)
    _recomputed(keys).createOrReplaceTempView("jl_helper_reconcile_src")
    bw.merge_helper("jl_helper_reconcile_src")
    return {"run_versions_reconciled": bw._count(bw.helper_table(), where),
            "pre_existing_current": before}
