"""JobLens Bronze batch writers (Phase 4).

Exactly ONE batched Delta MERGE transaction per logical run per table - never
row-by-row writes, never multiple small transactions during a healthy run:

  persist_bronze_versions : insert-only MERGE into bronze.adzuna_jobs keyed
      (run_id, payload_hash) - replays and recovery find existing versions and skip
      (idempotent persistence; BR-DQ-04).
  update_latest_hash      : recency-guarded MERGE into bronze.latest_payload_hash.
      UNCHANGED postings are never fed to the MERGE (healthy helper rows are not
      rewritten); the MATCHED guard (newer ingested_at, or equal timestamp with a
      higher observation_order) makes older replayed runs unable to rewind state.
  record_observations     : ONE batch insert-only MERGE into
      metadata.posting_observations keyed (run_id, posting_key) - batch form of the
      Phase 3 writer with identical first-writer-wins semantics, so duplicate
      postings across pages/aliases and replays collapse to one observation.

Observations are written only AFTER the corresponding versions are durably persisted
(or verified against existing durable Bronze state) - a failed Bronze write can never
leave an observation referencing an unpersisted version (BR-DQ-06).

Delta MERGE trade-off (why MERGE, not append): a blind append is cheaper but cannot
deduplicate on replay - every recovery/replay would duplicate versions. MERGE pays a
read+diff of the target's matching files per run; with page-bounded batches (tens of
rows) and small tables this is negligible, and it makes replay safety structural
rather than procedural. Small-file risk: one MERGE commit per run per table = O(3)
files per run; at nightly cadence this is far below any concern, and a future
OPTIMIZE-compaction schedule is the standard remedy at scale (documented, not needed
at Phase 4 volumes).

All writes resolve through config.settings (ENVIRONMENT=test -> joblens.test.*).
"""

from pyspark.sql import SparkSession, functions as F

from data_platform.shared import metadata_reader as md


def _spark():
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(value: str) -> str:
    return str(value).replace("'", "''")


def _ts(dt) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


def _count(table: str, where: str = "1=1") -> int:
    return _spark().sql(f"SELECT COUNT(*) AS n FROM {table} WHERE {where}").first()["n"]


def bronze_table() -> str:
    return md.table("bronze", "adzuna_jobs")


def helper_table() -> str:
    return md.table("bronze", "latest_payload_hash")


def persist_bronze_versions(classified_df, run_id: str, source: str, ingested_at) -> dict:
    """Batch insert-only MERGE of NEW+CHANGED versions into bronze.adzuna_jobs."""
    t = bronze_table()
    src = classified_df.filter("classification IN ('NEW','CHANGED')")
    attempted = src.count()
    before = _count(t, f"run_id = '{_esc(run_id)}'")
    # Source view carries the envelope key explicitly: the incoming batch is
    # keyless by design (run identity belongs to the run, not the payload).
    src.selectExpr(
        f"'{_esc(run_id)}' AS run_id",
        "context_json", "payload_json", "payload_hash",
    ).createOrReplaceTempView("jl_bronze_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_bronze_src AS src "
        f"ON tgt.run_id = src.run_id AND tgt.payload_hash = src.payload_hash "
        f"WHEN NOT MATCHED THEN INSERT (run_id, source, ingested_at, request_context, "
        f"payload, payload_hash) VALUES ('{_esc(run_id)}', '{_esc(source)}', "
        f"timestamp('{_ts(ingested_at)}'), parse_json(src.context_json), "
        f"parse_json(src.payload_json), src.payload_hash)"
    )
    after = _count(t, f"run_id = '{_esc(run_id)}'")
    return {"attempted": attempted, "inserted": after - before, "present_for_run": after}


def update_latest_hash(classified_df, run_id: str, source: str, ingested_at) -> dict:
    """Recency-guarded MERGE of NEW+CHANGED postings into bronze.latest_payload_hash.

    Feed only NEW+CHANGED rows: UNCHANGED postings keep their healthy helper row
    untouched (no redundant rewrite of the complete row). The MATCHED guard blocks
    older replayed runs from rewinding newer state.
    """
    t = helper_table()
    src = classified_df.filter("classification IN ('NEW','CHANGED')")
    fed = src.count()
    src.createOrReplaceTempView("jl_helper_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_helper_src AS src "
        f"ON tgt.posting_key = src.posting_key "
        f"WHEN MATCHED AND src.payload_hash <> tgt.latest_payload_hash "
        f"  AND (timestamp('{_ts(ingested_at)}') > tgt.latest_ingested_at "
        f"       OR (timestamp('{_ts(ingested_at)}') = tgt.latest_ingested_at "
        f"           AND src.observation_order > tgt.latest_observation_order)) "
        f"THEN UPDATE SET latest_payload_hash = src.payload_hash, "
        f"  latest_bronze_run_id = '{_esc(run_id)}', "
        f"  latest_ingested_at = timestamp('{_ts(ingested_at)}'), "
        f"  latest_observation_order = src.observation_order, "
        f"  updated_at = current_timestamp() "
        f"WHEN NOT MATCHED THEN INSERT (posting_key, source, country_code, "
        f"  source_job_id, latest_payload_hash, latest_bronze_run_id, latest_ingested_at, "
        f"  latest_observation_order, updated_at) VALUES (src.posting_key, "
        f"  '{_esc(source)}', src.country_code, src.source_job_id, src.payload_hash, "
        f"  '{_esc(run_id)}', timestamp('{_ts(ingested_at)}'), src.observation_order, "
        f"  current_timestamp())"
    )
    current_for_run = _count(t, f"latest_bronze_run_id = '{_esc(run_id)}'")
    return {"fed": fed, "current_for_run": current_for_run}


def record_observations(classified_df, run_id: str, source: str, observed_at) -> dict:
    """Batch insert-only MERGE of ALL observed postings (NEW/CHANGED/UNCHANGED)
    into metadata.posting_observations on (run_id, posting_key).

    RECOVERY-SAFE CLASSIFICATION: the observation status is RE-DERIVED from
    durable Bronze state, not taken from the in-memory classification:
      * a posting whose exact (run, hash) version exists in Bronze -> the run
        persisted it: CHANGED if an older version of the same posting exists,
        else NEW;
      * otherwise -> UNCHANGED.
    This guarantees a recovery replay never reclassifies a persisted NEW/CHANGED
    posting as UNCHANGED (Phase 4 recovery contract), while a fresh run derives
    exactly the same statuses the in-memory classifier computed. Trade-off: a
    bounded join against Bronze per run (page-sized source; full-Bronze scan only
    in the sense of reading the version set - acceptable at pilot scale, and the
    posting_key derivation stays read-time, never a physical column).
    """
    t = md.table("metadata", "posting_observations")
    versions = _spark().sql(
        f"SELECT run_id AS v_run, payload_hash AS v_hash, "
        f"concat(source, ':', "
        f"  variant_get(request_context, '$.country_code', 'string'), ':', "
        f"  cast(variant_get(payload, '$.id', 'string') AS string)) AS v_key "
        f"FROM {bronze_table()}")
    this_run = versions.where(F.col("v_run") == run_id) \
        .select(F.col("v_hash").alias("hash_this"), F.col("v_key").alias("key_this"))
    older = versions.where(F.col("v_run") != run_id).select("v_key").distinct() \
        .withColumnRenamed("v_key", "key_older")
    src = classified_df.select("posting_key", "payload_hash", "request_id")
    total = src.count()
    joined = src.join(this_run,
                      (F.col("posting_key") == F.col("key_this")) &
                      (F.col("payload_hash") == F.col("hash_this")), "left") \
                 .join(older, F.col("posting_key") == F.col("key_older"), "left")
    final = joined.select(
        F.lit(run_id).alias("run_id"), "posting_key",
        F.when(F.col("hash_this").isNotNull() & F.col("key_older").isNotNull(),
               F.lit("CHANGED"))
         .when(F.col("hash_this").isNotNull(), F.lit("NEW"))
         .otherwise(F.lit("UNCHANGED")).alias("observation_status"),
        "payload_hash", "request_id")
    final.createOrReplaceTempView("jl_obs_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_obs_src AS src "
        f"ON tgt.run_id = src.run_id AND tgt.posting_key = src.posting_key "
        f"WHEN NOT MATCHED THEN INSERT (run_id, posting_key, source_id, observed_at, "
        f"  observed_payload_hash, observation_status, request_id, created_at) VALUES "
        f"('{_esc(run_id)}', src.posting_key, '{_esc(source)}', "
        f"  timestamp('{_ts(observed_at)}'), src.payload_hash, src.observation_status, "
        f"  src.request_id, current_timestamp())"
    )
    recorded = _count(t, f"run_id = '{_esc(run_id)}'")
    return {"observed": total, "recorded": recorded}
