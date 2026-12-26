"""JobLens Bronze batch writers (Phase 4).

Exactly ONE batched Delta MERGE transaction per logical run per table - never
row-by-row writes, never multiple small transactions during a healthy run:

  persist_bronze_versions : insert-only MERGE into bronze.adzuna_jobs keyed
      (run_id, payload_hash) - replays and recovery find existing versions and skip
      (idempotent persistence; BR-DQ-04).
  update_latest_hash      : recency-guarded MERGE into bronze.latest_payload_hash.
      UNCHANGED postings are never fed to the MERGE (healthy helper rows are not
      rewritten); the guard compares
      (ingested_at, observation_order, run_id), even for equal payload hashes.
  record_observations     : ONE batched MERGE into
      metadata.posting_observations keyed (run_id, posting_key) - equal-hash recovery may repair status
      and logical timestamp, never replace a different observation.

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

from data_platform.bronze.timeline import events_at, expected_status, references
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


def _helper_update_guard() -> str:
    """Compare scalar fields in canonical order with nulls below known values."""
    # Only an exact position tie can fall through to hash repair.
    guard = "NOT (src.latest_payload_hash <=> tgt.latest_payload_hash)"
    for field in ("latest_bronze_run_id", "latest_observation_order", "latest_ingested_at"):
        src, tgt = f"src.{field}", f"tgt.{field}"
        newer = f"({src} IS NOT NULL AND ({tgt} IS NULL OR {src} > {tgt}))"
        guard = f"({newer} OR (({src} <=> {tgt}) AND {guard}))"
    return guard


def merge_helper(view: str, *, rebuild=False):
    """All paths consume the same columns. Only rebuild may rewind or remove orphans."""
    guard = "true" if rebuild else _helper_update_guard()
    delete = "WHEN NOT MATCHED BY SOURCE THEN DELETE" if rebuild else ""
    _spark().sql(
        f"MERGE INTO {helper_table()} AS tgt USING {view} AS src "
        f"ON tgt.posting_key = src.posting_key "
        f"WHEN MATCHED AND {guard} THEN UPDATE SET "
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
        f"  src.latest_observation_order, current_timestamp()) {delete}"
    )


def update_latest_hash(classified_df, run_id: str, source: str, ingested_at) -> dict:
    """Feed only durable NEW/CHANGED versions. Leave healthy UNCHANGED rows alone."""
    src = classified_df.filter("classification IN ('NEW','CHANGED')").select(
        "posting_key", "country_code", "source_job_id", F.lit(source).alias("source"),
        F.col("payload_hash").alias("latest_payload_hash"),
        F.lit(run_id).alias("latest_bronze_run_id"),
        F.to_timestamp(F.lit(_ts(ingested_at))).alias("latest_ingested_at"),
        F.col("observation_order").alias("latest_observation_order"))
    fed = src.count()
    src.createOrReplaceTempView("jl_helper_src")
    merge_helper("jl_helper_src")
    current_for_run = _count(helper_table(), f"latest_bronze_run_id = '{_esc(run_id)}'")
    return {"fed": fed, "current_for_run": current_for_run}


def verify_replay_observations(winners, run_id: str):
    """Refuse to write versions if replay disagrees with an existing observation."""
    recorded = _spark().sql(
        f"SELECT posting_key, observed_payload_hash, observation_order AS recorded_order "
        f"FROM {md.table('metadata', 'posting_observations')} WHERE run_id = '{_esc(run_id)}'")
    replayed = winners.select("posting_key", "payload_hash", "observation_order")
    conflicts = recorded.join(replayed, "posting_key", "left").where(
        "payload_hash IS NULL OR NOT (observed_payload_hash <=> payload_hash) "
        "OR (recorded_order IS NOT NULL AND NOT (recorded_order <=> observation_order))")
    if not conflicts.isEmpty():
        raise ValueError("Replay disagrees with a durable Bronze observation")


def record_observations(classified_df, run_id: str, source: str, observed_at) -> dict:
    """Verify the exact durable version or predecessor before recording an event."""
    t = md.table("metadata", "posting_observations")
    history = references(_spark(), events_at(classified_df, run_id, observed_at))
    final = (classified_df.select("posting_key", "payload_hash", "request_id", "observation_order")
             .join(history, "posting_key")
             .select(F.lit(run_id).alias("run_id"), "posting_key",
                     expected_status().alias("observation_status"), "payload_hash", "request_id",
                     "observation_order"))
    totals = final.agg(F.count("*").alias("total"), F.count("observation_status").alias("valid")).first()
    total = totals.total
    if total != totals.valid:
        raise ValueError("Observation does not reference its applicable Bronze version")
    final.createOrReplaceTempView("jl_obs_src")
    _spark().sql(
        f"MERGE INTO {t} AS tgt USING jl_obs_src AS src "
        f"ON tgt.run_id = src.run_id AND tgt.posting_key = src.posting_key "
        f"WHEN MATCHED AND tgt.observed_payload_hash = src.payload_hash "
        f"  AND (tgt.observation_order IS NULL OR tgt.observation_order = src.observation_order) "
        f"  AND (tgt.observation_order IS NULL OR tgt.observation_status <> src.observation_status "
        f"       OR tgt.observed_at <> timestamp('{_ts(observed_at)}')) "
        f"THEN UPDATE SET observation_status = src.observation_status, "
        f"  observed_at = timestamp('{_ts(observed_at)}'), observation_order = src.observation_order "
        f"WHEN NOT MATCHED THEN INSERT (run_id, posting_key, source_id, observed_at, "
        f"  observed_payload_hash, observation_status, request_id, created_at, observation_order) VALUES "
        f"('{_esc(run_id)}', src.posting_key, '{_esc(source)}', "
        f"  timestamp('{_ts(observed_at)}'), src.payload_hash, src.observation_status, "
        f"  src.request_id, current_timestamp(), src.observation_order)"
    )
    recorded = _count(t, f"run_id = '{_esc(run_id)}'")
    return {"observed": total, "recorded": recorded}


_REJECTION_REASONS = {"NOT_AN_OBJECT": "UNSUPPORTED_PAYLOAD_STRUCTURE",
                      "MISSING_SOURCE_IDENTITY": "MISSING_SOURCE_ID"}


def persist_rejections(rejected, run_id: str, source: str, ingested_at):
    """Insert pre-Bronze evidence only. Fail before checkpoint on any missing evidence.

    The run-local position distinguishes identical rejects. Payload previews,
    request parameters and fabricated Bronze references must never reach this table.
    """
    if not rejected:
        return
    table = md.table("quarantine", "rejected_postings")
    rows = [(f"{run_id}#{r['payload_hash']}#{r['observation_order']}", run_id, source,
             r["payload_hash"], _REJECTION_REASONS[r["reason"]]) for r in rejected]
    expected = _spark().createDataFrame(
        rows, "rejection_id string, run_id string, source string, bronze_payload_hash string, "
              "rejection_reason string")
    expected.createOrReplaceTempView("jl_bronze_rejects")
    _spark().sql(f"""
        MERGE INTO {table} AS tgt USING jl_bronze_rejects AS src
        ON tgt.rejection_id = src.rejection_id
        WHEN NOT MATCHED THEN INSERT (
            rejection_id, run_id, source, posting_key, source_job_id,
            bronze_payload_hash, bronze_reference, rejection_reason, failed_rule_ids,
            transformation_version, rejected_at, resolution_status, resolved_at
        ) VALUES (
            src.rejection_id, src.run_id, src.source, NULL, NULL,
            src.bronze_payload_hash, NULL, src.rejection_reason, array('BR-DQ-02'),
            1, timestamp('{_ts(ingested_at)}'), 'UNRESOLVED', NULL
        )
    """)
    stored = _spark().sql(f"""
        SELECT rejection_id, run_id, source, bronze_payload_hash, rejection_reason
        FROM {table}
        WHERE run_id = '{_esc(run_id)}' AND bronze_reference IS NULL
          AND posting_key IS NULL AND source_job_id IS NULL
          AND array_contains(failed_rule_ids, 'BR-DQ-02')
    """)
    if stored.count() != len(rows) or not expected.exceptAll(stored).isEmpty():
        raise RuntimeError("Bronze rejection evidence did not reconcile")
