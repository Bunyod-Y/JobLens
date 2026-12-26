"""JobLens incremental change detection (Phase 4): NEW / CHANGED / UNCHANGED.

Pipeline:
  1. extract_batch: classify raw response records into
       eligible   - records with a usable source identity (payload.id present,
                   nonblank string or integer, never boolean)
       rejected    - records missing identity (BR-DQ-02 evidence; NEVER silently
                   discarded: counted, hashed for evidence, excluded from Bronze)
  2. build_incoming_df: eligible records -> bounded Spark DataFrame with explicit
     schema (posting_key, source_job_id, payload JSON, canonical payload_hash,
     observation_order, request_id).
  3. resolve_conflicts: deterministic within-run deduplication. When the source
     provides no trustworthy update timestamp, the POLICY is:
       winner = highest observation_order (the source's last word in the response
                stream); ties broken by lexicographically greatest payload_hash
                (fully deterministic - never Spark row order).
       A posting seen with >1 distinct payload_hash in one run is a CONFLICT: it is
       resolved by that policy and FLAGGED (DQ WARNING, BR-09). The flag never
       silently disappears; if a conflict could not be resolved deterministically
       it would block checkpoint advancement (none exists under this policy).
     This also absorbs: identical duplicates within a page (BR-07), across pages
     (BR-08), reordered source records and replayed requests (hash equality is
     order-independent).
  4. classify: left join winners against bronze.latest_payload_hash on posting_key:
       no helper row        -> NEW
       hash equal           -> UNCHANGED (no Bronze rewrite, no helper rewrite)
       hash differs         -> CHANGED
     Recovery compares the page-bounded winners with the strict predecessor
     in authoritative Bronze history instead of the current helper.
"""

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from data_platform.bronze.timeline import events_at, references
from data_platform.bronze.payload_hash import payload_hash, original_json


def derive_posting_key(source_id: str, country_code: str, source_job_id: str) -> str:
    """posting_key = source:country:source_job_id (blueprint business identity)."""
    return f"{source_id}:{country_code}:{source_job_id}"


def extract_batch(raw_records, source_id: str, country_code: str, request_id: str,
                  observation_order_start: int, context_base: dict = None):
    """Split response records into eligible/rejected and compute hashes.

    observation_order is assigned by source position: start + index (zero-based within
    the response stream of the run), making ordering deterministic and replay-stable.
    context_base carries the request-level safe context (scope_id, role_alias, page,
    page_size, lookback_days); the per-record request_context additionally embeds
    request_id, country_code and observation_order. NEVER credentials or URLs.
    Returns (eligible_rows, rejected_rows) as plain dicts.
    """
    context_base = dict(context_base or {})
    eligible, rejected = [], []
    for idx, rec in enumerate(raw_records):
        order = observation_order_start + idx
        if not isinstance(rec, dict):
            rejected.append({"reason": "NOT_AN_OBJECT", "observation_order": order,
                             "payload_hash": payload_hash(rec)})
            continue
        raw_id = rec.get("id")
        # Validate before coercion: bool subclasses int, and text IDs are opaque.
        # Strip only for the blank check. Keep leading zeros and original spelling.
        if not (type(raw_id) is int or (isinstance(raw_id, str) and raw_id.strip())):
            rejected.append({"reason": "MISSING_SOURCE_IDENTITY", "observation_order": order,
                             "payload_hash": payload_hash(rec)})
            continue
        source_job_id = str(raw_id)
        context = dict(context_base)
        context.update({"request_id": request_id, "country_code": country_code,
                        "observation_order": order})
        eligible.append({
            "posting_key": derive_posting_key(source_id, country_code, source_job_id),
            "country_code": country_code,
            "source_job_id": source_job_id,
            "payload": rec,
            "payload_json": original_json(rec),
            "context_json": original_json(context),
            "payload_hash": payload_hash(rec),
            "observation_order": order,
            "request_id": request_id,
        })
    return eligible, rejected


_INCOMING_SCHEMA = StructType([
    StructField("posting_key", StringType(), False),
    StructField("country_code", StringType(), False),
    StructField("source_job_id", StringType(), False),
    StructField("payload_json", StringType(), False),
    StructField("context_json", StringType(), False),
    StructField("payload_hash", StringType(), False),
    StructField("observation_order", IntegerType(), False),
    StructField("request_id", StringType(), False),
])


def build_incoming_df(eligible_rows, spark: SparkSession = None) -> DataFrame:
    """Explicit-schema DataFrame from eligible record dicts (no inferSchema ambiguity)."""
    spark = spark or SparkSession.getActiveSession()
    rows = [(r["posting_key"], r["country_code"], r["source_job_id"], r["payload_json"],
             r["context_json"], r["payload_hash"], int(r["observation_order"]), r["request_id"])
            for r in eligible_rows]
    return spark.createDataFrame(rows, schema=_INCOMING_SCHEMA)


def resolve_conflicts(incoming_df: DataFrame):
    """Deterministic within-run winner per posting_key + conflict flags.

    Returns (winners_df, conflicts_df) where conflicts_df has one row per posting_key
    that arrived with more than one distinct payload_hash in this run.
    """
    marked = incoming_df.withColumn(
        "rn", F.row_number().over(
            Window.partitionBy("posting_key")
                  .orderBy(F.col("observation_order").desc(), F.col("payload_hash").desc())))
    winners = (marked.filter("rn = 1").drop("rn"))
    conflicts = (marked.groupBy("posting_key")
                        .agg(F.countDistinct("payload_hash").alias("distinct_versions"))
                        .filter("distinct_versions > 1"))
    return winners, conflicts


def classify(winners_df: DataFrame, helper_table: str, *, run_id=None, ingested_at=None):
    """Use the helper for fresh runs, or the strict predecessor for historical replay."""
    spark = SparkSession.getActiveSession()
    if run_id is None and ingested_at is None:
        helper = spark.table(helper_table).select("posting_key", "latest_payload_hash")
        joined = winners_df.join(helper, "posting_key", "left")
    else:
        if run_id is None or ingested_at is None:
            raise ValueError("Recovery requires the original run id and timestamp")
        history = references(spark, events_at(winners_df, run_id, ingested_at))
        joined = winners_df.join(history, "posting_key").withColumnRenamed(
            "previous_hash", "latest_payload_hash")
        # A changed response cannot overwrite or append to this run's existing version.
        if not joined.filter("invalid_lineage OR own_hash <> payload_hash").isEmpty():
            raise ValueError("Recovery conflicts with durable Bronze lineage")
    return joined.withColumn(
        "classification",
        F.when(F.col("latest_payload_hash").isNull(), "NEW")
         .when(F.col("latest_payload_hash") == F.col("payload_hash"), "UNCHANGED")
         .otherwise("CHANGED"))
