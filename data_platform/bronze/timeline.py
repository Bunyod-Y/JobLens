"""Read-time Bronze keys and the cross-run ordering shared with Silver."""

from pyspark.sql import Window, functions as F

from data_platform.shared import metadata_reader as md


def versions(spark):
    return spark.sql(f"""
        SELECT run_id, source, ingested_at, payload_hash,
               concat(source, ':', country_code, ':', source_job_id) AS posting_key,
               country_code, source_job_id, observation_order
        FROM (
          SELECT run_id, source, ingested_at, payload_hash,
                 variant_get(request_context, '$.country_code', 'string') AS country_code,
                 variant_get(payload, '$.id', 'string') AS source_job_id,
                 variant_get(request_context, '$.observation_order', 'int') AS observation_order
          FROM {md.table('bronze', 'adzuna_jobs')}
        ) v
    """)


def position(alias, *, helper=False):
    """Lexicographic SQL key. Within-run duplicates were resolved before storage."""
    fields = (("latest_ingested_at", "latest_observation_order", "latest_bronze_run_id")
              if helper else ("ingested_at", "observation_order", "run_id"))
    return "struct(" + ", ".join(f"{alias}.{name}" for name in fields) + ")"


def events_at(rows, run_id, ingested_at):
    """Make the same timestamp expression as the persisted Bronze envelope."""
    return rows.select("posting_key", "observation_order", F.lit(run_id).alias("run_id"),
                       F.to_timestamp(F.lit(ingested_at.strftime("%Y-%m-%d %H:%M:%S.%f")))
                       .alias("ingested_at"))


def references(spark, events):
    """One event per posting. Find its own version and the strict predecessor.

    Legacy observations may lack an order. A same-run Bronze version can
    supply it. Exact timestamp ties with insufficient position evidence fail
    closed.
    """
    history = versions(spark).alias("v")
    joined = events.alias("e").join(history, "posting_key", "left")
    same = F.col("v.run_id") == F.col("e.run_id")
    same_time = F.col("v.ingested_at") == F.col("e.ingested_at")
    order = F.col("e.observation_order")
    if events.schema["observation_order"].nullable:
        order = F.coalesce(order, F.max(F.when(same, F.col("v.observation_order")))
                           .over(Window.partitionBy("posting_key")))
    joined = joined.withColumn("event_order", order)
    event = F.struct(F.col("e.ingested_at"), F.col("event_order").alias("observation_order"),
                     F.col("e.run_id"))
    version = F.expr(position("v"))
    earlier = (~same) & (version < event)
    invalid = ((same & (~same_time | (F.col("v.observation_order") != F.col("event_order"))))
               | (same_time & (F.col("event_order").isNull()
                               | F.col("v.observation_order").isNull())))
    return (joined.groupBy("posting_key").agg(
        F.max(F.when(earlier, F.struct(version.alias("pos"), F.col("v.payload_hash"))))
         .alias("previous"),
        F.max(F.when(same, F.col("v.payload_hash"))).alias("own_hash"),
        F.count(F.when(same, 1)).alias("own_count"),
        F.count(F.when(invalid, 1)).alias("invalid_count"))
        .select("posting_key", F.col("previous.payload_hash").alias("previous_hash"),
                "own_hash", ((F.col("own_count") > 1) | (F.col("invalid_count") > 0))
                .alias("invalid_lineage")))


def expected_status():
    """An event is admissible only if its hash matches the applicable version."""
    return (F.when(F.col("invalid_lineage"), F.lit(None))
            .when(F.col("own_hash") == F.col("payload_hash"),
                  F.when(F.col("previous_hash").isNull(), "NEW").otherwise("CHANGED"))
            .when(F.col("own_hash").isNull() & (F.col("previous_hash") == F.col("payload_hash")),
                  "UNCHANGED"))
