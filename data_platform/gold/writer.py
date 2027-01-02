"""Snapshot-scoped Delta writes. A single Gold writer owns the test build."""
from dataclasses import asdict
from hashlib import sha256
import json
from data_platform.config import settings
from data_platform.shared.permissions import epoch_micros
from uuid import uuid4

from pyspark.sql import functions as F

from .context import BuildSpec, snapshot_id
from . import ownership
from .inputs import RIGHTS, dependencies, isolated, require, table

KEYS = {
    "job_explorer": ("posting_key",),
    "filter_options": ("facet", "value"),
    "homepage_metrics": ("scope_id",),
    "skill_demand": ("period_start", "period_end", "country_code", "role_id", "skill_id"),
    "market_trends": ("metric_date", "country_code", "role_id"),
    "salary_statistics": ("period_start", "period_end", "country_code", "role_id",
                          "salary_currency", "salary_period", "salary_is_predicted"),
    "source_coverage": ("source_id", "scope_id"),
}
POLICY = "mock-gold-1"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def inventory(run_id, spec, context):
    pins = context["pins"]
    names = dependencies()
    require(set(pins) == set(names) and all(type(v) is int and v >= 0 for v in pins.values()),
            "Incomplete Delta inventory")
    require(set(context["identities"]) == set(names) and all(context["identities"].values())
            and set(context["grants"]) == set(RIGHTS)
            and set(context["barrier"]) == {"reference_us", "silver_version", "bronze_end_us", "silver_end_us"},
            "Incomplete authorization or barrier context")
    body = canonical(dict(policy=POLICY, run=run_id, spec=asdict(spec), **context))
    digest = sha256(body.encode()).hexdigest()
    return [(spec.snapshot_id, run_id, k, "DELTA", names[k], pins[k], body, digest)
            for k in sorted(names)]


def merge(spark, run_id, frame, target, condition, actions):
    isolated()
    own = ("joblens.test.",) if settings.ENVIRONMENT == "test" else ("joblens.gold.", "joblens.metadata.")
    require(target.startswith(own), "Outside test" if settings.ENVIRONMENT == "test" else "Outside production")
    view = "jl_gold_" + uuid4().hex
    frame.createOrReplaceTempView(view)
    try:
        ownership.assert_owner(spark, run_id)
        spark.sql(f"MERGE INTO {target} AS t USING {view} AS s ON {condition} {actions}")
    finally:
        spark.catalog.dropTempView(view)


def input_frame(spark, run_id, spec, context):
    records = inventory(run_id, spec, context)
    # Only the dependency triple varies. Use native expressions for Spark Connect.
    deps = [F.struct(F.lit(row[2]).alias("input_key"), F.lit(row[4]).alias("table_name"),
                     F.lit(row[5]).cast("long").alias("delta_version")) for row in records]
    return spark.range(1).select(F.explode(F.array(*deps)).alias("dep")).select(
        F.lit(spec.snapshot_id).alias("snapshot_id"), F.lit(run_id).alias("run_id"),
        "dep.input_key", F.lit("DELTA").alias("input_type"), "dep.table_name", "dep.delta_version",
        F.lit(spec.cutoff).alias("as_of_at"), F.lit(records[0][6]).alias("context_json"),
        F.lit(records[0][7]).alias("inventory_sha256"), F.current_timestamp().alias("created_at"))


def save_inputs(spark, run_id, spec, context):
    frame = input_frame(spark, run_id, spec, context)
    merge(spark, run_id, frame, table("metadata", "gold_build_inputs"),
          "t.snapshot_id=s.snapshot_id AND t.input_key=s.input_key",
          "WHEN NOT MATCHED THEN INSERT *")


def restore_inputs(spark, run_id):
    sid = snapshot_id(run_id)
    rows = spark.table(table("metadata", "gold_build_inputs")).where(
        (F.col("run_id") == run_id) | (F.col("snapshot_id") == sid)).selectExpr(
            "snapshot_id", "run_id", "input_key", "input_type", "table_name", "delta_version",
            "context_json", "inventory_sha256", "unix_micros(as_of_at) AS cutoff"
        ).limit(len(dependencies()) + 1).collect()
    if not rows:
        return None
    body = json.loads(rows[0].context_json)
    spec = BuildSpec(**body["spec"]).bind(run_id)
    context = {key: body[key] for key in ("pins", "grants", "barrier", "identities")}
    expected = inventory(run_id, spec, context)
    require(sorted(tuple(r[:-1]) for r in rows) == expected and
            all(r.cutoff == epoch_micros(spec.cutoff) for r in rows),
            "Incomplete, corrupt or conflicting Gold build inputs")
    return spec, context


def write_snapshot(spark, run_id, name, frame):
    sid = snapshot_id(run_id)
    running = spark.table(table("metadata", "pipeline_runs")).where(
        (F.col("run_id") == run_id) & (F.col("snapshot_id") == sid)
        & (F.col("status") == "RUNNING") & (F.col("pipeline_name") == "gold_core"))
    require(running.count() == 1, "Immutable or unowned build")
    target = table("gold", name)
    require(not frame.where(~F.col("snapshot_id").eqNullSafe(F.lit(sid))).take(1), "Mixed snapshots")
    keys = ("snapshot_id",) + KEYS[name]
    condition = " AND ".join(f"t.{key}=s.{key}" for key in keys)
    merge(spark, run_id, frame, target, condition,
          "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT * "
          f"WHEN NOT MATCHED BY SOURCE AND t.snapshot_id='{sid}' THEN DELETE")
    return spark.table(target).where(F.col("snapshot_id") == sid).select(*frame.columns)
