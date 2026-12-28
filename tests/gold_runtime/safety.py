"""Serverless test gates and Delta evidence. No automatic provisioning."""
from hashlib import sha256
from pathlib import Path
import re
from uuid import uuid4

from data_platform.gold import gold_service as svc, inputs, ownership, writer
from data_platform.gold.inputs import require, table

FILES = {'15_gold_test_twins.sql': '6a5ce5b38c85424732c3aa914b1e4266a28e2fc29e199976ae9b6241281722a8', '16_gold_test_ownership.sql': 'cb2d9a15c042f6be206b134c6902e8ddb4fc290d045cd9ac0c67d77f306fb75e'}
ROOT = Path(__file__).resolve().parents[2] / "data_platform/setup"
GOLD = tuple(writer.KEYS)
META = ("gold_build_inputs", "gold_writer_guard", "pipeline_runs",
        "snapshot_registry", "data_quality_results")


def verified_sql(root=ROOT):
    statements = []
    for path, digest in FILES.items():
        text = (root / path).read_text(encoding="utf8")
        require(sha256(text.encode()).hexdigest() == digest, "Unreviewed migration")
        sql = re.sub(r"(?m)^--.*$", "", text)
        statements.extend(s.strip() for s in sql.split(";") if s.strip())
    names = ["joblens.test.gold_" + n for n in GOLD] + [
        "joblens.test.metadata_gold_build_inputs", "joblens.test.metadata_gold_writer_guard"]
    require(len(statements) == len(names) and all(
        sql.startswith("CREATE TABLE IF NOT EXISTS " + name + " ") or
        sql.startswith("CREATE TABLE IF NOT EXISTS " + name + "\n")
        for name, sql in zip(names, statements)), "Unexpected test DDL")
    return dict(zip(names, statements))


def stamp(spark, name):
    detail = spark.sql(f"DESCRIBE DETAIL {name}").first()
    require(detail.format == "delta" and detail.id, "Expected Delta table")
    return (detail.id, spark.sql(f"DESCRIBE HISTORY {name} LIMIT 1").first().version)


def test_versions(spark):
    inputs.isolated()
    names = [table("gold", n) for n in GOLD] + [table("metadata", n) for n in META]
    return {name: stamp(spark, name) for name in names}


OPERATIONAL = (
    "joblens.bronze.adzuna_jobs", "joblens.bronze.latest_payload_hash",
    "joblens.silver.job_postings", "joblens.silver.job_postings_history",
    "joblens.silver.job_skills", "joblens.quarantine.rejected_postings",
    "joblens.metadata.pipeline_runs", "joblens.metadata.query_manifests",
    "joblens.metadata.checkpoints", "joblens.metadata.posting_observations",
    "joblens.metadata.data_quality_results", "joblens.metadata.snapshot_registry",
)


def audit(start_us, end_us):
    """Read only bounded Unity Catalog event metadata. Never assume full visibility."""
    spark = svc._session()
    require(type(start_us) is int and type(end_us) is int and 0 < start_us < end_us,
            "Invalid audit interval")
    try:
        rows = spark.sql("""
            SELECT event_time, action_name, request_id
            FROM system.access.audit
            WHERE event_date BETWEEN to_date(timestamp_micros(:lo)) AND to_date(timestamp_micros(:hi))
              AND event_time BETWEEN timestamp_micros(:lo) AND timestamp_micros(:hi)
              AND lower(action_name) RLIKE '(create|replace|drop|delete|update|rename).*table'
              AND (lower(to_json(request_params)) LIKE '%joblens%' OR request_params IS NULL)
            ORDER BY event_time LIMIT 501
        """, args={"lo": start_us, "hi": end_us}).collect()
    except Exception as exc:
        return dict(status="UNAVAILABLE", error=type(exc).__name__, start=start_us, end=end_us)
    return dict(status="TRUNCATED" if len(rows) > 500 else "REVIEW_REQUIRED",
                events=[[str(r.event_time), r.action_name, r.request_id] for r in rows],
                start=start_us, end=end_us)


def production(visibility_evidence):
    """Read-only catalog, Delta identities, commit versions and exact counts."""
    spark = svc._session()
    require(isinstance(visibility_evidence, str) and visibility_evidence.strip(),
            "Full production inventory visibility must be independently attested")
    rows = spark.sql("""SELECT table_schema, table_name FROM joblens.information_schema.tables
                         WHERE table_schema IN ('bronze','silver','gold','metadata','quarantine')
                         ORDER BY table_schema, table_name LIMIT 1001""").collect()
    require(len(rows) < 1001, "Inventory bound exceeded")
    names = {f"joblens.{r.table_schema}.{r.table_name}" for r in rows}
    require(set(OPERATIONAL) <= names, "Missing operational table or visibility")
    expected = list(OPERATIONAL) + ["joblens.gold." + key for key in GOLD] + [
        "joblens.metadata.gold_build_inputs", "joblens.metadata.gold_writer_guard"]
    targets = {}
    for name in expected:
        if name not in names:
            targets[name] = "ABSENT"
            continue
        identity, version = stamp(spark, name)
        count = spark.table(name).count()
        require(count == 0, f"Nonempty production target {name}: {count}")
        targets[name] = dict(identity=identity, version=version, rows=count)
    return dict(visibility=visibility_evidence, inventory=sorted(names), targets=targets)


def confirm_production(before):
    current = production(before["visibility"])
    require(current == before, "GL-44 production inventory or monitored Delta versions changed")
    return current


def provision(before):
    spark = svc._session()
    sql = verified_sql()
    confirm_production(before)
    try:
        for name, statement in sql.items():
            spark.sql(statement).collect()
            if name.endswith("_guard"):
                target, _ = ownership._target(spark)
                require(target == name and ownership._read(spark, target).owner is None,
                        "Guard in use")
            else:
                fields = statement.split("(", 1)[1].rsplit(")", 1)[0].strip().splitlines()
                expected = [(f.split()[0], f.split()[1].rstrip(",").lower(), "NOT NULL" not in f)
                            for f in fields]
                actual = [(f.name, f.dataType.simpleString(), f.nullable)
                          for f in spark.table(name).schema.fields]
                require(actual == expected, f"Schema mismatch {name}")
        return test_versions(spark)
    finally:
        confirm_production(before)


def _disposable(spark, select_sql):
    """Internal fixture helper. No user-supplied SQL or existing target names."""
    inputs.isolated()
    name = "joblens.test.gold6h_" + uuid4().hex
    spark.sql(f"CREATE TABLE {name} USING DELTA AS {select_sql}").collect()
    return name


def fresh(spark, rid, spec):
    spec = spec.bind(rid)
    require(spec.dictionary_version == 1 and spec.country_code == "GB"
            and spec.role_id == "data_engineer", "Pilot only")
    from datetime import date
    require((date.fromisoformat(spec.period_end) - date.fromisoformat(spec.period_start)).days <= 31
            and spec.planned_pages is not None and spec.planned_pages <= 20
            and spec.source_reported_total is not None and spec.source_reported_total <= 500,
            "Outside mock acceptance limits")
    from pyspark.sql import functions as F
    inputs.live_grants(spark, spec)
    frames = {k: spark.table(n) for k, n in inputs.dependencies().items()}
    prefix = f"{spec.source_id}:{spec.country_code}:"
    for key, cap in (("job_postings", 500), ("job_skills", 5000),
                     ("job_postings_history", 5000), ("posting_observations", 5000)):
        rows = frames[key].where(F.col("posting_key").startswith(prefix))
        require(rows.limit(cap + 1).count() <= cap, f"Pilot bound exceeded for {key}")
    manifests = frames["query_manifests"].where(F.col("run_id") == spec.bronze_run_id)
    require(manifests.limit(21).count() <= 20, "Too many manifest rows")
    inputs.upstream(frames, spec)
    for name in ("pipeline_runs", "snapshot_registry", "gold_build_inputs"):
        require(not spark.table(table("metadata", name)).where(
            (F.col("run_id") == rid) | (F.col("snapshot_id") == spec.snapshot_id)).take(1),
            "Run ID already used")
    for name in GOLD:
        require(not spark.table(table("gold", name)).where(
            F.col("snapshot_id") == spec.snapshot_id).take(1), "Existing snapshot rows")
    return spec
