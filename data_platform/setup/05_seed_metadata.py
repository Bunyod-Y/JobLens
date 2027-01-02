"""JobLens metadata seeding and DDL driver - INFRASTRUCTURE PROVISIONING (mode A).

Environment model (three modes, deliberately separated):
  A. Infrastructure provisioning (THIS SCRIPT): explicit targets, closed whitelist.
       run_ddl('production')            -> executes 04 SQL as-is (joblens.metadata.<table>)
       run_ddl('test')                  -> same statements, prefix rewritten to joblens.test.metadata_<table>
       seed_all('production'|'test')    -> inserts APPROVED SAFE configuration seeds only
  B. Runtime pipeline execution: shared.metadata_reader + permissions.py using
     config.settings.resolve_table_name() (test mode -> joblens.test.metadata_<table>).
     Runtime code NEVER uses this script.
  C. Isolated automated testing: tests/metadata/ writes simulated data ONLY into joblens.test.

Single source of truth: this script re-executes setup/04_create_metadata_tables.sql verbatim
to build the test tables (prefix substitution). No hand-maintained test DDL copy exists.

Idempotency contract (validated by META-04 / META-05 / META-23):
  * DDL: CREATE TABLE IF NOT EXISTS only - rerun is a no-op (constraints are inline).
  * Seeds: INSERT-ONLY MERGE on the business key. A rerun NEVER duplicates rows, updates
    values, resets operational counters, reactivates anything, or overrides manual states.
  * Seeds are restricted to SEEDABLE_TABLES; operational tables can never be seeded.

Safety: no credentials, keys, or credential-bearing URLs are ever written (META-13).

Run from a Spark-enabled context:
    python 05_seed_metadata.py --ddl production      # create the 12 production tables
    python 05_seed_metadata.py --ddl test            # create the 12 test tables
    python 05_seed_metadata.py --seed production     # seed production configuration
    python 05_seed_metadata.py --seed test           # seed test configuration
    python 05_seed_metadata.py --seed-and-validate test
When exec'd without argv (e.g. from a notebook cell / test harness), call the functions directly.
"""

import json
import re
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType, IntegerType, MapType, StringType, StructField, StructType, TimestampType,
)

HERE = Path(__file__).resolve().parent

# ---------------------------------------------------------------------------
# Constants and fixed seed timestamps (deterministic, UTC)
# ---------------------------------------------------------------------------

SEED_TABLES = (
    "source_config", "source_permissions", "country_config",
    "role_aliases", "skill_dictionary", "api_request_budget",
)
ALL_TABLES = SEED_TABLES + (
    "pipeline_runs", "query_manifests", "checkpoints", "posting_observations",
    "data_quality_results", "snapshot_registry",
)
PERMISSION_TYPES = (
    "API_ACCESS", "RAW_STORAGE", "HISTORICAL_RETENTION", "INTERNAL_TRANSFORMATION",
    "INTERNAL_ANALYTICS", "PUBLIC_LISTINGS", "PUBLIC_JSON_REDISTRIBUTION",
    "PUBLIC_AGGREGATES", "PUBLIC_SALARY_DATA", "PUBLIC_SKILL_ANALYTICS", "CDN_DISTRIBUTION",
)
SEED_TS = datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc)  # fixed, deterministic


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def target_table(name: str, target: str) -> str:
    """Resolve a seed/provisioning target explicitly (mode A). Closed whitelist."""
    if name not in ALL_TABLES:
        raise ValueError(f"Unknown metadata table: {name!r}")
    if name not in SEED_TABLES and __seed_guard__:  # pragma: no cover - defensive
        raise ValueError(f"Table {name!r} is operational and can NEVER be seeded")
    if target == "production":
        return f"joblens.metadata.{name}"
    if target == "test":
        return f"joblens.test.metadata_{name}"
    raise ValueError(f"Unknown target {target!r} - expected 'test' or 'production'")


__seed_guard__ = True


# ---------------------------------------------------------------------------
# DDL driver (production = file verbatim; test = prefix substitution)
# ---------------------------------------------------------------------------

def _split_statements(text: str) -> list:
    """Split a SQL script on ';' while respecting single-quoted strings.

    Quoted semicolons inside COMMENT strings are preserved (a naive split on ';'
    would break statements in half). SQL single-quote escaping ('') is honored.
    """
    statements, buf, in_string = [], [], False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if in_string:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":  # escaped quote
                    buf.append("'")
                    i += 2
                    continue
                in_string = False
        elif ch == "'":
            in_string = True
            buf.append(ch)
        elif ch == ";":
            statements.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
        i += 1
    if "".join(buf).strip():
        statements.append("".join(buf))
    return [s.strip() for s in statements if s.strip()]


def run_ddl(target: str) -> list:
    """Execute setup/04_create_metadata_tables.sql against the chosen target.

    Idempotent: CREATE TABLE IF NOT EXISTS + inline constraints; a rerun is a no-op.
    Returns the list of executed statements (for logging/evidence).
    """
    sql = (HERE / "04_create_metadata_tables.sql").read_text(encoding="utf-8")
    if target == "test":
        sql = sql.replace("joblens.metadata.", "joblens.test.metadata_")
    elif target != "production":
        raise ValueError(f"Unknown target {target!r}")
    # Drop full-line comments, then split quote-aware on ';'.
    body = "\n".join(ln for ln in sql.splitlines() if not ln.strip().startswith("--"))
    statements = _split_statements(body)
    executed = []
    for stmt in statements:
        try:
            _spark().sql(stmt)
            executed.append(stmt.split("(")[0].strip()[:90])
        except Exception as e:  # noqa: BLE001
            # Idempotency contract of the CONSTRAINTS SECTION: a constraint that
            # already exists is the desired end state, not an error.
            if "DELTA_CONSTRAINT_ALREADY_EXISTS" in str(e):
                executed.append("[exists] " + stmt.split("(")[0].strip()[:80])
                continue
            raise
    return executed


# ---------------------------------------------------------------------------
# Insert-only seed helper (the idempotency core)
# ---------------------------------------------------------------------------

def _seed(rows, schema, table_name: str, keys: tuple) -> dict:
    """Seed with a clean insert-only MERGE and report inserted/existing counts."""
    spark = _spark()
    df = spark.createDataFrame(rows, schema)
    view = f"seed_src_{table_name.split('.')[-1]}"
    df.createOrReplaceTempView(view)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    existing = spark.sql(
        f"SELECT COUNT(*) AS n FROM {table_name} t JOIN {view} s ON {cond}"
    ).first()["n"]
    if existing < df.count():
        spark.sql(
            f"MERGE INTO {table_name} AS t USING {view} AS s ON {cond} "
            f"WHEN NOT MATCHED THEN INSERT *"
        )
        inserted = df.count() - existing
    else:
        inserted = 0
    return {"table": table_name, "source_rows": df.count(), "already_present": existing,
            "inserted": inserted}


def _load_json(name: str) -> dict:
    return json.loads((HERE.parent / "config" / name).read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Seed 1 - source_config (Adzuna, disabled)
# ---------------------------------------------------------------------------

def _source_config_schema():
    return StructType([
        StructField("source_id", StringType(), False), StructField("source_name", StringType(), False),
        StructField("source_type", StringType(), False), StructField("adapter_name", StringType(), False),
        StructField("base_endpoint", StringType(), False), StructField("is_enabled", BooleanType(), False),
        StructField("default_page_size", IntegerType(), False), StructField("maximum_page_size", IntegerType(), False),
        StructField("default_lookback_days", IntegerType(), False), StructField("request_timeout_seconds", IntegerType(), False),
        StructField("configuration_version", IntegerType(), False), StructField("created_at", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])


def seed_source_config(target: str) -> dict:
    """Disabled Adzuna source. Activation requires permissions + budget independently."""
    row = ("adzuna", "Adzuna", "REST_API", "adzuna",
           "https://api.adzuna.com/v1",  # public base URL, NO credentials
           False, 50, 50, 7, 30, 1, SEED_TS, SEED_TS)
    return _seed([row], _source_config_schema(), target_table("source_config", target),
                 ("source_id",))


# ---------------------------------------------------------------------------
# Seed 2 - source_permissions (all 11 scopes PENDING, no fabricated evidence)
# ---------------------------------------------------------------------------

def _source_permissions_schema():
    return StructType([
        StructField("permission_id", StringType(), False), StructField("source_id", StringType(), False),
        StructField("permission_type", StringType(), False), StructField("permission_status", StringType(), False),
        StructField("effective_from", TimestampType(), False), StructField("effective_to", TimestampType(), True),
        StructField("retention_days", IntegerType(), True), StructField("attribution_required", BooleanType(), False),
        StructField("attribution_text", StringType(), True), StructField("attribution_url", StringType(), True),
        StructField("evidence_reference", StringType(), True), StructField("permission_version", IntegerType(), False),
        StructField("created_at", TimestampType(), False), StructField("updated_at", TimestampType(), False),
    ])


def seed_source_permissions(target: str) -> dict:
    """All eleven permission scopes seeded PENDING with NULL evidence_reference.

    Attribution is PRE-CONFIGURED for public-facing scopes (required once approved) but is
    inert while status is PENDING. Approval evidence must be added manually - never seeded.
    """
    rows = []
    for pt in PERMISSION_TYPES:
        public = pt.startswith("PUBLIC_") or pt == "CDN_DISTRIBUTION"
        rows.append((
            f"adzuna#{pt}#v1", "adzuna", pt, "PENDING", SEED_TS, None, None,
            public, "The Adzuna API" if public else None,
            "https://www.adzuna.com/" if public else None,
            None, 1, SEED_TS, SEED_TS,
        ))
    return _seed(rows, _source_permissions_schema(), target_table("source_permissions", target),
                 ("source_id", "permission_type", "permission_version"))


# ---------------------------------------------------------------------------
# Seed 3 - country_config (United Kingdom)
# ---------------------------------------------------------------------------

def _country_config_schema():
    return StructType([
        StructField("source_id", StringType(), False), StructField("country_code", StringType(), False),
        StructField("country_name", StringType(), False), StructField("source_country_code", StringType(), False),
        StructField("default_currency", StringType(), False), StructField("is_enabled", BooleanType(), False),
        StructField("created_at", TimestampType(), False), StructField("updated_at", TimestampType(), False),
    ])


def seed_country_config(target: str) -> dict:
    """UK scope enabled. This NEVER enables API calls - permissions/budgets gate that."""
    row = ("adzuna", "GB", "United Kingdom", "gb", "GBP", True, SEED_TS, SEED_TS)
    return _seed([row], _country_config_schema(), target_table("country_config", target),
                 ("source_id", "country_code"))


# ---------------------------------------------------------------------------
# Seeds 4+5 - versioned dictionaries from version-controlled JSON
# ---------------------------------------------------------------------------

def _role_aliases_schema():
    return StructType([
        StructField("role_id", StringType(), False), StructField("canonical_role_name", StringType(), False),
        StructField("alias", StringType(), False), StructField("normalized_alias", StringType(), False),
        StructField("match_type", StringType(), False), StructField("matching_priority", IntegerType(), False),
        StructField("is_search_term", BooleanType(), False), StructField("is_enabled", BooleanType(), False),
        StructField("dictionary_version", IntegerType(), False), StructField("effective_from", TimestampType(), False),
        StructField("effective_to", TimestampType(), True), StructField("created_at", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])


def seed_role_aliases(target: str) -> dict:
    data = _load_json("role_aliases.json")
    rows = []
    for role in data["roles"]:
        for a in role["aliases"]:
            rows.append((
                role["role_id"], role["canonical_role_name"], a["alias"],
                a["alias"].strip().lower(), a.get("match_type", "EXACT"),
                a.get("matching_priority", 1), bool(a.get("is_search_term", False)),
                True, data["dictionary_version"], SEED_TS, None, SEED_TS, SEED_TS,
            ))
    return _seed(rows, _role_aliases_schema(), target_table("role_aliases", target),
                 ("dictionary_version", "normalized_alias"))


def _skill_dictionary_schema():
    return StructType([
        StructField("skill_id", StringType(), False), StructField("canonical_skill_name", StringType(), False),
        StructField("skill_category", StringType(), False), StructField("alias", StringType(), False),
        StructField("normalized_alias", StringType(), False), StructField("match_type", StringType(), False),
        StructField("matching_priority", IntegerType(), False), StructField("dictionary_version", IntegerType(), False),
        StructField("is_enabled", BooleanType(), False), StructField("effective_from", TimestampType(), False),
        StructField("effective_to", TimestampType(), True), StructField("created_at", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
    ])


def seed_skill_dictionary(target: str) -> dict:
    data = _load_json("skill_dictionary.json")
    rows = []
    for skill in data["skills"]:
        for alias in skill["aliases"]:
            rows.append((
                skill["skill_id"], skill["canonical_skill_name"], skill["skill_category"],
                alias, alias.strip().lower(), "EXACT",
                len(alias.split()),  # longest-match-first tie-breaker: word count
                data["dictionary_version"], True, SEED_TS, None, SEED_TS, SEED_TS,
            ))
    return _seed(rows, _skill_dictionary_schema(), target_table("skill_dictionary", target),
                 ("dictionary_version", "normalized_alias"))


# ---------------------------------------------------------------------------
# Seed 6 - api_request_budget (disabled, unknown limits, zero test calls)
# ---------------------------------------------------------------------------

def _api_request_budget_schema():
    return StructType([
        StructField("budget_id", StringType(), False), StructField("source_id", StringType(), False),
        StructField("budget_identity", StringType(), False), StructField("budget_window", StringType(), False),
        StructField("window_start", TimestampType(), True), StructField("window_end", TimestampType(), True),
        StructField("request_limit", IntegerType(), True), StructField("reserved_requests", IntegerType(), False),
        StructField("consumed_requests", IntegerType(), False), StructField("approved_test_calls_remaining", IntegerType(), False),
        StructField("is_enabled", BooleanType(), False), StructField("created_at", TimestampType(), False),
        StructField("updated_at", TimestampType(), False),
        StructField("attempt_states", MapType(StringType(), StringType()), True),
    ])


def seed_api_request_budget(target: str) -> dict:
    """Disabled budget with UNKNOWN request_limit (NULL) - unknown limits BLOCK requests.

    Adzuna's published per-account limits are not documented for this account, so the
    limit stays NULL until confirmed; the evaluator fail-closes. consumed/reserved are
    seeded at 0 and NEVER reset by reseeding. approved_test_calls_remaining = 0: no live
    test calls are authorized. budget_identity marks the shared credential account;
    cross-project accounting is a documented unresolved limitation (SkillSignal not modified).
    """
    row = ("adzuna#adzuna-shared-account#DAILY", "adzuna", "adzuna-shared-account",
           "DAILY", None, None, None, 0, 0, 0, False, SEED_TS, SEED_TS, None)
    return _seed([row], _api_request_budget_schema(), target_table("api_request_budget", target),
                 ("source_id", "budget_identity", "budget_window"))


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def seed_all(target: str) -> dict:
    """Seed all APPROVED safe configuration records into the chosen target."""
    if target not in ("test", "production"):
        raise ValueError(f"Unknown target {target!r}")
    report = {}
    for fn in (seed_source_config, seed_source_permissions, seed_country_config,
               seed_role_aliases, seed_skill_dictionary, seed_api_request_budget):
        report[fn.__name__] = fn(target)
    return report


def _count(table_name: str) -> int:
    return _spark().sql(f"SELECT COUNT(*) AS n FROM {table_name}").first()["n"]


def validate_seeded_state(target: str) -> dict:
    """Post-seed safety snapshot: config counts + operational-table emptiness."""
    t = lambda name: target_table(name, target)  # noqa: E731
    return {
        "counts": {name: _count(t(name)) for name in ALL_TABLES},
        "operational_tables_empty": all(_count(t(n)) == 0 for n in ALL_TABLES if n not in SEED_TABLES),
    }


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser(description="JobLens metadata provisioning driver")
    p.add_argument("--ddl", choices=["test", "production"])
    p.add_argument("--seed", choices=["test", "production"])
    p.add_argument("--seed-and-validate", dest="seed_validate", choices=["test", "production"])
    args = p.parse_args()
    if args.ddl:
        print(f"DDL target={args.ddl}: created/verified tables: {len(run_ddl(args.ddl))} statements")
    if args.seed:
        print(f"Seed target={args.seed}: {seed_all(args.seed)}")
    if args.seed_validate:
        print(f"Seed target={args.seed_validate}: {seed_all(args.seed_validate)}")
        print(f"Validation: {validate_seeded_state(args.seed_validate)}")
