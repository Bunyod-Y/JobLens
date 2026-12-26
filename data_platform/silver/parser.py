"""JobLens Silver parsing (Phase 5): Bronze VARIANT payloads -> typed records.

TOLERANCE POLICY: parsing never crashes on malformed payloads. Every field is
extracted with type-tolerant expressions (variant_get + try_cast); a wrong-typed
or absent field becomes NULL and is handled by validation / quarantine
DOWNSTREAM - never altered or dropped here. A Bronze payload that is not a
JSON object (is_object = false) is flagged UNSUPPORTED_PAYLOAD_STRUCTURE by the
service and routed to quarantine.

EXPLICIT SCHEMA: extraction is fully typed (no inferSchema); parsed records
keep Bronze lineage (run_id, payload_hash, observation_order, ingested_at,
request_id) so every derived Silver fact is traceable to its raw version.

Grain: one parsed row per persisted Bronze version (run_id, payload_hash) -
the Phase 4 within-run winner stream. posting_key is derived AT READ TIME
(source:country:source_job_id), exactly like the Bronze writers do.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from data_platform.shared import metadata_reader as md


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


# Country evidence: request_context.country_code is the request-level validated
# country (set by extract_batch at Bronze time); the payload's location.country
# is only a defensive fallback for pre-contract rows.
_COUNTRY_EXPR = (
    "coalesce(upper(variant_get(request_context, '$.country_code', 'string')), "
    "upper(variant_get(payload, '$.location.country', 'string'))) AS country_code")


def bronze_events(source_id: str, country_code: str = None,
                  posting_keys_df: DataFrame = None) -> DataFrame:
    """Bronze event stream for a source, with posting_key derived at read time.

    Optionally scoped to one country and/or to a set of posting_keys (a small
    DataFrame with a posting_key column) for the per-key authoritative rebuild.
    Country scoping of the SOURCE LIST is optional: history rebuild for an
    affected key reads ALL of its events regardless of window.
    """
    where = [f"source = '{source_id}'"]
    if country_code:
        where.append(f"upper(variant_get(request_context, '$.country_code', 'string')) "
                     f"= '{country_code.upper()}'")
    df = _spark().sql(
        f"SELECT run_id, source, ingested_at, "
        f"try_cast(variant_get(request_context, '$.observation_order', 'string') "
        f"  AS INT) AS observation_order, "
        f"variant_get(request_context, '$.request_id', 'string') AS request_id, "
        f"{_COUNTRY_EXPR}, "
        f"payload_hash, payload, "
        f"concat(source, ':', coalesce(upper(variant_get(request_context, "
        f"  '$.country_code', 'string')), "
        f"  upper(variant_get(payload, '$.location.country', 'string'))), ':', "
        f"variant_get(payload, '$.id', 'string')) AS posting_key "
        f"FROM {md.table('bronze', 'adzuna_jobs')} WHERE " + " AND ".join(where))
    if posting_keys_df is not None:
        keys = posting_keys_df.select("posting_key").distinct()
        df = df.join(F.broadcast(keys), "posting_key", "leftsemi")
    return df


def new_bronze_run_ids(source_id: str, since, overlap_seconds: int = 0) -> DataFrame:
    """Distinct Bronze run_ids with events ingested after the Silver watermark.

    `since` is the stored Silver checkpoint watermark (naive UTC datetime or a
    SQL timestamp literal string); None means 'everything is new' (first run).
    The overlap window deliberately re-includes recent runs: late-arriving
    events are picked up by the idempotent, per-key authoritative rebuild.
    """
    cond = "true" if since is None else \
        f"ingested_at > timestamp('{since}') - INTERVAL {int(overlap_seconds)} SECONDS"
    return _spark().sql(
        f"SELECT DISTINCT run_id, max_ingested_at FROM ("
        f"  SELECT run_id, MAX(ingested_at) AS max_ingested_at "
        f"  FROM {md.table('bronze', 'adzuna_jobs')} "
        f"  WHERE source = '{source_id}' AND {cond} GROUP BY run_id)")


# ---- Typed field extraction (tolerant: wrong type -> NULL, never a crash) ----

_FIELD_EXPRS = {
    "source_job_id": "variant_get(payload, '$.id', 'string')",
    "job_title": "variant_get(payload, '$.title', 'string')",
    "company_name": "variant_get(payload, '$.company.display_name', 'string')",
    "location_name": "variant_get(payload, '$.location.display_name', 'string')",
    "city_name": "variant_get(payload, '$.location.city', 'string')",
    "region_name": "variant_get(payload, '$.location.region', 'string')",
    "area": "variant_get(payload, '$.location.area', 'array<string>')",
    # Salary shape contract: Silver tables CHECK salary_currency to NULL or a
    # 3-letter uppercase code, salary_period to NULL or an established unit and
    # bounds to NULL or >= 0. A non-conforming RAW value (e.g. 'pounds') can
    # never live in those columns: it is set to NULL here - the posting is
    # retained and flagged INVALID_SALARY by apply_salary_validation (bounds
    # present keep the evidence; the malformed token is not evidence).
    "salary_min": "CASE WHEN try_cast(variant_get(payload, '$.salary_min', "
                   "'variant') AS DECIMAL(12,2)) >= 0 "
                   "THEN try_cast(variant_get(payload, '$.salary_min', 'variant') "
                   "AS DECIMAL(12,2)) ELSE NULL END",
    "salary_max": "CASE WHEN try_cast(variant_get(payload, '$.salary_max', "
                   "'variant') AS DECIMAL(12,2)) >= 0 "
                   "THEN try_cast(variant_get(payload, '$.salary_max', 'variant') "
                   "AS DECIMAL(12,2)) ELSE NULL END",
    "salary_currency": "CASE WHEN upper(trim(variant_get(payload, "
                        "'$.salary_currency', 'string'))) RLIKE '^[A-Z]{3}$' "
                        "THEN upper(trim(variant_get(payload, "
                        "'$.salary_currency', 'string'))) ELSE NULL END",
    "salary_period": "CASE WHEN lower(trim(variant_get(payload, "
                      "'$.salary_period', 'string'))) IN "
                      "('annual', 'monthly', 'weekly', 'daily', 'hourly') "
                      "THEN lower(trim(variant_get(payload, "
                      "'$.salary_period', 'string'))) ELSE NULL END",
    "salary_is_predicted": "CASE "
        "WHEN try_cast(variant_get(payload, '$.salary_is_predicted', 'variant') "
        "  AS BOOLEAN) IS NOT NULL "
        "THEN try_cast(variant_get(payload, '$.salary_is_predicted', 'variant') "
        "  AS BOOLEAN) "
        "WHEN lower(trim(variant_get(payload, '$.salary_is_predicted', 'string'))) "
        "  IN ('1', 'true', 'yes') THEN true "
        "WHEN lower(trim(variant_get(payload, '$.salary_is_predicted', 'string'))) "
        "  IN ('0', 'false', 'no') THEN false "
        "ELSE NULL END",
    "contract_time": "variant_get(payload, '$.contract_time', 'string')",
    "contract_type": "variant_get(payload, '$.contract_type', 'string')",
    "original_url": "coalesce(variant_get(payload, '$.redirect_url', 'string'), "
                     "variant_get(payload, '$.url', 'string'))",
    "published_at": "try_cast(variant_get(payload, '$.created', 'string') "
                      "AS TIMESTAMP)",
    "description": "variant_get(payload, '$.description', 'string')",
}


def parse_events(events_df: DataFrame) -> DataFrame:
    """Extract typed posting fields from Bronze events (one parsed row per
    Bronze version). Adds is_object: a non-object payload cannot be parsed as
    a posting and is quarantined by the service (UNSUPPORTED_PAYLOAD_STRUCTURE).
    """
    cols = ["run_id", "source", "country_code", "posting_key", "ingested_at",
            "observation_order", "request_id", "payload_hash"]
    exprs = [f"{expr} AS {name}" for name, expr in _FIELD_EXPRS.items()]
    exprs.append("coalesce(startswith(schema_of_variant(payload), 'OBJECT'), "
                 "false) AS is_object")
    events_df.createOrReplaceTempView("jl_silver_events")
    return _spark().sql(
        f"SELECT {', '.join(cols)}, {', '.join(exprs)} "
        f"FROM jl_silver_events")


def payload_is_object(df: DataFrame) -> DataFrame:
    """Convenience: is_object flag as a Column expression (for filters/tests)."""
    return df.withColumn(
        "is_object", F.expr("coalesce(startswith(schema_of_variant(payload), "
                                      "'OBJECT'), false)"))