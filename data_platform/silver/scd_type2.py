"""JobLens SCD Type 2 construction (Phase 5).

BUSINESS HASH vs PAYLOAD HASH (deliberate separation):
  * payload_hash (Bronze) identifies a RAW version byte-for-byte - any change,
    technical or business, produces a new one.
  * business_hash identifies a BUSINESS STATE. It is SHA-256 over a fixed-order
    canonical JSON of the 17 TRACKED attributes only. Deliberately EXCLUDED:
    run_id, ingested_at, processed_at, first_seen_at, last_seen_at, request ids,
    transformation_version, dictionary_version, original_url, published_at
    (Type-1 refreshed attributes) and everything derived (salary_is_valid,
    salary_midpoint). A re-observation whose payload differs only in excluded
    attributes (e.g. a description tweak or a new fetch timestamp) therefore
    produces the SAME business_hash -> NO new SCD version (technical-only
    changes never create history rows). Fixed field order + one Spark runtime
    make the serialization deterministic; a transformation_version bump is
    accompanied by a full per-key rebuild by contract.

VERSION CONSTRUCTION (per-key authoritative, late-arrival safe):
  * Canonical event order: (ingested_at, observation_order, run_id) - the same
    order the Bronze recency guard uses.
  * Per posting and timestamp, only the greatest event by that order can
    start a version. The original Bronze events are still retained.
  * A version STARTS at the first event of a posting, and at every event whose
    business_hash differs from the previous event's (in canonical order).
    Consecutive identical business_hash events never create versions.
  * valid_from = ingested_at of the starting event; valid_to = valid_from of
    the NEXT version (NULL for the open last version); is_current on the last.
  * version_number is 1..n per posting_key in canonical order - so A->B->A is
    THREE versions, and a late-arriving OLDER event renumbers correctly,
    because versions are rebuilt from ALL Bronze events of the key, not from
    processing order.
  * ABSENCE NEVER CLOSES a version: a posting missing from later responses is
    not deletion evidence (listings close; absence is ambiguous).

record_status: ACTIVE (role matched) | OUT_OF_SCOPE (valid, unmatched role -
kept in Silver, excluded from Gold by scope).
"""

from pyspark.sql import DataFrame, SparkSession

from data_platform.shared import metadata_reader as md


def _utc_ts(value) -> str:
    """UTC-exact SQL literal independent of Spark session timezone."""
    return f"timestamp_micros({md._epoch_micros(md._normalize_reference_time(value))})"


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


# Fixed order (never change without bumping transformation_version + rebuild).
TRACKED_ATTRIBUTES = (
    "job_title", "normalized_title", "role_id", "seniority_level",
    "company_name", "normalized_company_name", "location_name", "region_name",
    "city_name", "work_mode", "contract_time", "contract_type",
    "salary_min", "salary_max", "salary_currency", "salary_period",
    "salary_is_predicted",
)


def business_hash_expr() -> str:
    """SQL expression: SHA-256 over fixed-order canonical JSON of tracked attrs."""
    fields = ", ".join(f"'{a}', {a}" for a in TRACKED_ATTRIBUTES)
    return f"sha2(to_json(named_struct({fields})), 256)"


def with_business_hash(events_df: DataFrame) -> DataFrame:
    """Add the business_hash column to standardized, validated events."""
    events_df.createOrReplaceTempView("jl_scd_hash_in")
    return _spark().sql(
        f"SELECT *, {business_hash_expr()} AS business_hash FROM jl_scd_hash_in")


_VERSION_SQL = """
WITH ranked AS (
  SELECT *,
         row_number() OVER (PARTITION BY posting_key, ingested_at
             ORDER BY observation_order DESC NULLS LAST, run_id DESC) AS time_rank
  FROM jl_scd_events
),
ordered AS (
  SELECT *,
         lag(business_hash) OVER (PARTITION BY posting_key
             ORDER BY ingested_at, observation_order, run_id) AS prev_hash
  FROM ranked WHERE time_rank = 1
),
starts AS (
  SELECT * FROM ordered
  WHERE prev_hash IS NULL OR prev_hash <> business_hash
),
numbered AS (
  SELECT *,
         row_number() OVER (PARTITION BY posting_key
             ORDER BY ingested_at, observation_order, run_id) AS version_number,
         lead(ingested_at) OVER (PARTITION BY posting_key
             ORDER BY ingested_at, observation_order, run_id) AS next_valid_from
  FROM starts
)
SELECT
  posting_key, version_number,
  ingested_at AS valid_from,
  next_valid_from AS valid_to,
  (next_valid_from IS NULL) AS is_current,
  job_title, normalized_title, role_id, seniority_level, work_mode,
  company_name, normalized_company_name, location_name, region_name, city_name,
  contract_time, contract_type,
  salary_min, salary_max, salary_currency, salary_period, salary_is_predicted,
  salary_midpoint, salary_is_valid,
  business_hash,
  run_id AS effective_source_run_id,
  payload_hash AS effective_payload_hash,
  observation_order AS effective_observation_order,
  {transformation_version} AS transformation_version,
  {dictionary_version} AS dictionary_version,
  {processed_at_sql} AS processed_at,
  CASE WHEN role_id IS NULL THEN 'OUT_OF_SCOPE' ELSE 'ACTIVE' END AS record_status,
  original_url, published_at,
  coalesce(quality_flags, cast(array() AS array<string>)) AS quality_flags
FROM numbered
"""


def build_versions(valid_events_df: DataFrame, transformation_version: int,
                   dictionary_version: int, processed_at) -> DataFrame:
    """Build SCD2 version rows (grain: posting_key + version_number).

    Input: validated, standardized, business-hashed events - one row per Bronze
    version (quarantined records must be filtered out BEFORE this call).
    Extra helper columns (original_url, published_at, quality_flags) ride along
    for the current-state projection; the history writer selects target columns
    only.
    """
    valid_events_df.createOrReplaceTempView("jl_scd_events")
    return _spark().sql(_VERSION_SQL.format(
        transformation_version=int(transformation_version),
        dictionary_version=int(dictionary_version),
        processed_at_sql=_utc_ts(processed_at)))


_CURRENT_SQL = """
WITH cur AS (
  SELECT * FROM jl_scd_versions WHERE is_current
),
evt AS (
  SELECT posting_key,
         min(ingested_at) AS first_seen_at,
         max(ingested_at) AS last_seen_at,
         min(source) AS source,
         min(source_job_id) AS source_job_id,
         min(country_code) AS country_code
  FROM jl_scd_events GROUP BY posting_key
),
latest AS (
  SELECT posting_key, run_id AS latest_source_run_id,
         payload_hash AS latest_payload_hash,
         coalesce(observation_order, 0) AS source_observation_order
  FROM (
    SELECT *, row_number() OVER (PARTITION BY posting_key
        ORDER BY ingested_at DESC, observation_order DESC, run_id DESC) AS rn
    FROM jl_scd_events
  ) WHERE rn = 1
)
SELECT
  c.posting_key, e.source, e.source_job_id, e.country_code,
  c.job_title, c.normalized_title, c.role_id, c.seniority_level, c.work_mode,
  c.company_name, c.normalized_company_name, c.location_name, c.region_name,
  c.city_name, c.contract_time, c.contract_type,
  c.salary_min, c.salary_max, c.salary_currency, c.salary_period,
  c.salary_is_predicted, c.salary_midpoint, c.salary_is_valid,
  c.original_url, c.published_at,
  e.first_seen_at, e.last_seen_at,
  l.latest_source_run_id, l.latest_payload_hash, l.source_observation_order,
  c.business_hash,
  {transformation_version} AS transformation_version,
  {dictionary_version} AS dictionary_version,
  {processed_at_sql} AS processed_at,
  c.quality_flags,
  c.record_status
FROM cur c
JOIN evt e ON c.posting_key = e.posting_key
JOIN latest l ON c.posting_key = l.posting_key
"""


def build_current(versions_df: DataFrame, valid_events_df: DataFrame,
                  transformation_version: int, dictionary_version: int,
                  processed_at) -> DataFrame:
    """Project the current-state rows (grain: posting_key) for job_postings.

    Business state comes from the OPEN (last) version; observation metadata
    (first/last seen, latest run/hash/order) comes from ALL Bronze events of
    the key, so a re-observation that changed nothing still refreshes
    last_seen_at without creating a version.
    """
    versions_df.createOrReplaceTempView("jl_scd_versions")
    valid_events_df.createOrReplaceTempView("jl_scd_events")
    return _spark().sql(_CURRENT_SQL.format(
        transformation_version=int(transformation_version),
        dictionary_version=int(dictionary_version),
        processed_at_sql=_utc_ts(processed_at)))
