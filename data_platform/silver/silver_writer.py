"""JobLens Silver writers (Phase 5) - idempotent, keyed, recoverable.

All writes are MERGE-based (keyed upserts) so a crashed/replayed Silver run
converges to the same durable state instead of duplicating rows:

  * job_postings_history : MERGE on (posting_key, version_number) - full-row
    UPDATE for rebuilt versions, INSERT for new ones; a survivor-set MERGE
    (rebuild-for-affected-keys UNION existing-rows-for-unaffected-keys) with
    WHEN NOT MATCHED BY SOURCE THEN DELETE removes stale version rows after a
    per-key authoritative rebuild (e.g. a late-arriving older event renumbers
    versions). History is NEVER rewritten outside the affected keys.
  * job_postings         : MERGE on posting_key - a business change updates the
    full business projection; an unchanged posting still refreshes observation
    metadata (last_seen_at, latest run/hash/order) - metadata refresh is not a
    version. first_seen_at is authoritative from the rebuild (min event time).
  * job_skills           : MERGE on (posting_key, skill_id, dictionary_version)
    - matched rows refresh matched_aliases/updated_at and PRESERVE detected_at
    (first detection time is evidence); the survivor-set delete removes stale
    relationships when a posting changes (no orphaned skills).

DELTA_MERGE_UNRESOLVED_EXPRESSION lesson from Phase 4 applied: every MERGE
source view carries EXACTLY the target column names (selected explicitly).
"""

from pyspark.sql import DataFrame, SparkSession

from data_platform.shared import metadata_reader as md


def _utc_ts(value) -> str:
    """UTC-exact SQL literal independent of Spark session timezone."""
    return f"timestamp_micros({md._epoch_micros(md._normalize_reference_time(value))})"


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


HISTORY_COLUMNS = (
    "posting_key", "version_number", "valid_from", "valid_to", "is_current",
    "job_title", "normalized_title", "role_id", "seniority_level", "work_mode",
    "business_hash", "effective_source_run_id", "effective_payload_hash",
    "effective_observation_order", "transformation_version",
    "dictionary_version", "processed_at", "record_status",
    "company_name", "normalized_company_name", "location_name", "region_name",
    "city_name", "contract_time", "contract_type", "salary_min", "salary_max",
    "salary_currency", "salary_period", "salary_is_predicted",
    "salary_midpoint", "salary_is_valid",
)

CURRENT_COLUMNS = (
    "posting_key", "source", "source_job_id", "country_code", "job_title",
    "normalized_title", "role_id", "seniority_level", "work_mode",
    "company_name", "normalized_company_name", "location_name", "region_name",
    "city_name", "contract_time", "contract_type", "salary_min", "salary_max",
    "salary_currency", "salary_period", "salary_is_predicted",
    "salary_midpoint", "salary_is_valid", "original_url", "published_at",
    "first_seen_at", "last_seen_at", "latest_source_run_id",
    "latest_payload_hash", "source_observation_order", "business_hash",
    "transformation_version", "dictionary_version", "processed_at",
    "quality_flags", "record_status",
)

SKILL_COLUMNS = ("posting_key", "skill_id", "dictionary_version",
                 "matched_aliases", "detected_at", "updated_at")


def history_table() -> str:
    return md.table("silver", "job_postings_history")


def current_table() -> str:
    return md.table("silver", "job_postings")


def skills_table() -> str:
    return md.table("silver", "job_skills")


def quarantine_table() -> str:
    return md.table("quarantine", "rejected_postings")


def _affected_view(affected_keys_df: DataFrame, view: str):
    affected_keys_df.select("posting_key").distinct().createOrReplaceTempView(view)


def merge_history(versions_df: DataFrame, affected_keys_df: DataFrame) -> dict:
    """Upsert SCD2 versions + delete stale ones for the affected keys."""
    t = history_table()
    versions_df.select(*HISTORY_COLUMNS).createOrReplaceTempView(
        "jl_silver_hist_src")
    _affected_view(affected_keys_df, "jl_silver_affected")
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_silver_hist_src AS src
        ON tgt.posting_key = src.posting_key
       AND tgt.version_number = src.version_number
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    # Survivor set: rebuilt truth for affected keys + untouched rows for the rest.
    _spark().sql(f"""
        SELECT {', '.join(HISTORY_COLUMNS)} FROM {t}
        WHERE posting_key NOT IN (SELECT posting_key FROM jl_silver_affected)
        UNION ALL
        SELECT {', '.join(HISTORY_COLUMNS)} FROM jl_silver_hist_src
    """).createOrReplaceTempView("jl_silver_hist_survive")
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_silver_hist_survive AS src
        ON tgt.posting_key = src.posting_key
       AND tgt.version_number = src.version_number
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """)
    return {"history_rows_affected": len(affected_keys_df.collect())}


def merge_current(current_df: DataFrame) -> dict:
    """Upsert current-state postings on posting_key (authoritative rebuild)."""
    t = current_table()
    current_df.select(*CURRENT_COLUMNS).createOrReplaceTempView(
        "jl_silver_cur_src")
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_silver_cur_src AS src
        ON tgt.posting_key = src.posting_key
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return {"current_rows": current_df.count()}


def merge_skills(skills_df: DataFrame, affected_keys_df: DataFrame,
                detected_at, updated_at) -> dict:
    """Upsert current-state skills + delete stale relationships.

    detected_at of an already-present (posting_key, skill_id, version) skill is
    PRESERVED across reprocessing (first detection is evidence); updated_at
    tracks the last reconfirmation.
    """
    t = skills_table()
    _affected_view(affected_keys_df, "jl_silver_skill_affected")
    # Preserve existing detected_at for surviving relationships.
    skills_df.createOrReplaceTempView("jl_silver_skill_new")
    _spark().sql(f"""
        SELECT n.posting_key, n.skill_id, n.dictionary_version,
               n.matched_aliases,
               coalesce(x.detected_at, {_utc_ts(detected_at)}) AS detected_at,
               {_utc_ts(updated_at)} AS updated_at
        FROM jl_silver_skill_new n
        LEFT JOIN {t} x
          ON x.posting_key = n.posting_key AND x.skill_id = n.skill_id
         AND x.dictionary_version = n.dictionary_version
    """).createOrReplaceTempView("jl_silver_skill_src")
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_silver_skill_src AS src
        ON tgt.posting_key = src.posting_key
       AND tgt.skill_id = src.skill_id
       AND tgt.dictionary_version = src.dictionary_version
        WHEN MATCHED THEN UPDATE SET
          tgt.matched_aliases = src.matched_aliases,
          tgt.updated_at = src.updated_at
        WHEN NOT MATCHED THEN INSERT *
    """)
    _spark().sql(f"""
        SELECT {', '.join(SKILL_COLUMNS)} FROM {t}
        WHERE posting_key NOT IN (SELECT posting_key
                                  FROM jl_silver_skill_affected)
        UNION ALL
        SELECT {', '.join(SKILL_COLUMNS)} FROM jl_silver_skill_src
    """).createOrReplaceTempView("jl_silver_skill_survive")
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_silver_skill_survive AS src
        ON tgt.posting_key = src.posting_key
       AND tgt.skill_id = src.skill_id
       AND tgt.dictionary_version = src.dictionary_version
        WHEN NOT MATCHED BY SOURCE THEN DELETE
    """)
    return {"skills_rows": skills_df.count()}