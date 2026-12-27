"""JobLens quarantine rejection handling (Phase 5).

Quarantine is EVIDENCE, not a data store: rejected Bronze versions are
referenced by (run_id, payload_hash) with a durable bronze_reference - the
payload itself is never copied into quarantine (blueprint licensing posture:
full descriptions stay in Bronze until publication terms allow more).

Fixed rejection taxonomy (exactly six values - DDL constraint enforces it):
  MISSING_SOURCE_ID           - payload id absent/unusable (defensive: Bronze
                                excludes identity-less records up front, so a
                                Bronze row can only hit this if the envelope
                                contract is violated; BR-DQ-02 also fires)
  MISSING_TITLE               - no usable job title in the payload version
  INVALID_COUNTRY             - country_code missing/malformed/not 2 uppercase
  INVALID_POSTING_IDENTITY    - posting_key not derivable as source:CC:id
  UNRESOLVABLE_DUPLICATE      - reserved: Bronze resolves within-run conflicts
                                deterministically (Phase 4), so no current
                                producer exists; kept for future sources that
                                can present genuinely unresolvable duplicates
  UNSUPPORTED_PAYLOAD_STRUCTURE- payload is not a JSON object

IDEMPOTENCE: rejection_id = run_id#payload_hash (deterministic). The MERGE
never duplicates on replay and NEVER touches resolution_status of an existing
row - a corrected posting does not regenerate duplicate UNRESOLVED rejections.
Resolution: when a later valid version of the same posting is accepted into
Silver, resolve_posting flips its UNRESOLVED rows to RESOLVED (resolved_at set).

NEVER-FABRICATION RULE: Phase 4 excludes identity-less records from Bronze
(they are BR-DQ-02 evidence only). Silver quarantines Bronze-persisted
versions. Pre-Bronze rejections share the table with a separate occurrence ID
and a null Bronze reference.
"""

from pyspark.sql import DataFrame, SparkSession

from data_platform.shared import metadata_reader as md


REJECTION_REASONS = ("MISSING_SOURCE_ID", "MISSING_TITLE", "INVALID_COUNTRY",
                     "INVALID_POSTING_IDENTITY", "UNRESOLVABLE_DUPLICATE",
                     "UNSUPPORTED_PAYLOAD_STRUCTURE")


def _utc_ts(value) -> str:
    """UTC-exact SQL literal independent of Spark session timezone."""
    return f"timestamp_micros({md._epoch_micros(md._normalize_reference_time(value))})"


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _esc(v) -> str:
    return str(v).replace("'", "''")


def quarantine_table() -> str:
    return md.table("quarantine", "rejected_postings")


def bronze_linked_rejections() -> DataFrame:
    """Return the persisted-version rejections that participate in Silver."""
    return _spark().sql(
        f"SELECT rejection_id, run_id, bronze_payload_hash FROM {quarantine_table()} "
        "WHERE bronze_reference IS NOT NULL")


# Validation rule ids -> (reason, SQL predicate that FIRES the rule).
# Evaluated per Bronze version; a version may fire several rules.
_REJECTION_RULES = (
    ("SL-VAL-001", "MISSING_SOURCE_ID",
     "source_job_id IS NULL OR trim(source_job_id) = ''"),
    ("SL-VAL-002", "MISSING_TITLE",
     "job_title IS NULL OR trim(job_title) = ''"),
    ("SL-VAL-003", "INVALID_COUNTRY",
     "country_code IS NULL OR NOT country_code RLIKE '^[A-Z]{2}$'"),
    ("SL-VAL-004", "INVALID_POSTING_IDENTITY",
     "posting_key IS NULL OR NOT posting_key RLIKE '^[^:]+:[A-Z]{2}:.+$'"),
    ("SL-VAL-005", "UNSUPPORTED_PAYLOAD_STRUCTURE", "NOT is_object"),
)


def derive_rejections(events_df: DataFrame, transformation_version: int,
                      rejected_at) -> DataFrame:
    """Rejection rows (quarantine grain) for Bronze versions failing validation.

    Input: parsed (+is_object) events, one row per Bronze version. Output grain:
    one row per (run_id, payload_hash) with failed_rule_ids collecting EVERY
    fired rule and rejection_reason = first fired reason in taxonomy order.
    A version firing no rule produces no row here (it flows to SCD2).
    """
    events_df.createOrReplaceTempView("jl_rej_events")
    bronze = md.table("bronze", "adzuna_jobs")
    # Rank of a fired reason in the taxonomy (0 = MISSING_SOURCE_ID ...);
    # min(named_struct) picks the lowest-rank reason deterministically.
    reason_rank = "CASE " + " ".join(
        f"WHEN reason = '{reason}' THEN {i}"
        for i, reason in enumerate(REJECTION_REASONS)) + " ELSE 99 END"
    unions = " UNION ALL ".join(
        f"SELECT posting_key, run_id, source, source_job_id, payload_hash, "
        f"'{rule_id}' AS rule_id, '{reason}' AS reason FROM jl_rej_events "
        f"WHERE {pred}"
        for rule_id, reason, pred in _REJECTION_RULES)
    return _spark().sql(f"""
        WITH fired AS ({unions}),
        agg AS (
          SELECT posting_key, run_id, source, source_job_id, payload_hash,
                 array_sort(collect_set(rule_id)) AS failed_rule_ids,
                 min(named_struct('rank', {reason_rank}, 'reason', reason))
                   AS primary_reason
          FROM fired GROUP BY posting_key, run_id, source, source_job_id,
                       payload_hash)
        SELECT
          concat(run_id, '#', payload_hash) AS rejection_id,
          run_id, source,
          CASE WHEN (posting_key IS NULL
                     OR NOT posting_key RLIKE '^[^:]+:[A-Z]{{2}}:.+$')
               THEN NULL ELSE posting_key END AS posting_key,
          CASE WHEN (source_job_id IS NULL OR trim(source_job_id) = '')
               THEN NULL ELSE source_job_id END AS source_job_id,
          payload_hash AS bronze_payload_hash,
          concat('{_esc(bronze)}', ':', run_id, ':', payload_hash) AS bronze_reference,
          primary_reason.reason AS rejection_reason,
          failed_rule_ids,
          {int(transformation_version)} AS transformation_version,
          {_utc_ts(rejected_at)} AS rejected_at,
          'UNRESOLVED' AS resolution_status,
          NULL AS resolved_at
        FROM agg
    """)


def record_rejections(rejections_df: DataFrame) -> dict:
    """Idempotent quarantine write: MERGE on rejection_id. An EXISTING row is
    never re-inserted and its resolution state is never reset."""
    if rejections_df is None or rejections_df.isEmpty():
        return {"rejections": 0}
    rejections_df.createOrReplaceTempView("jl_quar_new")
    t = quarantine_table()
    _spark().sql(f"""
        MERGE INTO {t} AS tgt USING jl_quar_new AS src
        ON tgt.rejection_id = src.rejection_id
        WHEN MATCHED THEN UPDATE SET
          tgt.failed_rule_ids = src.failed_rule_ids,
          tgt.posting_key = src.posting_key,
          tgt.source_job_id = src.source_job_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    return {"rejections": rejections_df.count()}


def resolve_posting(posting_key: str, resolved_at) -> int:
    """Flip a posting's UNRESOLVED rejections to RESOLVED (a later valid version
    was accepted). Returns the number of rows resolved."""
    t = quarantine_table()
    _spark().sql(
        f"UPDATE {t} SET resolution_status = 'RESOLVED', "
        f"  resolved_at = {_utc_ts(resolved_at)} "
        f"WHERE posting_key = '{_esc(posting_key)}' "
        f"AND resolution_status = 'UNRESOLVED' AND bronze_reference IS NOT NULL")
    return _spark().sql(
        f"SELECT COUNT(*) AS n FROM {t} "
        f"WHERE posting_key = '{_esc(posting_key)}' "
        f"AND resolution_status = 'RESOLVED' AND bronze_reference IS NOT NULL").first()["n"]


def rejection_counts() -> dict:
    """Counts by resolution_status (test/report helper, whole quarantine table)."""
    out = {"UNRESOLVED": 0, "RESOLVED": 0}
    for r in _spark().sql(
            f"SELECT resolution_status, COUNT(*) AS n FROM {quarantine_table()} "
            f"GROUP BY resolution_status").collect():
        out[r["resolution_status"]] = r["n"]
    return out
