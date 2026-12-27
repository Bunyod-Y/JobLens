"""JobLens role classification (Phase 5) - 100% metadata-driven.

Aliases come EXCLUSIVELY from joblens.metadata.role_aliases (versioned
dictionary). Nothing role-related is hardcoded here: adding a role or alias is
a metadata change, never a code change.

Match semantics (per dictionary row):
  * EXACT    - normalized_title equals normalized_alias (whole-string equality)
  * CONTAINS - normalized_alias appears inside normalized_title with WORD
               boundaries ('aws data engineer' matches 'data engineer' via
               CONTAINS; 'data engineering' does NOT - word boundaries are
               character boundaries, not stems).
Winner per Bronze VERSION (not per posting): the dictionary's matching_priority
first, then the LONGEST alias (longest-alias-first disambiguation), then alias
ascending (final deterministic tiebreak). Classification is per version so a
title change that changes the matched role is a business change (new SCD2
version), and a version whose title matches no alias keeps role_id NULL ->
record_status OUT_OF_SCOPE (valid data, excluded from Gold by scope, not
 dropped from Silver).
"""

import re

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from data_platform.shared import metadata_reader as md


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


_ALIAS_SCHEMA = StructType([
    StructField("role_id", StringType()),
    StructField("alias", StringType()),
    StructField("normalized_alias", StringType()),
    StructField("match_pattern", StringType()),
    StructField("match_type", StringType()),
    StructField("matching_priority", IntegerType()),
])


def load_alias_dictionary(dictionary_version: int = None,
                          reference_time=None) -> DataFrame:
    """Enabled role aliases effective at reference_time as a broadcastable DF.

    Each alias gets a precomputed word-boundary CONTAINS pattern (Python-side
    regex escaping -> deterministic SQL literal; never evaluated ad hoc).
    """
    rows = md.get_active_role_aliases(
        dictionary_version, reference_time=reference_time)
    data = []
    for r in rows:
        norm = (r["normalized_alias"] or str(r["alias"]).strip()).lower()
        pattern = r"(^|[^a-z0-9])" + re.escape(norm) + r"($|[^a-z0-9])"
        data.append((r["role_id"], str(r["alias"]), norm, pattern,
                     r["match_type"], int(r["matching_priority"])))
    return _spark().createDataFrame(data, schema=_ALIAS_SCHEMA)


def classify_roles(std_events_df: DataFrame, dictionary_version: int = None,
                   reference_time=None) -> DataFrame:
    """Attach role_id + matched_role_alias to every standardized Bronze version.

    Left join semantics: a version whose normalized_title matches no alias
    keeps role_id NULL (OUT_OF_SCOPE downstream) - it is still fully parsed,
    standardized and versioned, only excluded from Gold. The same reference_time
    used to resolve dictionary_version is applied to alias effective dates.
    """
    aliases = load_alias_dictionary(
        dictionary_version, reference_time=reference_time)
    events = std_events_df.select(
        "posting_key", "run_id", "payload_hash", "normalized_title")
    events.createOrReplaceTempView("jl_role_events")
    aliases.createOrReplaceTempView("jl_role_aliases")
    # Broadcast cross join: both sides are bounded (events per affected keys;
    # dictionary by contract). Candidate = alias matched by its own match_type.
    candidates = _spark().sql("""
        SELECT /*+ BROADCAST(a) */
               e.posting_key, e.run_id, e.payload_hash, a.role_id, a.alias,
               a.normalized_alias, a.matching_priority
        FROM jl_role_events e CROSS JOIN jl_role_aliases a
        WHERE (a.match_type = 'EXACT'
               AND e.normalized_title IS NOT NULL
               AND e.normalized_title = a.normalized_alias)
           OR (a.match_type = 'CONTAINS'
               AND e.normalized_title IS NOT NULL
               AND e.normalized_title rlike a.match_pattern)
    """)
    winners = (candidates
               .withColumn("rn", F.row_number().over(
                   Window.partitionBy("posting_key", "run_id", "payload_hash")
                         .orderBy(F.col("matching_priority").desc(),
                                  F.length("normalized_alias").desc(),
                                  F.col("normalized_alias").asc())))
               .where("rn = 1")
               .select("posting_key", "run_id", "payload_hash", "role_id",
                       F.col("alias").alias("matched_role_alias")))
    winners.createOrReplaceTempView("jl_role_winners")
    std_events_df.createOrReplaceTempView("jl_role_std_in")
    return _spark().sql("""
        SELECT s.*, w.role_id, w.matched_role_alias
        FROM jl_role_std_in s
        LEFT JOIN jl_role_winners w
          ON s.posting_key = w.posting_key AND s.run_id = w.run_id
         AND s.payload_hash = w.payload_hash
    """)