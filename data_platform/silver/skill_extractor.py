"""JobLens skill extraction (Phase 5) - versioned, dictionary-driven.

Skill aliases come EXCLUSIVELY from joblens.metadata.skill_dictionary (versioned;
never hardcoded). Matching is whole-word, case-insensitive, on the normalized
title plus the posting description text, with character-class word boundaries:

  * disambiguation pairs are boundary-safe by construction: 'nosql' does not
    match alias 'sql', 'javascript' does not match 'java', 'pyspark' does not
    match 'spark', 'github' does not match 'git', 'postgresql' does not match
    'postgres' - a longer token never triggers a shorter alias inside it;
  * multi-word aliases ('apache spark', 'amazon web services', 'google cloud
    platform', 'microsoft sql server') match their full phrase only, so
    'spark' alone cannot satisfy 'apache spark';
  * grain: one job_skills row per (posting_key, skill_id, dictionary_version);
    matched_aliases is the sorted, de-duplicated list of dictionary aliases
    that matched - evidence, not a free-text copy.

Extraction runs against the CURRENT business state of a posting (the latest
valid version's title/description); when a posting changes, the writer
recomputes its skill relationships and removes stale ones (no orphaned skills).
"""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from data_platform.shared import metadata_reader as md


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


_SKILL_SCHEMA = StructType([
    StructField("skill_id", StringType()),
    StructField("alias", StringType()),
    StructField("normalized_alias", StringType()),
    StructField("match_pattern", StringType()),
    StructField("matching_priority", IntegerType()),
])


def load_skill_dictionary(dictionary_version: int = None,
                          reference_time=None) -> DataFrame:
    """Enabled skill aliases active at reference_time with word-boundary patterns."""
    rows = md.get_active_skill_dictionary(
        dictionary_version, reference_time=reference_time)
    data = []
    for r in rows:
        norm = (r["normalized_alias"] or str(r["alias"]).strip()).lower()
        pattern = r"(^|[^a-z0-9])" + re.escape(norm) + r"($|[^a-z0-9])"
        data.append((r["skill_id"], str(r["alias"]), norm, pattern,
                     int(r["matching_priority"])))
    return _spark().createDataFrame(data, schema=_SKILL_SCHEMA)


def extract_skills(postings_df: DataFrame, dictionary_version: int,
                   reference_time=None) -> DataFrame:
    """Extract current-state skills for postings using the pinned dictionary.

    postings_df must carry: posting_key, normalized_title, description.
    Returns (posting_key, skill_id, dictionary_version, matched_aliases) with
    matched_aliases = sorted distinct matched alias strings (never empty).
    reference_time must be the same time used to resolve dictionary_version.
    """
    postings_df.createOrReplaceTempView("jl_skill_postings")
    load_skill_dictionary(dictionary_version, reference_time=reference_time) \
        .createOrReplaceTempView("jl_skill_aliases")
    matched = _spark().sql("""
        SELECT /*+ BROADCAST(a) */
               p.posting_key, a.skill_id,
               array_sort(collect_set(DISTINCT a.alias)) AS matched_aliases
        FROM jl_skill_postings p
        CROSS JOIN jl_skill_aliases a
        WHERE lower(concat_ws(' ', coalesce(p.normalized_title, ''),
                             coalesce(regexp_replace(trim(coalesce(
                                   p.description, '')), '\\\\s+', ' '), '')))
              rlike a.match_pattern
        GROUP BY p.posting_key, a.skill_id
    """)
    return matched.withColumn("dictionary_version", F.lit(int(dictionary_version)))


def matching_alias_ids(title: str, description: str,
                       dictionary_version: int = None, reference_time=None):
    """Driver-side helper for tests: matching skill_ids for one text pair."""
    aliases = load_skill_dictionary(
        dictionary_version, reference_time=reference_time)
    text = " ".join([(title or ""), (description or "")]).lower()
    rows = aliases.collect()
    out = []
    for r in rows:
        if re.search(r["match_pattern"], text):
            out.append((r["skill_id"], r["alias"]))
    return sorted(out)