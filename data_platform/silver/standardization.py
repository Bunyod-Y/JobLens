"""JobLens Silver standardization (Phase 5).

Cleansing and standardization of parsed posting fields:
  * whitespace normalization (trim + internal collapse) - display forms keep
    their case; normalized (lower) forms exist for matching and hashing;
  * work_mode classification from title+description evidence with a documented
    deterministic precedence (hybrid > remote > onsite > unknown);
  * seniority classification from the TITLE ONLY (titles are the reliable
    carrier; free-text descriptions are too noisy) with precedence
    principal > lead > senior > junior > mid > intern; MISSING evidence is
    'unknown', NEVER 'mid' (missing != mid);
  * location: only EXPLICIT evidence is used (display_name, and city/region
    when the payload carries dedicated fields). Nothing is inferred from
    display_name free text - 'London-ish' strings must not become cities.

Role classification is NOT here - it is metadata-driven (role_classifier.py,
    joblens.metadata.role_aliases) and must never be hardcoded.
"""

from pyspark.sql import DataFrame, SparkSession


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


# Collapse whitespace: trim + squeeze internal runs to single spaces.
# NOTE: the SQL text must contain a DOUBLE backslash ("\\s+"): Spark SQL
# string literals drop the backslash of an unknown \s escape, silently
# turning the pattern into "s+" (which would replace every lowercase 's'
# with a space). Four backslashes here -> two in the SQL literal -> one in
# the compiled regex.
def _norm_expr(col: str) -> str:
    return f"regexp_replace(trim(coalesce({col}, '')), '\\\\s+', ' ')"


# ---- work_mode evidence patterns (lowercase, word-bounded) ----
# Precedence: hybrid > remote > onsite > unknown. Rationale: 'hybrid' is the
# most specific mixed-arrangement signal; a remote keyword is a stronger
# arrangement claim than an office mention (e.g. 'office-based with remote
# flexibility' still contains a real remote claim); no evidence -> unknown.
_WORK_MODE_PATTERNS = (
    ("hybrid", r"(^|[^a-z0-9])hybrid([^a-z0-9]|$)"),
    ("remote", r"((^|[^a-z0-9])remote(ly)?([^a-z0-9]|$))"
                r"|work[ -]from[ -]home|working[ -]from[ -]home"
                r"|work[ -]from[ -]anywhere|anywhere[ -]in[ -]the[ -]world"),
    ("onsite", r"((^|[^a-z0-9])(onsite|on[ -]site)([^a-z0-9]|$))"
                r"|office([ -]based)?|in[ -](an[ -])?office"),
)

# ---- seniority evidence patterns (normalized_title only) ----
# Precedence: principal > lead > senior > junior > mid > intern. Rationale:
# more-senior tokens dominate contradictory titles ('Senior Lead' -> lead);
# 'intern' is last because intern evidence combined with a senior token is
# treated as the stronger senior claim. No token -> unknown (never mid).
_SENIORITY_PATTERNS = (
    ("principal", r"(^|[^a-z0-9])principal([^a-z0-9]|$)"),
    ("lead", r"(^|[^a-z0-9])lead([^a-z0-9]|$)"),
    ("senior", r"(^|[^a-z0-9])(senior|sr)([^a-z0-9]|$)"),
    ("junior", r"(^|[^a-z0-9])(junior|jr)([^a-z0-9]|$)"),
    ("mid", r"(^|[^a-z0-9])(mid|mid[ -]level)([^a-z0-9]|$)"),
    ("intern", r"(^|[^a-z0-9])intern(ship)?([^a-z0-9]|$)"),
)


def _case_patterns(patterns) -> str:
    """Ordered precedence CASE over (pattern, value) pairs."""
    whens = " ".join(
        f"WHEN rlike(match_text, '{p}') THEN '{v}'" for v, p in patterns)
    return f"CASE {whens} ELSE 'unknown' END"


def apply_standardization(parsed_df: DataFrame) -> DataFrame:
    """Add standardized / normalized columns to parsed events.

    Adds (replaces where noted): job_title (whitespace-collapsed display form),
    normalized_title, normalized_company_name, location_name (collapsed),
    city_name, region_name (explicit evidence only, collapsed), work_mode,
    seniority_level, contract_time / contract_type (lower, collapsed).
    Input grain (one row per Bronze version) is preserved; classification is
    computed per version so SCD2 reflects what each version actually said.
    """
    parsed_df.createOrReplaceTempView("jl_silver_std_in")
    return _spark().sql(f"""
        SELECT
          * EXCEPT (job_title, company_name, location_name, city_name,
                    region_name, contract_time, contract_type),
          {_norm_expr('job_title')} AS job_title,
          lower({_norm_expr('job_title')}) AS normalized_title,
          {_norm_expr('company_name')} AS company_name,
          lower({_norm_expr('company_name')}) AS normalized_company_name,
          {_norm_expr('location_name')} AS location_name,
          {_norm_expr('city_name')} AS city_name,
          {_norm_expr('region_name')} AS region_name,
          lower({_norm_expr('contract_time')}) AS contract_time,
          lower({_norm_expr('contract_type')}) AS contract_type,
          CASE WHEN company_name IS NULL OR trim(company_name) = '' THEN NULL
               ELSE {_norm_expr('company_name')} END AS company_display,
          -- work_mode: evidence from title + description (lower, collapsed)
          CASE WHEN job_title IS NULL AND description IS NULL THEN 'unknown'
               ELSE {_case_patterns(_WORK_MODE_PATTERNS).replace(
                     "match_text",
                     "lower(concat_ws(' ', coalesce(" + _norm_expr('job_title') +
                     ", ''), coalesce(" + _norm_expr('description') + ", '')))")}
          END AS work_mode,
          -- seniority: title only; missing -> unknown (NEVER mid)
          CASE WHEN job_title IS NULL OR trim(job_title) = '' THEN 'unknown'
               ELSE {_case_patterns(_SENIORITY_PATTERNS).replace(
                     "match_text", "lower(" + _norm_expr('job_title') + ")")}
          END AS seniority_level
        FROM jl_silver_std_in
    """)