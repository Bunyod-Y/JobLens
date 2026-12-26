"""JobLens salary validation and standardization (Phase 5).

Policy (blueprint v1.0, Phase 5 directive):
  * NO zero-fill, NO country-based inference, NO invented defaults. Absent
    salary evidence stays NULL (an unknown salary is never '0' or a guessed
    market rate).
  * salary_is_predicted is normalized: true/'1'/"1" -> true, false/'0'/"0" ->
    false, anything else / absent -> NULL (unknown stays unknown).
  * A salary is VALID only when: both bounds present AND strictly positive,
    min <= max, currency is an established 3-letter uppercase code, period is
    an established unit (annual/monthly/weekly/daily/hourly).
  * salary_midpoint is computed ONLY for a valid salary ((min + max) / 2,
    DECIMAL(12,2)); an invalid or partial salary never gets a midpoint.
  * An INVALID salary is a QUALITY FLAG on the retained posting - the posting
    itself is never rejected or altered for salary problems.

salary_is_valid is three-valued: NULL = no salary evidence at all (nothing to
validate), false = evidence present but not valid, true = valid.
"""

from pyspark.sql import DataFrame, SparkSession


SALARY_PERIODS = ("annual", "monthly", "weekly", "daily", "hourly")


def _spark() -> SparkSession:
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def apply_salary_validation(std_df: DataFrame) -> DataFrame:
    """Add salary_is_valid, salary_midpoint and has_invalid_salary to
    standardized events (one row per Bronze version)."""
    std_df.createOrReplaceTempView("jl_salary_in")
    periods = "'" + "','".join(SALARY_PERIODS) + "'"
    return _spark().sql(f"""
        SELECT
          *,
          -- Evidence present? (any salary field non-null)
          (salary_min IS NOT NULL OR salary_max IS NOT NULL
           OR salary_currency IS NOT NULL OR salary_period IS NOT NULL
           OR salary_is_predicted IS NOT NULL) AS has_salary_evidence,
          -- Validity: ALL rules must hold on present evidence. coalesce is
          -- essential: a missing currency/period makes an AND chain NULL,
          -- which is a FAILED rule (evidence present, not valid) - not
          -- unknown. Without it, partial evidence silently reads as NULL
          -- and the INVALID_SALARY flag is lost (null-propagation trap).
          coalesce(salary_min > 0 AND salary_max > 0
                   AND salary_min <= salary_max
                   AND salary_currency RLIKE '^[A-Z]{{3}}$'
                   AND salary_period IN ({periods}), false) AS salary_rules_hold,
          CASE WHEN (salary_min IS NOT NULL OR salary_max IS NOT NULL
                     OR salary_currency IS NOT NULL OR salary_period IS NOT NULL
                     OR salary_is_predicted IS NOT NULL)
               THEN coalesce(salary_min > 0 AND salary_max > 0
                            AND salary_min <= salary_max
                            AND salary_currency RLIKE '^[A-Z]{{3}}$'
                            AND salary_period IN ({periods}), false)
               ELSE NULL END AS salary_is_valid,
          -- Midpoint ONLY when valid (never for partial/invalid evidence)
          CASE WHEN coalesce(salary_min > 0 AND salary_max > 0
                             AND salary_min <= salary_max
                             AND salary_currency RLIKE '^[A-Z]{{3}}$'
                             AND salary_period IN ({periods}), false)
               THEN cast((salary_min + salary_max) / 2 AS DECIMAL(12,2))
               ELSE NULL END AS salary_midpoint,
          -- Quality flag: evidence present but invalid (posting retained)
          (salary_min IS NOT NULL OR salary_max IS NOT NULL
           OR salary_currency IS NOT NULL OR salary_period IS NOT NULL
           OR salary_is_predicted IS NOT NULL)
          AND NOT coalesce(salary_min > 0 AND salary_max > 0
                           AND salary_min <= salary_max
                           AND salary_currency RLIKE '^[A-Z]{{3}}$'
                           AND salary_period IN ({periods}), false) AS has_invalid_salary
        FROM jl_salary_in
    """)