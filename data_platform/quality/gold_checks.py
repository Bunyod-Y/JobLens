"""Gold quality records follow metadata.data_quality_results conventions."""
from pyspark.sql import functions as F

from data_platform.gold.context import snapshot_id
from data_platform.gold.inputs import table
from data_platform.gold.writer import KEYS, merge

CRITICAL = {**{name: f"GDQ-{i:02d}" for i, name in enumerate(KEYS, 1)},
            "dependencies": "GDQ-08", "authorization": "GDQ-09", "upstream": "GDQ-10"}


class CriticalFailure(ValueError):
    """A completed quality check found an invalid build."""


def record(spark, run_id, name, success, actual="", check=None):
    snapshot_id(run_id)
    critical = check is None
    check = check or CRITICAL[name]
    status = "PASS" if success else "FAIL"
    row = spark.range(1).select(
        F.lit(f"{run_id}#{check}#{name}").alias("quality_result_id"),
        F.lit(run_id).alias("run_id"), F.lit("gold").alias("layer"),
        F.lit(name).alias("table_name"), F.lit(check).alias("check_id"),
        F.lit(name + "_reconciliation" if critical else check).alias("check_name"),
        F.lit("CRITICAL" if critical else "INFO").alias("severity"),
        F.lit("PASS" if critical else "observed").alias("expected_value"),
        F.lit(str(actual)).alias("actual_value"), F.lit(int(not success)).cast("long").alias("failed_record_count"),
        F.lit(status).alias("result_status"), F.current_timestamp().alias("checked_at"),
        F.lit(None).cast("string").alias("error_code"), F.current_timestamp().alias("created_at"))
    merge(spark, run_id, row, table("metadata", "data_quality_results"),
          "t.quality_result_id=s.quality_result_id",
          "WHEN MATCHED THEN UPDATE SET result_status=s.result_status, actual_value=s.actual_value, "
          "failed_record_count=s.failed_record_count, checked_at=s.checked_at WHEN NOT MATCHED THEN INSERT *")
    if not success:
        raise CriticalFailure(f"Critical Gold failure: {name}")


def complete(spark, run_id):
    rows = spark.table(table("metadata", "data_quality_results")).where(
        (F.col("run_id") == run_id) & (F.col("layer") == "gold")
        & (F.col("severity") == "CRITICAL")).collect()
    return (len(rows) == len(CRITICAL) and {r.table_name: r.check_id for r in rows} == CRITICAL
            and all(r.result_status == "PASS" and r.failed_record_count == 0 and
                    r.quality_result_id == f"{run_id}#{r.check_id}#{r.table_name}" for r in rows))


def reconcile(name, candidate, persisted):
    if name == "job_explorer":
        ids = persisted.agg(F.count("*").alias("n"), F.countDistinct("row_id").alias("distinct_ids"),
                            F.max("row_id").alias("max_id")).first()
        if ids.n != ids.distinct_ids or (ids.n and ids.max_id != ids.n - 1):
            return False
    keys = list(KEYS[name])
    if persisted.groupBy(*keys).count().where("count != 1").take(1):
        return False
    rules = {
        "job_explorer": "row_id < 0 OR size(skill_ids) != size(array_distinct(skill_ids))",
        "filter_options": "label IS NULL OR trim(label) = '' OR trim(label) <> label OR "
                          "length(encode(label, 'UTF-16LE')) > 480 OR row_ids <> array_sort(array_distinct(row_ids))",
        "homepage_metrics": "company_count > posting_count",
        "skill_demand": "posting_count_with_skill > eligible_posting_count OR "
                        "(eligible_posting_count = 0) <> (demand_ratio IS NULL) OR demand_ratio NOT BETWEEN 0 AND 1",
        "market_trends": "coverage_complete IS NULL OR NOT coverage_complete OR "
                         "published_posting_count IS NULL OR first_observed_posting_count IS NULL OR "
                         "published_posting_count < 0 OR first_observed_posting_count < 0",
        "salary_statistics": "is_suppressed <> (valid_observation_count < 10) OR "
                             "salary_p25 <= 0 OR salary_median <= 0 OR salary_p75 <= 0 OR "
                             "is_suppressed <> (salary_p25 IS NULL) OR is_suppressed <> (salary_median IS NULL) "
                             "OR is_suppressed <> (salary_p75 IS NULL) OR salary_p25 > salary_median OR salary_median > salary_p75",
        "source_coverage": "coverage_complete IS NULL OR NOT coverage_complete OR coverage_status IS NULL OR coverage_status <> 'COMPLETE' OR "
                           "planned_pages IS NULL OR planned_pages <= 0 OR completed_pages IS NULL OR "
                           "completed_pages <> planned_pages OR "
                           "source_reported_total IS NULL OR source_reported_total < 0 OR "
                           "retrieved_records IS NULL OR retrieved_records < 0 OR "
                           "source_reported_total <> retrieved_records OR "
                           "window_start IS NULL OR window_end IS NULL OR last_complete_at IS NULL OR "
                           "window_start >= window_end OR "
                           "reason_code IS NULL OR "
                           "(source_reported_total = 0 AND reason_code <> 'verified_empty') OR "
                           "(source_reported_total > 0 AND reason_code <> 'all_pages_full')",
    }
    if persisted.where(rules[name]).take(1):
        return False
    return not (candidate.exceptAll(persisted).take(1) or persisted.exceptAll(candidate).take(1))


def display_membership(cards, facets):
    """Derive expected membership from displayable cards alone."""
    expected = cards.selectExpr(
        "row_id", "stack(3, 'role', role_id, 'country', country, 'mode', mode) AS (facet, value)"
    ).where("value IS NOT NULL").unionByName(
        cards.selectExpr("row_id", "'skill' AS facet", "explode(skill_ids) AS value"))
    actual = facets.selectExpr("explode(row_ids) AS row_id", "facet", "value")
    return not (expected.exceptAll(actual).take(1) or actual.exceptAll(expected).take(1))


def salary_cohorts(valid, stats):
    """Reconcile the salary subset by segment, including suppressed samples."""
    groups = ["salary_currency", "salary_period", "salary_is_predicted"]
    expected = valid.groupBy(*groups).agg(F.countDistinct("posting_key").alias("n"))
    actual = stats.select(*groups, "valid_observation_count")
    return not (expected.exceptAll(actual).take(1) or actual.exceptAll(expected).take(1))
