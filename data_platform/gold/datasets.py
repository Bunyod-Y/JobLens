"""Deterministic transformations on already authorized, pinned mock inputs."""
from datetime import date, datetime, time, timezone

from pyspark.sql import Window, functions as F

from data_platform.shared.checkpoint_manager import evaluate_coverage
from data_platform.silver.salary_parser import SALARY_PERIODS

ID = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}\z"
ORIGINS = {
    "mocksource": "example.invalid",
    "mock": "example.invalid",
    "test_publisher": "publisher.example",
}
# Adzuna's own links, exactly as received. Their terms forbid changing them.
ADZUNA_LINK = (r"^https://www\.adzuna\.co\.uk/jobs/(?:land/ad|details)/[0-9]+"
               r"\?(?:utm_medium|utm_source|se|v)=[A-Za-z0-9_.~%=-]*"
               r"(?:&(?:utm_medium|utm_source|se|v)=[A-Za-z0-9_.~%=-]*)*\z")


def link_policy(source_id):
    if source_id == "adzuna":
        return ADZUNA_LINK
    domain = ORIGINS[source_id].replace(".", r"\.")
    # No userinfo, alternate ports, encoded keys, fragments or arbitrary parameters.
    return rf"^https://{domain}/[A-Za-z0-9/_~.-]+(?:\?tracking=approved)?\z"


def _optional(name):
    text = F.regexp_replace(F.col(name), r"(?U)^[\s\uFEFF]+|[\s\uFEFF]+$", "")
    return F.when(text != "", text)


def _fits(col, limit):
    # Browser string lengths are UTF-16 code units.
    return F.length(F.encode(col, "UTF-16LE")) <= 2 * limit


def _period(df, spec):
    day = F.to_date("published_at")
    return df.where((day >= F.lit(spec.period_start).cast("date")) &
                    (day < F.lit(spec.period_end).cast("date")))


def _dimensions(spec):
    return [F.lit(spec.snapshot_id).alias("snapshot_id"),
            F.lit(spec.period_start).cast("date").alias("period_start"),
            F.lit(spec.period_end).cast("date").alias("period_end"),
            F.lit(spec.country_code).alias("country_code"),
            F.lit(spec.role_id).alias("role_id")]


def eligible(postings, spec):
    """Only current classifications. The service verifies scope-wide uniqueness."""
    prefix = f"{spec.source_id}:{spec.country_code}:"
    return postings.where(
        (F.col("source") == spec.source_id) & (F.col("country_code") == spec.country_code)
        & (F.col("record_status") == "ACTIVE") & (F.col("role_id") == spec.role_id)
        & (F.col("dictionary_version") == spec.dictionary_version)
        & (F.col("last_seen_at") <= F.lit(spec.cutoff))
        & F.col("posting_key").startswith(prefix)
        & (F.length(F.trim(F.substring("posting_key", len(prefix) + 1, 2147483647))) > 0))


def _skills(skills, spec):
    return skills.where(F.col("dictionary_version") == spec.dictionary_version).select(
        "posting_key", "skill_id").distinct()


def job_explorer(population, skills, spec):
    """Conservative link allowlist per source. Preserve authorized link bytes."""
    policy = link_policy(spec.source_id)
    grouped = _skills(skills, spec).groupBy("posting_key").agg(
        F.sort_array(F.collect_set("skill_id")).alias("skill_ids"))
    cards = population.join(grouped, "posting_key", "left").select(
        "posting_key", _optional("job_title").alias("title"),
        _optional("company_name").alias("company"), _optional("location_name").alias("location"),
        F.col("country_code").alias("country"), "role_id",
        F.when(F.col("work_mode").isin("remote", "hybrid", "onsite"),
               F.col("work_mode")).alias("mode"),
        "published_at", F.coalesce("skill_ids", F.array().cast("array<string>")).alias("skill_ids"),
        "source", F.col("original_url").alias("source_url"))
    cards = cards.where(
        _fits("title", 240) & _fits("company", 240) & _fits("posting_key", 512)
        & (F.col("location").isNull() | _fits("location", 240))
        & (F.col("posting_key") == _optional("posting_key"))
        & F.col("source_url").rlike(policy) & _fits("source_url", 2048)
        & (F.col("published_at") <= F.lit(spec.cutoff))
        & (F.year("published_at").between(1, 9999))
        & F.forall("skill_ids", lambda x: x.rlike(ID)))
    cards = cards.withColumn("published_at", F.date_trunc("millisecond", "published_at"))
    order = Window.orderBy(F.desc("published_at"), F.encode("posting_key", "UTF-16BE"))
    return cards.select(F.lit(spec.snapshot_id).alias("snapshot_id"),
                        (F.row_number().over(order) - 1).cast("long").alias("row_id"), "*")


def filter_options(cards, labels):
    groups = F.create_map(
        F.lit("role"), F.array("role_id"), F.lit("country"), F.array("country"),
        F.lit("mode"), F.array("mode"), F.lit("skill"), F.col("skill_ids"))
    values = cards.select("snapshot_id", "row_id", F.explode(groups).alias("facet", "ids")).select(
        "snapshot_id", "row_id", "facet", F.explode("ids").alias("value")).dropna(subset=["value"])
    index = values.groupBy("snapshot_id", "facet", "value").agg(
        F.sort_array(F.collect_set("row_id")).alias("row_ids"))
    order = Window.partitionBy("snapshot_id", "facet").orderBy("label", "value")
    return index.join(labels.distinct(), ["facet", "value"], "left").select(
        "snapshot_id", "facet", "value", "label", (F.row_number().over(order) - 1).alias("sort_order"),
        F.lit(None).cast("string").alias("translation_key"), "row_ids")


def homepage_metrics(population, spec):
    company = F.lower(_optional("normalized_company_name"))
    return population.agg(
        F.countDistinct("posting_key").alias("posting_count"),
        F.countDistinct(F.when(company != "unknown", company)).alias("company_count")
    ).select(F.lit(spec.snapshot_id).alias("snapshot_id"), F.lit(spec.scope_id).alias("scope_id"),
             F.lit(spec.country_code).alias("country_code"), F.lit(spec.role_id).alias("role_id"), "*")


def skill_demand(population, skills, skill_ids, spec):
    keys = _period(population.where(F.col("dictionary_version") == spec.dictionary_version),
                   spec).select("posting_key").distinct()
    if "dictionary_version" in skill_ids.columns:
        skill_ids = skill_ids.where(F.col("dictionary_version") == spec.dictionary_version)
    denominator = keys.agg(F.count("*").alias("eligible_posting_count"))
    counts = keys.join(_skills(skills, spec), "posting_key").groupBy("skill_id").agg(
        F.countDistinct("posting_key").alias("posting_count_with_skill"))
    result = skill_ids.select("skill_id").distinct().join(counts, "skill_id", "left").fillna(
        {"posting_count_with_skill": 0}).crossJoin(denominator)
    return result.select(*_dimensions(spec), "skill_id", "posting_count_with_skill",
                         "eligible_posting_count", F.try_divide(
                             "posting_count_with_skill", "eligible_posting_count"
                         ).cast("decimal(12,8)").alias("demand_ratio"),
                         F.lit(spec.dictionary_version).alias("dictionary_version"))


def valid_salaries(population, spec):
    # Silver uses DECIMAL(12,2). Reject non-finite/out-of-range inputs too.
    return _period(population, spec).where(
        (F.col("salary_is_valid") == F.lit(True))
        & F.col("salary_min").between(0.01, 9999999999.99)
        & F.col("salary_max").between(0.01, 9999999999.99)
        & (F.col("salary_max") >= F.col("salary_min"))
        & F.col("salary_currency").rlike(r"^[A-Z]{3}\z")
        & F.col("salary_period").isin(*SALARY_PERIODS))


def salary_statistics(population, spec):
    segment = ["salary_currency", "salary_period", "salary_is_predicted"]
    values = valid_salaries(population, spec).where("salary_is_predicted IS NOT NULL").select(
        "posting_key", *segment, ((F.col("salary_min") + F.col("salary_max")) / 2).alias("mid")).distinct()
    stats = values.groupBy(*segment).agg(
        F.countDistinct("posting_key").alias("valid_observation_count"),
        F.expr("percentile(mid, array(0.25D, 0.5D, 0.75D))").alias("quantiles"))
    enough = F.col("valid_observation_count") >= 10
    return stats.select(*_dimensions(spec), *segment, "valid_observation_count",
                        *[F.when(enough, F.col("quantiles")[i]).cast("decimal(18,2)").alias(name)
                          for i, name in enumerate(("salary_p25", "salary_median", "salary_p75"))],
                        (~enough).alias("is_suppressed"))

def market_trends(history, observations, spec, complete):
    """History enriched with pinned current publication time, never skill history."""
    first = history.where(F.col("valid_from") <= F.lit(spec.cutoff)).withColumn(
        "rn", F.row_number().over(Window.partitionBy("posting_key").orderBy("valid_from", "version_number"))
    ).where((F.col("rn") == 1) & (F.col("role_id") == spec.role_id)
            & (F.col("record_status") == "ACTIVE")
            & F.col("posting_key").startswith(f"{spec.source_id}:{spec.country_code}:"))
    seen = observations.where((F.col("source_id") == spec.source_id)
                              & (F.col("observed_at") <= F.lit(spec.cutoff))).groupBy("posting_key").agg(
        F.min("observed_at").alias("first_seen"))
    facts = first.join(seen, "posting_key", "left")
    days = history.sparkSession.range(1).select(F.explode(F.sequence(
        F.lit(spec.period_start).cast("date"), F.date_sub(F.lit(spec.period_end).cast("date"), 1)
    )).alias("metric_date"))
    measures = {"published_posting_count": "published_at", "first_observed_posting_count": "first_seen"}
    for name, clock in measures.items():
        counts = facts.groupBy(F.to_date(clock).alias("metric_date")).agg(
            F.countDistinct("posting_key").alias(name))
        days = days.join(counts, "metric_date", "left")
        if complete:
            days = days.fillna({name: 0})
    return days.select(F.lit(spec.snapshot_id).alias("snapshot_id"), "metric_date",
                       F.lit(spec.country_code).alias("country_code"), F.lit(spec.role_id).alias("role_id"),
                       *measures, F.lit(complete).alias("coverage_complete"))


def coverage_decision(spec, evidence):
    required = ("window_start", "window_end", "completed_pages", "retrieved_records",
                "requests_ok", "last_complete_at")
    if (any(evidence.get(k) is None for k in required) or spec.planned_pages is None
            or spec.source_reported_total is None or spec.stable_total is None):
        return "UNKNOWN", "missing_evidence"
    start = datetime.combine(date.fromisoformat(spec.period_start), time.min, timezone.utc)
    end = datetime.combine(date.fromisoformat(spec.period_end), time.min, timezone.utc)
    if not (evidence["window_start"] <= start < end <= evidence["window_end"] <= spec.cutoff):
        return "PARTIAL", "window_gap"
    if (spec.planned_pages > 0 and spec.source_reported_total == 0 and spec.stable_total is True
            and evidence["requests_ok"] is True and evidence["retrieved_records"] == 0
            and evidence["completed_pages"] == spec.planned_pages):
        return "COMPLETE", "verified_empty"
    d = evaluate_coverage(spec.planned_pages, evidence["completed_pages"],
                          spec.source_reported_total, evidence["retrieved_records"],
                          evidence["requests_ok"] is True, not spec.stable_total)
    if d["can_advance"] and (evidence["completed_pages"] != spec.planned_pages or
                             evidence["retrieved_records"] != spec.source_reported_total):
        return "PARTIAL", "plan_mismatch"
    return ("PARTIAL" if d["coverage"] == "EMPTY" else d["coverage"]), d["reason"]


def source_coverage(spark, spec, evidence):
    status, reason = coverage_decision(spec, evidence)
    fields = dict(snapshot_id=spec.snapshot_id, source_id=spec.source_id, scope_id=spec.scope_id,
                  country_code=spec.country_code, role_id=spec.role_id,
                  bronze_run_id=spec.bronze_run_id, silver_run_id=spec.silver_run_id)
    cols = [F.lit(v).alias(k) for k, v in fields.items()]
    cols += [F.lit(evidence.get(k)).cast("timestamp").alias(k)
             for k in ("window_start", "window_end", "last_complete_at")]
    return spark.range(1).select(
        *cols, F.lit(spec.planned_pages).cast("int").alias("planned_pages"),
        F.lit(evidence.get("completed_pages")).cast("int").alias("completed_pages"),
        F.lit(spec.source_reported_total).cast("bigint").alias("source_reported_total"),
        F.lit(evidence.get("retrieved_records")).cast("bigint").alias("retrieved_records"),
        F.lit(status).alias("coverage_status"), F.lit(status == "COMPLETE").alias("coverage_complete"),
        F.lit(reason).alias("reason_code"))
