"""Single-writer, test-only Gold orchestration. No publication path."""
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from data_platform.config import settings
from data_platform.quality import gold_checks as dq
from data_platform.shared import run_manager as rm
from . import datasets as ds, inputs, ownership, writer
from .context import snapshot_id
from .inputs import one, require, table


def _session():
    inputs.isolated()
    spark = SparkSession.getActiveSession()
    require(spark is not None and spark.conf.get("spark.sql.session.timeZone") == "UTC",
            "An active UTC test Spark session is required")
    return spark


def _run(spark, run_id):
    sid = snapshot_id(run_id)
    return one(spark.table(table("metadata", "pipeline_runs")).where(
        (F.col("run_id") == run_id) | (F.col("snapshot_id") == sid)), "Ambiguous run identity")


def _registry(spark, run_id):
    return spark.table(table("metadata", "snapshot_registry")).where(
        (F.col("snapshot_id") == snapshot_id(run_id)) | (F.col("run_id") == run_id))


def _register(spark, run_id, spec):
    sid = spec.snapshot_id
    ownership.assert_owner(spark, run_id)
    spark.sql(f"""
        UPDATE {table('metadata', 'pipeline_runs')} SET snapshot_id='{sid}',
          dictionary_version={spec.dictionary_version}, transformation_version=1
        WHERE run_id='{run_id}' AND status='CREATED' AND snapshot_id IS NULL
    """)
    require(_run(spark, run_id).snapshot_id == sid, "Run binding conflict")
    ownership.assert_owner(spark, run_id)
    target = table("metadata", "snapshot_registry")
    spark.sql(f"""
        MERGE INTO {target} t USING (SELECT '{sid}' snapshot_id) s
        ON t.snapshot_id=s.snapshot_id
        WHEN NOT MATCHED THEN INSERT
          (snapshot_id, run_id, schema_version, source_scope, snapshot_status, created_at, updated_at)
        VALUES (s.snapshot_id, '{run_id}', 1, '{spec.scope_id}', 'BUILDING',
                current_timestamp(), current_timestamp())
    """)
    _verify_registry(spark, run_id, spec)


def _verify_registry(spark, run_id, spec):
    row = one(_registry(spark, run_id), "Missing or duplicate snapshot")
    require(row.run_id == run_id and row.snapshot_id == spec.snapshot_id and row.schema_version == 1
            and row.source_scope == spec.scope_id and row.snapshot_status == "BUILDING"
            and row.published_at is None and row.validated_at is None, "Snapshot lifecycle conflict")


def _labels(frames, spec, context):
    ref = F.timestamp_micros(F.lit(context["barrier"]["reference_us"]))
    active = (F.col("is_enabled") & (F.col("dictionary_version") == spec.dictionary_version)
              & (F.col("effective_from") <= ref)
              & (F.col("effective_to").isNull() | (F.col("effective_to") > ref)))
    roles = frames["role_aliases"].where(active & (F.col("role_id") == spec.role_id))
    skills = frames["skill_dictionary"].where(active)
    countries = frames["country_config"].where(
        (F.col("source_id") == spec.source_id) & (F.col("country_code") == spec.country_code))
    require(roles.take(1) and skills.take(1), "Missing effective dictionary")
    modes = roles.sparkSession.sql("""
        SELECT * FROM VALUES ('mode','remote','Remote'), ('mode','hybrid','Hybrid'),
        ('mode','onsite','On-site') AS modes(facet,value,label)
    """)
    labels = modes
    for frame, facet, key, label in (
        (roles, "role", "role_id", "canonical_role_name"),
        (skills, "skill", "skill_id", "canonical_skill_name"),
        (countries, "country", "country_code", "country_name"),
    ):
        labels = labels.unionByName(frame.select(F.lit(facet).alias("facet"),
                                                 F.col(key).alias("value"), F.col(label).alias("label")))
    labels = labels.distinct()
    require(not labels.where(~F.col("value").rlike(ds.ID)).take(1)
            and not labels.groupBy("facet", "value").count().where("count > 1").take(1),
            "Invalid or ambiguous facet dictionary")
    return labels, skills.select("skill_id").distinct()


def _population(frames, spec, context, complete=False):
    current = frames["job_postings"].where(
        (F.col("source") == spec.source_id) & (F.col("country_code") == spec.country_code))
    prefix = spec.source_id + ":" + spec.country_code + ":"
    invalid = ((F.col("dictionary_version") != spec.dictionary_version)
               | (F.col("transformation_version") != context["barrier"]["silver_version"])
               | (F.col("last_seen_at") > F.lit(spec.cutoff))
               | (F.col("first_seen_at") > F.col("last_seen_at"))
               | (F.trim("source_job_id") == "")
               | (F.col("posting_key") != F.concat(F.lit(prefix), F.col("source_job_id"))))
    require(not current.where(invalid).take(1)
            and not current.groupBy("posting_key").count().where("count > 1").take(1),
            "Conflicting current state, stale classifications or invalid identity")
    history = frames["job_postings_history"].where(F.col("posting_key").startswith(prefix))
    open_states = history.where("is_current AND valid_to IS NULL").select("posting_key", "business_hash")
    business = current.select("posting_key", "business_hash")
    require(not business.exceptAll(open_states).take(1) and not open_states.exceptAll(business).take(1),
            "History/current mismatch")
    history = history.join(current.select("posting_key", "published_at"), "posting_key")
    observations = frames["posting_observations"].where(
        (F.col("source_id") == spec.source_id) & F.col("posting_key").startswith(prefix))
    observed = observations.where(F.col("observed_at") <= F.lit(spec.cutoff))
    require(not current.join(observed, "posting_key", "left_anti").take(1),
            "Missing authoritative observation")
    require(not history.where(F.col("valid_from") > F.lit(spec.cutoff)).take(1),
            "History beyond cutoff")
    listed = ds.eligible(current, spec)
    if complete:
        # A posting that a complete fetch did not return any more is closed or too old: it leaves
        # the listings. An incomplete fetch proves nothing, so then nothing is removed.
        listed = listed.join(observed.where(F.col("run_id") == spec.bronze_run_id).select("posting_key"),
                             "posting_key", "left_semi")
    return listed, history, observed


def _materialize(spark, run_id, spec, context, frames):
    def persist(name, candidate, cohort_check=None):
        actual = writer.write_snapshot(spark, run_id, name, candidate)
        valid = dq.reconcile(name, candidate, actual)
        if valid and cohort_check is not None:
            valid = cohort_check(actual)
        dq.record(spark, run_id, name, valid, actual.count())
        return actual

    evidence = inputs.coverage_evidence(frames, spec, context["barrier"])
    coverage = persist("source_coverage", ds.source_coverage(spark, spec, evidence))
    complete = coverage.first().coverage_complete
    labels, skill_ids = _labels(frames, spec, context)
    population, history, observations = _population(frames, spec, context, complete)
    skills = frames["job_skills"].where(
        F.col("dictionary_version") == spec.dictionary_version
    ).join(population.select("posting_key"), "posting_key")
    require(not skills.join(skill_ids, "skill_id", "left_anti").take(1), "Stale skill evidence")
    cards = persist("job_explorer", ds.job_explorer(population, skills, spec))
    persist("filter_options", ds.filter_options(cards, labels),
            lambda output: dq.display_membership(cards, output))
    received = population.select("posting_key").distinct().count()
    period_count = ds._period(population, spec).select("posting_key").distinct().count()
    persist("homepage_metrics", ds.homepage_metrics(population, spec),
            lambda output: output.count() == 1 and output.first().posting_count == received)
    persist("skill_demand", ds.skill_demand(population, skills, skill_ids, spec),
            lambda output: not output.where(F.col("eligible_posting_count") != period_count).take(1))
    persist("market_trends", ds.market_trends(history, observations, spec, complete))
    unknown = ds.valid_salaries(population, spec).where("salary_is_predicted IS NULL").select(
        "posting_key").distinct().count()
    dq.record(spark, run_id, "salary_statistics", True, unknown, "GDQ-UNKNOWN-PREDICTION")
    valid = ds.valid_salaries(population, spec).where("salary_is_predicted IS NOT NULL")
    persist("salary_statistics", ds.salary_statistics(population, spec),
            lambda output: dq.salary_cohorts(valid, output))
    displayed = cards.count()
    dq.record(spark, run_id, "job_explorer", True, received - displayed, "GDQ-DISPLAY-EXCLUSIONS")
    return received, displayed


def is_gold_ready(run_id):
    """Internal readiness only. Missing or unreadable evidence cannot authorize use."""
    try:
        spark = _session()
        run = _run(spark, run_id)
        if run.status != "SUCCESS" or run.pipeline_name != "gold_core":
            return False
        spec, context = writer.restore_inputs(spark, run_id)
        _verify_registry(spark, run_id, spec)
        return (run.run_id == run_id and run.snapshot_id == spec.snapshot_id
                and run.environment == settings.ENVIRONMENT and run.dictionary_version == spec.dictionary_version
                and run.source_id == spec.source_id and run.country_code == spec.country_code
                and run.role_id == "gold"
                and run.transformation_version == 1 and run.completed_at is not None
                and inputs.live_grants(spark, spec) == context["grants"]
                and dq.complete(spark, run_id) and ownership.settled(spark, run_id))
    except Exception:
        return False


class CaptureBlocked(RuntimeError):
    """Run manager durably recorded the pre-write rejection."""


def build_gold(run_id, spec=None):
    """Build one mock scope. Recover a captured run with build_gold(run_id)."""
    sid = snapshot_id(run_id)
    spark = _session()
    saved = writer.restore_inputs(spark, run_id)
    if saved and _run(spark, run_id).status == "SUCCESS":
        if spec is not None and spec.bind(run_id) != saved[0]:
            raise rm.RunConflictError("Conflicting Gold recovery parameters")
        require(is_gold_ready(run_id), "Successful run has lost readiness evidence")
        return dict(run_id=run_id, snapshot_id=sid, recovery=True, ready=True)
    if not saved:
        require(spec is not None, "Initial capture needs BuildSpec")
        spec = spec.bind(run_id)
    with ownership.exclusive(spark, run_id) as claim:
        try:
            # Never use a pre-acquisition read to decide whether to write.
            prepared = _prepare(spark, run_id, spec)
        except Exception:
            claim.release(spark)  # read-only preflight
            raise
        try:
            result = _execute(spark, run_id, *prepared)
        except (CaptureBlocked, dq.CriticalFailure):
            claim.release(spark)  # terminal writes returned successfully
            raise
    require(is_gold_ready(run_id), "Final Gold readiness failed")
    return result


def _prepare(spark, run_id, spec):
    saved = writer.restore_inputs(spark, run_id)
    if saved:
        prior, context = saved
        if spec is not None and spec.bind(run_id) != prior:
            raise rm.RunConflictError("Conflicting Gold recovery parameters")
        spec = prior
    else:
        require(spec is not None, "Initial capture needs BuildSpec")
        spec = spec.bind(run_id)
        require(spec.cutoff <= datetime.now(timezone.utc), "Future cutoff")
    runs = spark.table(table("metadata", "pipeline_runs"))
    require(not runs.where((F.col("pipeline_name") == "gold_core")
                           & (F.col("run_id") != run_id)
                           & F.col("status").isin("CREATED", "RUNNING")).take(1),
            "Another Gold build is in progress")
    existing = runs.where((F.col("run_id") == run_id) |
                          (F.col("snapshot_id") == spec.snapshot_id)).take(2)
    if saved:
        require(len(existing) == 1 and existing[0].status in ("CREATED", "RUNNING"),
                "Terminal or missing owner, retry as read-only replay")
    else:
        require(not existing or (len(existing) == 1 and existing[0].status == "CREATED"
                                and existing[0].snapshot_id is None),
                "Lost input context or terminal run")
    return spec, saved, bool(existing)


def _execute(spark, run_id, spec, saved, existing):
    sid = spec.snapshot_id
    ownership.assert_owner(spark, run_id)
    if saved:
        context = saved[1]
    if not existing:
        rm.initialize_run("gold_core", "MANUAL", spec.source_id, spec.country_code,
                          "gold", run_id=run_id)
    run = _run(spark, run_id)
    require(run.environment == settings.ENVIRONMENT and run.run_id == run_id and run.pipeline_name == "gold_core"
            and run.source_id == spec.source_id and run.country_code == spec.country_code
            and run.role_id == "gold", "Gold owner mismatch")
    result = {"run_id": run_id, "snapshot_id": sid, "recovery": bool(saved)}
    require(run.status in ("CREATED", "RUNNING"), "Terminal Gold run")
    if not saved:
        require(run.status == "CREATED" and run.snapshot_id is None and not _registry(spark, run_id).take(1),
                "Cannot recapture lost context")
        try:
            context = inputs.capture(spark, spec)
        except Exception as exc:
            ownership.assert_owner(spark, run_id)
            rm.block_run(run_id, "GOLD_CAPTURE_BLOCKED")
            raise CaptureBlocked("Gold capture blocked") from exc
        writer.save_inputs(spark, run_id, spec, context)
    require(writer.restore_inputs(spark, run_id) == (spec, context), "Inventory readback failed")
    if run.status == "CREATED":
        _register(spark, run_id, spec)
        ownership.assert_owner(spark, run_id)
        rm.update_run_status(run_id, "RUNNING")
    _verify_registry(spark, run_id, spec)
    try:
        return _finish(spark, run_id, spec, context, result)
    except dq.CriticalFailure:
        # A proven violation is terminal. Transport/Delta errors remain replayable.
        ownership.assert_owner(spark, run_id)
        rm.finalize_run(run_id, "FAILED", {}, error_code="GOLD_CRITICAL_DQ")
        spark.sql(f"""
            UPDATE {table('metadata', 'snapshot_registry')} SET snapshot_status='FAILED',
              updated_at=current_timestamp(), error_code='GOLD_CRITICAL_DQ'
            WHERE snapshot_id='{sid}' AND run_id='{run_id}' AND snapshot_status='BUILDING'
        """)
        raise


def _finish(spark, run_id, spec, context, result):
    dq.record(spark, run_id, "dependencies", inputs.identities(spark) == context["identities"])
    dq.record(spark, run_id, "authorization", inputs.live_grants(spark, spec) == context["grants"])
    frames = inputs.read_pins(spark, context["pins"])
    dq.record(spark, run_id, "upstream", inputs.upstream(frames, spec) == context["barrier"])
    received, displayed = _materialize(spark, run_id, spec, context, frames)
    require(writer.restore_inputs(spark, run_id) == (spec, context)
            and inputs.identities(spark) == context["identities"]
            and inputs.live_grants(spark, spec) == context["grants"] and dq.complete(spark, run_id),
            "Gold readiness evidence missing")
    _verify_registry(spark, run_id, spec)
    ownership.assert_owner(spark, run_id)
    rm.finalize_run(run_id, "SUCCESS", {"records_received": received, "records_inserted": displayed})
    return dict(result, ready=True, posting_count=received, card_count=displayed)
