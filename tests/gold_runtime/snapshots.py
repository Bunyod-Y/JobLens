"""Real test Delta reads, scoped Gold writes and read-only replay checks."""
from contextlib import contextmanager
from unittest.mock import patch

from pyspark.sql import functions as F
from data_platform.gold import gold_service as svc, inputs, writer, datasets
from data_platform.gold.context import snapshot_id
from data_platform.gold.inputs import require, table
from .safety import GOLD, fresh, stamp, test_versions


@contextmanager
def rejected(reason):
    try:
        yield
    except ValueError as exc:
        require(reason in str(exc), f"Unexpected rejection: {exc}")
    else:
        raise AssertionError("Expected rejection: " + reason)


def saved(rid):
    snapshot_id(rid)
    spark = svc._session()
    result = writer.restore_inputs(spark, rid)
    require(result and len(result[1]["pins"]) == 13, "Missing input evidence")
    spec, context = result
    require(spec.dictionary_version == 1 and spec.bind(rid) == spec, "Pilot mismatch")
    require(inputs.identities(spark) == context["identities"], "Input identity drift")
    require(svc.is_gold_ready(rid), "Run must be ready")
    return spark, spec, context, inputs.read_pins(spark, context["pins"])


def output(spark, rid, key, version=None):
    require(key in GOLD, "Unknown dataset")
    name = table("gold", key)
    if version is None:
        df = spark.table(name)
    else:
        require(stamp(spark, name)[0] == version[0], "Output table replaced")
        df = spark.read.option("versionAsOf", version[1]).table(name)
    return df.where(F.col("snapshot_id") == snapshot_id(rid))


def reconcile(rid, plans=False):
    """Run real transformation and DQ logic with a read-only persistence adapter."""
    spark, spec, context, frames = saved(rid)
    observed = {}

    def readback(session, run, name, candidate):
        require(run == rid and name not in observed, "Unexpected materialization")
        if plans:
            print("GL-46", name)
            candidate.explain(mode="formatted")
        actual = output(session, run, name).select(*candidate.columns)
        observed[name] = actual.limit(2001).count()
        require(observed[name] <= 2000, "Output exceeds pilot bound")
        return actual

    def check(session, run, name, success, *args):
        require(run == rid and success, f"Reconciliation failed for {name}")

    with patch.object(writer, "write_snapshot", readback), patch.object(svc.dq, "record", check):
        svc._materialize(spark, rid, spec, context, frames)
    require(set(observed) == set(GOLD), "Incomplete seven-table reconciliation")
    return observed


def build(rid, spec):
    spark = svc._session()
    spec = fresh(spark, rid, spec)
    result = svc.build_gold(rid, spec)
    require(result["ready"] and svc.is_gold_ready(rid), "Build not ready")
    return result


def changed(previous, rid, spec, late_key, flip_key):
    """After upstream fixture B, require a new historical event and a real role change."""
    spark, old, _, prior = saved(previous)
    require(old.scope_id == spec.scope_id and old.cutoff <= spec.cutoff, "Unrelated snapshots")
    current = {k: spark.table(n) for k, n in inputs.dependencies().items()}
    inputs.live_grants(spark, spec.bind(rid))
    prefix = f"{old.source_id}:{old.country_code}:"
    require(all(k.startswith(prefix) for k in (late_key, flip_key)), "Wrong fixture scope")

    def history(frames):
        return frames["job_postings_history"].where(F.col("posting_key") == late_key).select(
            "valid_from", "valid_to", "business_hash")

    def role(frames):
        row = inputs.one(frames["job_postings"].where(F.col("posting_key") == flip_key),
                         "Missing role fixture")
        return row.role_id == spec.role_id and row.record_status == "ACTIVE"

    def evidence(frames):
        prior_events = history(prior).select("valid_from", "business_hash")
        new_events = history(frames).select("valid_from", "business_hash").exceptAll(prior_events)
        latest = prior_events.agg(F.max("valid_from").alias("latest"))
        require(new_events.crossJoin(latest).where("valid_from < latest").take(1),
                "GL-13 missing late version")
        require(not history(frames).where("valid_to <= valid_from").take(1), "Broken history")
        require(role(prior) != role(frames), "GL-40 missing role flip")

    evidence(current)
    before = test_versions(spark)
    build(rid, spec)
    evidence(saved(rid)[3])
    for key in GOLD:
        prior_df = output(spark, previous, key, before[table("gold", key)])
        now = output(spark, previous, key)
        require(not prior_df.exceptAll(now).take(1) and not now.exceptAll(prior_df).take(1),
                f"Previous snapshot mutated in {key}")
    return reconcile(previous), reconcile(rid, plans=True)


def terminal(rid):
    spark, spec, _, _ = saved(rid)
    before = test_versions(spark)
    for key in GOLD:
        with rejected("Immutable or unowned build"):
            writer.write_snapshot(spark, rid, key, output(spark, rid, key))
    require(before == test_versions(spark), "GL-42 terminal write committed")
    for args in ((rid,), (rid, spec)):
        result = svc.build_gold(*args)
        require(result["recovery"] and result["ready"], "Terminal replay not ready")
    require(before == test_versions(spark), "GL-43 replay committed")
    return before


def empty(rid, spec):
    require(spec.source_reported_total == 0 and spec.stable_total is True and spec.planned_pages,
            "A positive verified empty plan is required")
    build(rid, spec)
    spark, spec, context, frames = saved(rid)
    counts = reconcile(rid)
    require(counts["job_explorer"] == 0 and
            output(spark, rid, "homepage_metrics").first().posting_count == 0,
            "Nonempty fixture")
    evidence = inputs.coverage_evidence(frames, spec, context["barrier"])
    require(datasets.coverage_decision(spec, evidence) == ("COMPLETE", "verified_empty"),
            "No proven empty window")
    from dataclasses import replace
    from datetime import date

    days = (date.fromisoformat(spec.period_end) - date.fromisoformat(spec.period_start)).days
    actual = output(spark, rid, "market_trends")
    require(actual.count() == days and not actual.where(
        "NOT coverage_complete OR NOT (published_posting_count <=> 0) OR "
        "NOT (first_observed_posting_count <=> 0)").take(1), "Expected daily zero counts")
    _, history, observations = svc._population(frames, spec, context)
    cases = [
        ("UNKNOWN", spec, {}, "UNKNOWN", "missing_evidence"),
        ("FAILED", spec, dict(evidence, requests_ok=False), "PARTIAL", "request_failure"),
        ("PARTIAL", spec, dict(evidence, window_start=spec.cutoff), "PARTIAL", "window_gap"),
        ("NO_DATA", replace(spec, planned_pages=0, stable_total=False),
         dict(evidence, completed_pages=0), "PARTIAL", "no_pages_planned"),
        ("ZERO", replace(spec, planned_pages=0), dict(evidence, completed_pages=0),
         "PARTIAL", "no_pages_planned")]
    for case, plan, ev, status, reason in cases:
        frame = datasets.source_coverage(spark, plan, ev)
        result = frame.first()
        require((result.coverage_status, result.reason_code, result.coverage_complete) ==
                (status, reason, False) and not svc.dq.reconcile("source_coverage", frame, frame),
                f"Unexpected {case} coverage")
        trends = datasets.market_trends(history, observations, plan, result.coverage_complete)
        require(trends.count() == days and not trends.where(
            "coverage_complete OR published_posting_count IS NOT NULL OR "
            "first_observed_posting_count IS NOT NULL").take(1), "False zero on incomplete window")
    return counts


def incomplete(rid, populated_spec, case="PARTIAL"):
    """Persist a failed negative test. Only the FAILED case injects a request veto."""
    from dataclasses import replace
    from contextlib import nullcontext
    spark = svc._session()
    require(populated_spec.source_reported_total > 0 and 0 < populated_spec.planned_pages < 20,
            "Use an approved populated plan below the page cap")
    plans = {
        "PARTIAL": (dict(planned_pages=populated_spec.planned_pages + 1), "PARTIAL", "pages_missing"),
        "UNKNOWN": (dict(stable_total=None), "UNKNOWN", "missing_evidence"),
        "NO_DATA": (dict(planned_pages=0, stable_total=False), "PARTIAL", "no_pages_planned"),
        "FAILED": ({}, "PARTIAL", "request_failure"),
    }
    changes, status, reason = plans[case]
    spec = fresh(spark, rid, replace(populated_spec, **changes))
    read = inputs.coverage_evidence

    def veto(*args):
        return dict(read(*args), requests_ok=False)

    with (patch.object(inputs, "coverage_evidence", veto) if case == "FAILED" else nullcontext()):
        try:
            svc.build_gold(rid, spec)
        except svc.dq.CriticalFailure as exc:
            require(str(exc) == "Critical Gold failure: source_coverage", "Wrong failure")
        else:
            raise AssertionError("Incomplete coverage did not block the build")
    result = inputs.one(output(spark, rid, "source_coverage"), "Missing failed coverage")
    require(svc._run(spark, rid).status == "FAILED" and not svc.is_gold_ready(rid)
            and (result.coverage_status, result.reason_code, result.coverage_complete) ==
            (status, reason, False), "Incomplete coverage was not persisted as a failure")
    require(all(not output(spark, rid, key).take(1) for key in GOLD if key != "source_coverage"),
            "Downstream rows after failed coverage")
    return status, reason
