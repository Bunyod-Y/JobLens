"""Negative probes use isolated sessions and disposable test Delta tables."""
from datetime import datetime, timezone
from unittest.mock import patch

from pyspark.sql import functions as F
from data_platform.gold import gold_service as svc, inputs, writer
from data_platform.gold.inputs import require, table
from data_platform.shared import permissions
from .safety import _disposable, stamp
from .snapshots import saved, rejected


def dictionaries(rid):
    _, spec, context, frames = saved(rid)
    svc._labels(frames, spec, context)
    ref = context["barrier"]["reference_us"]
    for key in ("role_aliases", "skill_dictionary"):
        original = frames[key]
        for defect, changed in {
            "missing": original.limit(0),
            "disabled": original.withColumn("is_enabled", F.lit(False)),
            "expired": original.withColumn("effective_to", F.timestamp_micros(
                F.lit(context["barrier"]["reference_us"]))),
            # A V1-only catalog must still exercise populated but mismatched input.
            # This sentinel exists only in this projection and is never persisted.
            "unaligned": original.where(F.col("dictionary_version") == spec.dictionary_version)
                                 .withColumn("dictionary_version", F.lit(-1))
        }.items():
            if defect == "unaligned":
                require(changed.take(1), "Empty mismatch probe")
            with rejected("Missing effective dictionary"):
                svc._labels({**frames, key: changed}, spec, context)
            print("GL-28 blocked", key, defect)


        # Anchor both boundaries to the pinned reference, without altering stored dictionaries.
        instant = F.timestamp_micros(F.lit(ref))
        active = original.where((F.col("dictionary_version") == spec.dictionary_version)
                                & F.col("is_enabled") & (F.col("effective_from") <= instant)
                                & (F.col("effective_to").isNull() | (instant < F.col("effective_to"))))
        if key == "role_aliases":
            active = active.where(F.col("role_id") == spec.role_id)
        bounded = active.withColumn("effective_from", instant).withColumn(
            "effective_to", F.timestamp_micros(F.lit(ref + 1)))
        earlier = {"barrier": dict(context["barrier"], reference_us=ref - 1)}
        with rejected("Missing effective dictionary"):
            svc._labels({**frames, key: bounded}, spec, earlier)
        svc._labels({**frames, key: bounded}, spec, context)  # inclusive start, end minus 1 us
        label = "canonical_role_name" if key == "role_aliases" else "canonical_skill_name"
        conflict = bounded.limit(1).withColumn(label, F.concat(F.col(label), F.lit(" conflict")))
        with rejected("Invalid or ambiguous facet dictionary"):
            svc._labels({**frames, key: bounded.unionByName(conflict)}, spec, context)
    return {"rejections": 12, "boundary_controls": 2}


def revocations(rid, blocked_id, next_spec):
    from .safety import fresh
    spark, spec, context, _ = saved(rid)
    require(next_spec.scope_id == spec.scope_id, "Wrong permission scope")
    fresh(spark, blocked_id, next_spec)
    source = spec.source_id
    right = "INTERNAL_ANALYTICS"
    original = table("metadata", "source_permissions")
    resolver = permissions._table
    copies = []
    for overlap in (False, True):
        # Preserve live grants for a positive control, then simulate a revocation only on this copy.
        copy = _disposable(spark, f"""SELECT source_id, permission_type, permission_id,
            permission_version, permission_status, evidence_reference, effective_from,
            effective_to, retention_days FROM {original} WHERE source_id='{source}'""")
        copies.append(copy)
        # Redirect live permission reads only. Redirecting table() would also change
        # the persisted inventory's expected names and mask the intended rejection.
        def live(session, bound):
            inputs.isolated()
            frames = {key: session.table(table("metadata", key))
                      for key in ("source_config", "country_config")}
            frames["source_permissions"] = session.table(copy)
            return inputs.authorize(frames, bound, datetime.now(timezone.utc))

        with (patch.object(inputs, "live_grants", live),
              patch.object(permissions, "_table", lambda k: copy if k == "source_permissions" else resolver(k))):
            require(svc.is_gold_ready(rid), "Positive permission control failed")
            if not overlap:
                spark.sql(f"DELETE FROM {copy} WHERE permission_type='{right}'").collect()
            spark.sql(f"""INSERT INTO {copy}
                SELECT '{source}', '{right}', concat('veto_', id), 1000+id,
                IF(id=11,'REVOKED','APPROVED'), 'mock',
                IF(id=11,current_timestamp(),timestamp'2000-01-01' + id * INTERVAL 1 DAY),
                IF(id=11,CAST(NULL AS TIMESTAMP),timestamp'2000-01-02' + id * INTERVAL 1 DAY),
                CAST(NULL AS INT) FROM range(1,12)""").collect()
            verdict = permissions.evaluate_source_permission(source, right, datetime.now(timezone.utc))
            require((verdict["decision"], verdict["permission_status"], verdict["reason"],
                     verdict["permission_id"]) == ("DENIED", "REVOKED", "active REVOKED record", None),
                    "Wrong revocation verdict")
            expected = ["APPROVED", "REVOKED"] if overlap else ["REVOKED"]
            require(sorted(r["permission_status"] for r in verdict["active_records"]) == expected,
                    "Unexpected active permission set")
            reason = "ambiguous active grant" if overlap else "Grant denied"
            with rejected(reason):
                inputs.live_grants(spark, spec)
            require(not svc.is_gold_ready(rid), "Revoked snapshot still ready")
            if not overlap:
                try:
                    svc.build_gold(blocked_id, next_spec)
                except svc.CaptureBlocked as exc:
                    require(str(exc.__cause__) == reason, "Unrelated capture failure")
                else:
                    raise AssertionError("Revocation failed to block capture")
                require(svc._run(spark, blocked_id).status == "BLOCKED"
                        and not svc.is_gold_ready(blocked_id), "BLOCKED run ready")
                from .snapshots import output
                require(not output(spark, blocked_id, "source_coverage").take(1), "Blocked write")
    require(inputs.live_grants(spark, spec) == context["grants"] and svc.is_gold_ready(rid),
            "Live authorization changed")
    return copies


def stale_skill(rid):
    """GL-27 pin a disposable stale relationship, then advance its head to a clean version."""
    from uuid import uuid4
    spark, spec, ctx, frames = saved(rid)
    pop, _, _ = svc._population(frames, spec, ctx)
    key = pop.select("posting_key").orderBy("posting_key").first()
    require(key is not None, "Populated fixture required")
    marker = "missing_" + uuid4().hex
    _, ids = svc._labels(frames, spec, ctx)
    require(not ids.where(F.col("skill_id") == marker).take(1), "Fixture collision")
    probe = _disposable(spark, "SELECT CAST(NULL AS STRING) posting_key, "
                        "CAST(NULL AS STRING) skill_id, 1 dictionary_version WHERE false")
    spark.sql(f"INSERT INTO {probe} VALUES (:k, :skill, 1)",
              args={"k": key.posting_key, "skill": marker}).collect()
    identity, version = stamp(spark, probe)
    spark.sql(f"DELETE FROM {probe} WHERE skill_id=:skill", args={"skill": marker}).collect()
    require(stamp(spark, probe)[0] == identity and not spark.table(probe).take(1), "Probe drift")
    stale = spark.read.option("versionAsOf", version).table(probe)
    require(stale.count() == 1, "Lost pinned skill")
    cols = ["posting_key", "skill_id", "dictionary_version"]
    mixed = frames["job_skills"].select(*cols).unionByName(stale)
    # Exercise the actual service guard without writing to a completed snapshot.
    with (patch.object(writer, "write_snapshot", side_effect=lambda s, r, n, df: df) as writes,
          patch.object(svc.dq, "record"), rejected("Stale skill evidence")):
        svc._materialize(spark, rid, spec, ctx, dict(frames, job_skills=mixed))
    require([c.args[2] for c in writes.call_args_list] == ["source_coverage"], "Unexpected writes")
    return dict(table=probe, version=version, identity=identity)


def lineage(rid):
    spark, spec, context, _ = saved(rid)
    name = table("metadata", "gold_build_inputs")
    copy = _disposable(spark, f"SELECT * FROM {name} WHERE run_id='{rid}'")
    require(spark.table(copy).count() == 13, "Incorrect dependency count")
    with patch.object(writer, "table", lambda layer, key:
                      copy if (layer, key) == ("metadata", "gold_build_inputs") else table(layer, key)):
        require(writer.restore_inputs(spark, rid) == (spec, context) and svc.is_gold_ready(rid),
                "Lineage control failed")
        spark.sql(f"UPDATE {copy} SET delta_version=delta_version+1 WHERE input_key='job_skills'").collect()
        with rejected("Incomplete, corrupt"):
            writer.restore_inputs(spark, rid)
        require(not svc.is_gold_ready(rid), "Tampered inventory accepted")
    require(svc.is_gold_ready(rid), "Original inventory lost readiness")
    return copy


def identities(rid):
    spark, _, context, frames = saved(rid)
    for k, expected in context["pins"].items():
        require(stamp(spark, inputs.dependencies()[k])[1] >= expected, "Missing Delta history")
        frames[k].limit(1).collect()
    # No replacement of shared tables. A second, separately created object simulates
    # catalog rebinding at the same Delta version, without any DROP or REPLACE.
    a = _disposable(spark, "SELECT 1 AS probe")
    b = _disposable(spark, "SELECT 1 AS probe")
    targets = {"job_skills": a}
    with patch.object(inputs, "dependencies", lambda: targets):
        original = inputs.identities(spark)
        pins = inputs.versions(spark)
        spark.sql(f"INSERT INTO {a} VALUES (2)").collect()
        require(spark.table(a).count() == 2 and inputs.read_pins(spark, pins)["job_skills"].count() == 1,
                "Pin followed head")
        targets["job_skills"] = b
        require(inputs.versions(spark) == pins and inputs.identities(spark) != original,
                "Equal-version identity swap went undetected")
    return a, b


def quarantine_clock(rid, posting_key):
    """Supplemental GL-26 control from the Phase 6G handoff, read-only."""
    from .snapshots import output
    spark, spec, _, frames = saved(rid)
    require(posting_key.startswith(f"{spec.source_id}:{spec.country_code}:"), "Wrong scope")
    resolved = spark.table(table("quarantine", "rejected_postings")).where(
        (F.col("posting_key") == posting_key) & F.col("bronze_reference").isNotNull()
        & (F.col("resolution_status") == "RESOLVED") & (F.col("resolved_at") <= spec.cutoff))
    day = "first_day"
    first = frames["posting_observations"].where(
        (F.col("source_id") == spec.source_id) & (F.col("observed_at") <= spec.cutoff)
    ).groupBy("posting_key").agg(F.to_date(F.min("observed_at")).alias(day))
    active = frames["job_postings_history"].where(
        (F.col("version_number") == 1) & (F.col("valid_from") <= spec.cutoff)
        & (F.col("record_status") == "ACTIVE") & (F.col("role_id") == spec.role_id))
    first = first.join(active.select("posting_key"), "posting_key")
    probe = resolved.join(first, "posting_key").where("first_day < to_date(resolved_at)")
    require(probe.take(1), "Need a resolved fixture seen before resolution day")
    counts = first.groupBy(day).agg(F.countDistinct("posting_key").alias("expected"))
    actual = output(spark, rid, "market_trends")
    match = actual.join(counts, actual.metric_date == counts.first_day).join(
        probe.select(day).distinct(), day)
    require(match.take(1) and not match.where(
        ~F.col("expected").eqNullSafe(F.col("first_observed_posting_count"))).take(1),
        "GL-26 first observation mismatch")
    return match.select(day, "expected", "first_observed_posting_count").collect()
