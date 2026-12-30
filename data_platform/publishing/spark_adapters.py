"""Spark-backed ports over the existing Gold and permission modules.

Written against those modules as they are and exercised with mocked sessions
only: no Databricks run and no Delta table backs these adapters in this
phase. They issue SQL text with named parameters, read exactly the two
approved Gold tables and change no shared behaviour. pyspark is imported
lazily, so the rest of the package stays importable without it.

Both adapters go through gold_service._session(), which requires an active
UTC session and isolated test defaults in every settings copy. They therefore
work for test rehearsals only, like the Gold layer they read.
"""
from .authorization import DENIED, GRANTED, PermissionAuthority
from .canonical import epoch_micros
from .errors import PublicationBlocked
from .gold_source import GoldSnapshotSource, approved_dataset
from .model import FacetOption, GoldLineage, GoldSnapshot, Grant, JobCard

# published_at leaves Spark as epoch microseconds: collected timestamps would
# depend on the client time zone.
JOBS_SQL = ("SELECT row_id, posting_key, title, company, location, country, role_id, mode, "
            "unix_micros(published_at) AS published_at_us, skill_ids, source, source_url "
            "FROM {table} WHERE snapshot_id = :snapshot ORDER BY row_id")
FACETS_SQL = ("SELECT facet, value, label, sort_order, row_ids FROM {table} "
              "WHERE snapshot_id = :snapshot ORDER BY facet, sort_order")
GRANTS_SQL = ("SELECT permission_id, permission_version, permission_status, evidence_reference, "
              "attribution_required, attribution_text, attribution_url, "
              "unix_micros(effective_from) AS effective_from_us, "
              "unix_micros(effective_to) AS effective_to_us "
              "FROM {table} WHERE source_id = :source AND permission_type = :right")


class SparkGoldSnapshotSource(GoldSnapshotSource):
    def load(self, run_id):
        from data_platform.gold import gold_service, inputs, writer

        def ready():
            try:
                return gold_service.is_gold_ready(run_id) is True
            except Exception:
                return False

        if not ready():
            raise PublicationBlocked("Gold snapshot is not ready")
        try:
            spark = gold_service._session()
            spec, context = writer.restore_inputs(spark, run_id)  # None means no inventory
            inventory = writer.inventory(run_id, spec, context)[0]

            def rows(projection, text):
                table = inputs.table("gold", approved_dataset(projection))
                return spark.sql(text.format(table=table), args={"snapshot": spec.snapshot_id}).collect()

            jobs = tuple(JobCard(
                row_id=row["row_id"], posting_key=row["posting_key"], title=row["title"],
                company=row["company"], location=row["location"], country=row["country"],
                role_id=row["role_id"], mode=row["mode"], published_at_us=row["published_at_us"],
                skill_ids=tuple(row["skill_ids"]), source=row["source"],
                source_url=row["source_url"]) for row in rows("jobs", JOBS_SQL))
            facets = tuple(FacetOption(row["facet"], row["value"], row["label"], row["sort_order"],
                                       tuple(row["row_ids"])) for row in rows("facets", FACETS_SQL))
            lineage = GoldLineage(
                run_id=run_id, snapshot_id=spec.snapshot_id, source_id=spec.source_id,
                country_code=spec.country_code, role_id=spec.role_id,
                cutoff_us=epoch_micros(spec.cutoff), inventory_sha256=inventory[7],
                context_json=inventory[6])
        except Exception:
            raise PublicationBlocked("Gold snapshot could not be read") from None
        if not ready():  # rows read while readiness was changing are not a pinned snapshot
            raise PublicationBlocked("Gold readiness changed while the snapshot was read")
        return GoldSnapshot(lineage, jobs, facets)


class SparkPermissionAuthority(PermissionAuthority):
    """The shared resolver decides. This adapter adds the evidence reference and the
    attribution fields of the winning row, which the resolver deliberately omits."""

    def evaluate(self, source_id, permission_type, at):
        from data_platform.gold import gold_service
        from data_platform.shared import permissions

        spark = gold_service._session()  # never creates a session; fails outside isolation
        verdict = permissions.evaluate_source_permission(source_id, permission_type, at=at)
        base = dict(source_id=source_id, permission_type=permission_type,
                    evaluated_at_us=verdict["evaluated_at_us"])
        if verdict["decision"] != permissions.GRANTED:
            active = verdict.get("active_records") or []
            if len(active) > 1 and not any(
                    record.get("permission_status") == "REVOKED" for record in active):
                # Several active rows and none revokes: the resolver refuses to guess. That
                # is an open question (a renewal in progress), not a proven denial.
                raise PublicationBlocked("the resolver found conflicting active records")
            return Grant(decision=DENIED, reason=str(verdict["reason"]),
                         permission_status=verdict["permission_status"], **base)
        instant = epoch_micros(at)
        rows = spark.sql(GRANTS_SQL.format(table=permissions._table("source_permissions")),
                         args={"source": source_id, "right": permission_type}).collect()
        active = [row for row in rows
                  if row["effective_from_us"] is not None and row["effective_from_us"] <= instant
                  and (row["effective_to_us"] is None or row["effective_to_us"] > instant)]
        if len(active) != 1 or (active[0]["permission_id"], active[0]["permission_version"]) != (
                verdict["permission_id"], verdict["permission_version"]):
            # The table moved between the two reads. Unanswerable now, not a proven denial.
            raise PublicationBlocked("resolver and source_permissions disagree")
        row = active[0]
        return Grant(
            decision=GRANTED, reason=str(verdict["reason"]), permission_id=row["permission_id"],
            permission_version=row["permission_version"],
            permission_status=row["permission_status"],
            effective_from_us=row["effective_from_us"], effective_to_us=row["effective_to_us"],
            evidence_reference=row["evidence_reference"],
            attribution_required=row["attribution_required"],
            attribution_text=row["attribution_text"], attribution_url=row["attribution_url"],
            **base)
