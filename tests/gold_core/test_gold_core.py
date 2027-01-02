"""Small local implementation smoke tests. No Delta or remote execution."""
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from data_platform.gold import datasets as g
from data_platform.gold.context import BuildSpec

ROOT = Path(__file__).resolve().parents[2]
RUN = "4aad1bb3-d622-4951-9333-091408a29005"
SPEC = BuildSpec("b", "s", "2026-03-01T00:00:00Z", "2026-02-01", "2026-03-01", 1).bind(RUN)


class GoldSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if any(os.getenv(k) for k in ("SPARK_REMOTE", "DATABRICKS_RUNTIME_VERSION",
                                      "SPARK_CONNECT_MODE_ENABLED", "PYSPARK_GATEWAY_PORT")):
            raise RuntimeError("Standalone local Spark only")
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        cls.addClassCleanup(os.chdir, os.getcwd())
        os.chdir(scratch.name)
        os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
        os.environ["PYSPARK_PYTHON"] = sys.executable
        cls.spark = (SparkSession.builder.master("local[1]").appName("gold-core-smoke")
                     .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
                     .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 1)
                     .getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.jobs = cls.spark.sql("""
            SELECT concat('mocksource:GB:', lpad(id, 3, '0')) posting_key,
                'mocksource' source, 'GB' country_code, 'data_engineer' role_id,
                'ACTIVE' record_status, 1 dictionary_version, 'Engineer' job_title,
                'Company' company_name, 'company' normalized_company_name, ' ' location_name,
                'unknown' work_mode, timestamp'2026-02-10' last_seen_at,
                timestamp'2026-02-01 00:00:00.123456' published_at,
                IF(id=1,'https://example.invalid/x?token=a','https://example.invalid/job/1') original_url,
                true salary_is_valid, id+1 salary_min, id+1 salary_max,
                'annual' salary_period, 'GBP' salary_currency, false salary_is_predicted
            FROM range(10)
        """)
        cls.skills = cls.spark.sql("SELECT 'mocksource:GB:000' posting_key,'sql' skill_id,1 dictionary_version")

    def test_runtime_dictionary_probes_with_only_v1(self):
        from unittest.mock import patch
        from tests.gold_runtime import probes

        base = self.spark.sql("""
            SELECT 1 dictionary_version, true is_enabled,
                   timestamp'2026-01-01' effective_from, cast(NULL AS timestamp) effective_to,
                   'data_engineer' role_id, 'Engineer' canonical_role_name,
                   'sql' skill_id, 'SQL' canonical_skill_name, 'mocksource' source_id,
                   'GB' country_code, 'United Kingdom' country_name
        """)
        frames = dict(role_aliases=base, skill_dictionary=base, country_config=base)
        ctx = {"barrier": {"reference_us": int(SPEC.cutoff.timestamp()) * 1000000}}
        original = probes.svc._labels
        versions = []
        def inspect(inputs, spec, context):
            versions.append(tuple(tuple(r.dictionary_version for r in inputs[k].collect())
                                  for k in ("role_aliases", "skill_dictionary")))
            return original(inputs, spec, context)

        with (patch.object(probes, "saved", return_value=(self.spark, SPEC, ctx, frames)),
              patch.object(probes.svc, "_labels", side_effect=inspect)):
            probes.dictionaries(RUN)
        self.assertEqual(len(versions), 15)
        for pair in (((), (1,)), ((1,), ()), ((-1,), (1,)), ((1,), (-1,))):
            self.assertIn(pair, versions)
        self.assertEqual(base.first().dictionary_version, 1)

    def test_salary_reconciliation_rejects_nonpositive_ordered_quantiles(self):
        from data_platform.quality.gold_checks import reconcile
        from pyspark.sql import functions as F

        stats = g.salary_statistics(self.jobs, SPEC).localCheckpoint()
        self.assertEqual(stats.count(), 1)
        self.assertTrue(reconcile("salary_statistics", stats, stats))
        for values in ((0, 1, 2), (-1, 1, 2), (-1, 0, 2), (-3, -2, -1), (0, 0, 0)):
            with self.subTest(values=values):
                bad = stats
                for col, n in zip(("salary_p25", "salary_median", "salary_p75"), values):
                    bad = bad.withColumn(col, F.lit(n).cast("decimal(18,2)"))
                self.assertFalse(reconcile("salary_statistics", bad, bad))
        suppressed = g.salary_statistics(self.jobs.limit(9), SPEC)
        self.assertTrue(reconcile("salary_statistics", suppressed, suppressed))

    def test_cards_and_facets(self):
        cards = g.job_explorer(g.eligible(self.jobs, SPEC), self.skills, SPEC)
        rows = cards.orderBy("row_id").collect()
        self.assertEqual([r.row_id for r in rows], list(range(9)))
        self.assertEqual((rows[0].posting_key, rows[0].skill_ids, rows[0].mode, rows[0].location),
                         ("mocksource:GB:000", ["sql"], None, None))
        self.assertEqual(rows[0].published_at.microsecond, 123000)
        labels = self.spark.sql("SELECT 'skill' facet, 'sql' value, 'SQL' label")
        self.assertEqual(g.filter_options(cards, labels).where("facet='skill'").first().row_ids, [0])
        self.assertEqual(g.homepage_metrics(self.jobs, SPEC).first().posting_count, 10)

    def test_skill_denominator(self):
        for n, ratio in [(10, 0.1), (0, None)]:
            row = g.skill_demand(self.jobs.limit(n), self.skills.union(self.skills), self.skills, SPEC).first()
            self.assertEqual(row.eligible_posting_count, n)
            self.assertEqual(float(row.demand_ratio) if row.demand_ratio is not None else None, ratio)

    def test_quantiles(self):
        for n in (9, 10):
            row = g.salary_statistics(self.jobs.limit(n), SPEC).first()
            self.assertEqual(row.is_suppressed, n == 9)
            self.assertEqual((row.salary_p25, row.salary_median, row.salary_p75),
                             (None, None, None) if n == 9 else (3.25, 5.5, 7.75))

    def test_two_clocks(self):
        h = self.jobs.selectExpr("*", "last_seen_at valid_from", "1 version_number")
        obs = self.jobs.selectExpr("posting_key", "source source_id", "last_seen_at observed_at")
        rows = g.market_trends(h, obs.union(obs), SPEC, True).orderBy("metric_date").collect()
        self.assertEqual(len(rows), 28)
        self.assertEqual((rows[0].published_posting_count, rows[9].first_observed_posting_count), (10, 10))
        self.assertEqual(rows[0].first_observed_posting_count, 0)
        self.assertEqual(g.source_coverage(self.spark, SPEC, {}).first().coverage_status, "UNKNOWN")

    def test_ddl_parity(self):
        def definitions(name):
            raw = next((ROOT / "data_platform/setup").glob(name)).read_text()
            return [s.strip() for s in "\n".join(
                line for line in raw.splitlines() if not line.startswith("--")).split(";") if s.strip()]
        canonical = definitions("13_*.sql") + definitions("14_*.sql")
        twin = definitions("15_*.sql")
        self.assertEqual(len(twin), 8)
        self.assertEqual([s.replace("joblens.gold.", "joblens.test.gold_").replace(
            "joblens.metadata.", "joblens.test.metadata_") for s in canonical], twin)
        for stmt in canonical + twin + definitions("16_*.sql"):
            self.spark._jsparkSession.sessionState().sqlParser().parsePlan(stmt)

    def test_permissions_and_isolation(self):
        from unittest.mock import patch
        from data_platform.gold import inputs
        from data_platform.shared import permissions
        from dataclasses import replace
        from pyspark.sql import Row
        with patch.object(permissions._settings, "ENVIRONMENT", "production"):
            with self.assertRaises(ValueError):
                inputs.isolated()
        for name in ("adzuna", "remotive", "other"):
            with self.assertRaises(ValueError):
                replace(SPEC, source_id=name).bind(RUN)
        row = Row(permission_id="a", permission_status="APPROVED",
                  permission_version=1, evidence_reference="mock")
        verdict = {"permission_id": "a", "permission_version": 1, "decision": "GRANTED"}
        self.assertEqual(inputs.permission_guard([row], verdict), ["a", 1])
        for rows in ([], [row, row], [row, Row(permission_status="REVOKED")]):
            with self.assertRaises(ValueError):
                inputs.permission_guard(rows, verdict)
        # Ten rows precede a concurrent active revocation. Simulate the most
        # permissive possible shared verdict, then exercise the actual Gold scan.
        frames = {
            "source_config": self.spark.sql("SELECT 'mocksource' source_id, true is_enabled"),
            "country_config": self.spark.sql("SELECT 'mocksource' source_id, 'GB' country_code, true is_enabled"),
            "source_permissions": self.spark.sql("""
                SELECT 'mocksource' source_id, 'INTERNAL_TRANSFORMATION' permission_type,
                  'a' permission_id, timestamp'2026-01-01' effective_from,
                  IF(id BETWEEN 1 AND 9, timestamp'2026-01-31', NULL) effective_to,
                  IF(id=10, 'REVOKED','APPROVED') permission_status, 1 permission_version,
                  'mock' evidence_reference FROM range(11)
            """)}
        with patch.object(permissions, "evaluate_source_permission", return_value=verdict):
            with self.assertRaisesRegex(ValueError, "ambiguous active grant"):
                inputs.authorize(frames, SPEC, SPEC.cutoff)

    def test_coverage(self):
        from dataclasses import replace
        spec = replace(SPEC, planned_pages=2, source_reported_total=10, stable_total=True)
        evidence = dict(window_start=datetime(2026, 2, 1, tzinfo=timezone.utc),
                        window_end=spec.cutoff, last_complete_at=spec.cutoff,
                        requests_ok=True, retrieved_records=10, completed_pages=2)
        self.assertEqual(g.coverage_decision(spec, evidence)[0], "COMPLETE")
        self.assertEqual(g.coverage_decision(spec, dict(evidence, completed_pages=1))[0], "PARTIAL")
        self.assertEqual(g.coverage_decision(SPEC, evidence)[0], "UNKNOWN")

    def test_recovery_inventory(self):
        from unittest.mock import Mock
        from data_platform.gold import inputs, writer
        context = {"pins": dict.fromkeys(inputs.dependencies(), 3),
                   "identities": {k: "id-" + k for k in inputs.dependencies()},
                   "barrier": dict(reference_us=1, silver_version=1, bronze_end_us=1, silver_end_us=2),
                   "grants": {k: [k, 1] for k in inputs.RIGHTS}}
        df = writer.input_frame(self.spark, RUN, SPEC, context)
        session = Mock()
        session.table.return_value = df
        self.assertEqual(writer.restore_inputs(session, RUN), (SPEC, context))
        for bad in (df.limit(1), df.union(df), df.drop("delta_version").selectExpr("*", "4L delta_version")):
            session.table.return_value = bad
            with self.assertRaises(ValueError):
                writer.restore_inputs(session, RUN)

    def test_capture_race(self):
        from unittest.mock import Mock, patch
        from data_platform.gold import inputs
        with patch.object(inputs, "identities", return_value={}), patch.object(
                inputs, "upstream", return_value={}), patch.object(
                inputs, "versions", side_effect=[{"a": 1}, {"a": 2}]), patch.object(
                inputs, "read_pins"), patch.object(inputs, "authorize", return_value={}), patch.object(
                inputs, "live_grants", return_value={}):
            with self.assertRaisesRegex(ValueError, "Concurrent input write"):
                inputs.capture(Mock(), SPEC)

    def test_scoped_merge_and_critical_checks(self):
        from unittest.mock import Mock
        from data_platform.gold import writer
        from data_platform.quality import gold_checks
        frame = g.homepage_metrics(self.jobs, SPEC)
        session = Mock()
        session.table.side_effect = [
            self.spark.sql(f"SELECT '{RUN}' run_id, '{SPEC.snapshot_id}' snapshot_id, "
                           "'gold_core' pipeline_name, 'RUNNING' status"),
            frame]
        session.sql.side_effect = lambda sql: self.spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
        # Temp views belong to the local Spark session.
        session.catalog = self.spark.catalog
        from unittest.mock import patch
        with patch.object(writer.ownership, "assert_owner"):
            stored = writer.write_snapshot(session, RUN, "homepage_metrics", frame)
        self.assertIn("WHEN NOT MATCHED BY SOURCE AND t.snapshot_id=", session.sql.call_args.args[0])
        self.assertTrue(gold_checks.reconcile("homepage_metrics", frame, stored))
        self.assertFalse(gold_checks.reconcile("homepage_metrics", frame, stored.union(stored)))
        terminal = self.spark.sql(f"SELECT '{RUN}' run_id, '{SPEC.snapshot_id}' snapshot_id, "
                                  "'gold_core' pipeline_name, 'SUCCESS' status")
        session.table.side_effect = [terminal]
        with self.assertRaisesRegex(ValueError, "Immutable"):
            writer.write_snapshot(session, RUN, "homepage_metrics", frame)

    def test_mock_materialization(self):
        from dataclasses import replace
        from unittest.mock import patch
        from data_platform.gold import gold_service as service
        from data_platform.quality import gold_checks
        from pyspark.sql import functions as F
        spec = replace(SPEC, planned_pages=1, source_reported_total=10, stable_total=True)
        base = self.jobs.selectExpr("*", "1 transformation_version", "'hash' business_hash",
                                    "last_seen_at first_seen_at", "substring(posting_key,15) source_job_id")
        frames = {
            "job_postings": base,
            "job_postings_history": base.selectExpr(
                "posting_key", "role_id", "record_status", "last_seen_at valid_from", "1 version_number",
                "true is_current", "cast(NULL as timestamp) valid_to", "business_hash"),
            "posting_observations": base.selectExpr(
                "posting_key", "source source_id", "last_seen_at observed_at", "'b' run_id"),
            "job_skills": self.skills,
            "country_config": self.spark.sql(
                "SELECT 'GB' country_code,'United Kingdom' country_name,'mocksource' source_id"),
            "checkpoints": self.spark.sql("""
                SELECT 'mocksource:GB:data_engineer' scope_id, 'b' last_successful_run_id,
                  timestamp'2026-02-01' last_complete_window_start,
                  timestamp'2026-03-01' last_complete_window_end"""),
            "query_manifests": self.spark.sql("""
                SELECT 'b' run_id, 'mocksource:GB:data_engineer' scope_id, 'mocksource' source_id,
                'SUCCESS' request_status, 10 records_received, parse_json('{"page":1}') request_params""")
        }
        for name, kind, ident in (("role_aliases", "role", "data_engineer"),
                                  ("skill_dictionary", "skill", "sql")):
            frames[name] = self.spark.sql(f"""
                SELECT '{ident}' {kind}_id, 'Label' canonical_{kind}_name, true is_enabled,
                1 dictionary_version, timestamp'2026-01-01' effective_from, cast(NULL AS timestamp) effective_to""")
        ctx = {"barrier": {"reference_us": int(spec.cutoff.timestamp()*1000000),
                           "bronze_end_us": int(spec.cutoff.timestamp()*1000000), "silver_version": 1}}
        produced = {}
        def materialize(spark, run, name, candidate):
            self.assertEqual(run, RUN)
            produced[name] = candidate.localCheckpoint(eager=True)
            return produced[name]
        with patch.object(service.writer, "write_snapshot", side_effect=materialize), patch.object(
                gold_checks, "record") as record:
            self.assertEqual(service._materialize(self.spark, RUN, spec, ctx, frames), (10, 9))
            self.assertEqual(set(produced), set(service.writer.KEYS))
            self.assertTrue(all(call.args[3] for call in record.call_args_list))
            self.assertEqual(produced["filter_options"].where(F.col("facet") == "skill").first().row_ids, [0])

    def test_lifecycle(self):
        from unittest.mock import Mock, patch
        from data_platform.gold import gold_service as service
        from data_platform.quality import gold_checks as dq
        from dataclasses import replace
        from types import SimpleNamespace
        from contextlib import ExitStack
        session = Mock()
        session.table.return_value.where.return_value.take.return_value = []
        successful = SimpleNamespace(run_id=RUN, snapshot_id=SPEC.snapshot_id, pipeline_name="gold_core",
                                     source_id=SPEC.source_id, country_code="GB", role_id="gold",
                                     dictionary_version=1, transformation_version=1, completed_at=SPEC.cutoff,
                                     environment="test", status="SUCCESS")
        with ExitStack() as stack:
            stack.enter_context(patch.object(service, "_session", return_value=session))
            stack.enter_context(patch.object(service, "_run", return_value=successful))
            stack.enter_context(patch.object(service, "_verify_registry"))
            stack.enter_context(patch.object(service.ownership, "settled", return_value=True))
            stack.enter_context(patch.object(service.inputs, "live_grants", return_value={"a": 1}))
            stack.enter_context(patch.object(service.writer, "restore_inputs",
                                             return_value=(SPEC, {"grants": {"a": 1}})))
            stack.enter_context(patch.object(service.rm, "initialize_run"))
            write = stack.enter_context(patch.object(service.writer, "write_snapshot"))
            complete = stack.enter_context(patch.object(dq, "complete", return_value=True))
            self.assertTrue(service.build_gold(RUN)["ready"])
            with self.assertRaises(service.rm.RunConflictError):
                service.build_gold(RUN, replace(SPEC, dictionary_version=2))
            with patch.object(service.ownership, "settled", return_value=False):
                self.assertFalse(service.is_gold_ready(RUN))
                with self.assertRaisesRegex(ValueError, "readiness"):
                    service.build_gold(RUN)
            complete.return_value = False
            self.assertFalse(service.is_gold_ready(RUN))
            write.assert_not_called()

    def test_salary_segments_and_unknown(self):
        rows = self.jobs.selectExpr("* EXCEPT (salary_is_predicted, salary_currency, salary_period)",
            "CASE WHEN posting_key LIKE '%000' THEN NULL WHEN posting_key LIKE '%001' THEN true ELSE false END salary_is_predicted",
            "IF(posting_key LIKE '%002','USD','GBP') salary_currency",
            "IF(posting_key LIKE '%003','hourly','annual') salary_period")
        result = g.salary_statistics(rows, SPEC).collect()
        self.assertEqual(len(result), 4)
        self.assertTrue(all(r.is_suppressed and r.salary_is_predicted is not None for r in result))
        self.assertEqual(sum(r.valid_observation_count for r in result), 9)
        self.assertEqual(g.valid_salaries(rows, SPEC).where("salary_is_predicted IS NULL").count(), 1)

    def test_upstream_barrier(self):
        from data_platform.gold import inputs
        runs = self.spark.sql("""
            SELECT 'mocksource' source_id, 'GB' country_code, 'SUCCESS' status, 'test' environment,
                   concat('mocksource:GB:', role_id) scope_id, run_id, role_id,
                   timestamp(started) started_at, timestamp(finished) completed_at,
                   1 transformation_version, 1 dictionary_version, timestamp'2026-02-01' dictionary_reference_time
            FROM VALUES ('b','data_engineer','2026-02-14','2026-02-15'),
                        ('s','silver','2026-02-16','2026-02-17') AS r(run_id,role_id,started,finished)
        """)
        dq = self.spark.sql("""
            SELECT 'b' run_id,'bronze' layer,format_string('BR-DQ-%02d',id) check_id,
                   'PASS' result_status,'CRITICAL' severity FROM range(1,9)
            UNION ALL
            SELECT 's','silver',format_string('SL-DQ-%02d',id),'PASS','CRITICAL' FROM range(1,15)
        """)
        frames = {"pipeline_runs": runs, "data_quality_results": dq}
        self.assertEqual(inputs.upstream(frames, SPEC)["silver_version"], 1)
        with self.assertRaisesRegex(ValueError, "quality evidence"):
            inputs.upstream(dict(frames, data_quality_results=dq.where("check_id <> 'SL-DQ-14'")), SPEC)
        competing = runs.where("run_id='s'").selectExpr(
            "* EXCEPT (run_id,status)", "'other' run_id", "'RUNNING' status")
        with self.assertRaisesRegex(ValueError, "Unsettled"):
            inputs.upstream(dict(frames, pipeline_runs=runs.unionByName(competing)), SPEC)

    def test_permission_truncation_reproduction(self):
        # Reproduce one legal result ordering of the unordered LIMIT. The shared
        # function is called unchanged and the eleventh row is an active veto.
        from pyspark.sql import Row
        from unittest.mock import Mock, patch
        from data_platform.shared import permissions
        from data_platform.gold.inputs import permission_guard
        def grant(i):
            return Row(permission_id=str(i), permission_version=i + 1,
                                   permission_status="REVOKED" if i == 10 else "APPROVED",
                                   effective_from_us=permissions.epoch_micros(datetime(2026, 1, 1)),
                                   effective_to_us=permissions.epoch_micros(datetime(2026, 2, 1)) if 0 < i < 10 else None,
                                   evidence_reference="mock")
        history = [grant(i) for i in range(11)]
        session = Mock()
        session.sql.side_effect = lambda sql, **kw: Mock(collect=lambda: history[:10] if "LIMIT 10" in sql else history)
        with patch.object(permissions, "_spark", return_value=session):
            result = permissions.evaluate_source_permission("mocksource", "INTERNAL_ANALYTICS", SPEC.cutoff)
        self.assertNotIn("LIMIT", session.sql.call_args.args[0].upper())
        self.assertEqual(result["decision"], "DENIED")
        self.assertEqual(result["permission_status"], "REVOKED")
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            permission_guard([history[0], history[-1]], result)

    def test_zero_pages_cannot_establish_empty_coverage(self):
        from dataclasses import replace
        from data_platform.quality import gold_checks
        from pyspark.sql import functions as F

        plan = replace(SPEC, planned_pages=0, stable_total=True, source_reported_total=0)
        evidence = dict(window_start=SPEC.cutoff.replace(month=2), window_end=SPEC.cutoff,
                        requests_ok=True, last_complete_at=SPEC.cutoff, completed_pages=0,
                        retrieved_records=0)
        self.assertEqual(g.coverage_decision(plan, evidence), ("PARTIAL", "no_pages_planned"))
        invalid = g.source_coverage(self.spark, plan, evidence)
        legacy = invalid.withColumn("coverage_status", F.lit("COMPLETE")).withColumn(
            "coverage_complete", F.lit(True)).withColumn("reason_code", F.lit("verified_empty"))
        self.assertFalse(gold_checks.reconcile("source_coverage", legacy, legacy))
        for pages in (1, 2):
            spec = replace(plan, planned_pages=pages)
            proof = dict(evidence, completed_pages=pages)
            self.assertEqual(g.coverage_decision(spec, proof), ("COMPLETE", "verified_empty"))
            self.assertEqual(g.coverage_decision(spec, evidence), ("PARTIAL", "pages_missing"))
            self.assertEqual(g.coverage_decision(spec, dict(proof, last_complete_at=None))[0], "UNKNOWN")

    def test_complete_empty_scope(self):
        from dataclasses import replace
        from data_platform.gold import inputs
        from types import SimpleNamespace
        spec = replace(SPEC, planned_pages=1, source_reported_total=0, stable_total=True)
        frames = {name: self.jobs.limit(0) for name in (*inputs.SILVER, "posting_observations")}
        frames["checkpoints"] = self.spark.sql("""
            SELECT 'mocksource:GB:data_engineer' scope_id, 'b' last_successful_run_id,
              timestamp'2026-02-01' last_complete_window_start,
              timestamp'2026-03-01' last_complete_window_end""")
        frames["query_manifests"] = self.spark.sql("""
            SELECT 'b' run_id, 'mocksource:GB:data_engineer' scope_id, 'mocksource' source_id,
                   'SUCCESS' request_status, 0 records_received, parse_json('{"page":1}') request_params""")
        run = SimpleNamespace(records_received=0, end_us=1772323200000000)
        self.assertTrue(inputs._empty_noop(frames, spec, run, run))
        proof = inputs.coverage_evidence(frames, spec, {"bronze_end_us": run.end_us})
        self.assertEqual(g.coverage_decision(spec, proof), ("COMPLETE", "verified_empty"))
        self.assertEqual(g.coverage_decision(spec, dict(proof, requests_ok=False))[0], "PARTIAL")
        self.assertEqual(g.coverage_decision(spec, dict(proof, retrieved_records=None))[0], "UNKNOWN")
        self.assertFalse(inputs._empty_noop(dict(frames, job_postings=self.jobs), spec, run, run))
        frames["query_manifests"] = frames["query_manifests"].limit(0)
        self.assertFalse(inputs._empty_noop(frames, spec, run, run))
        row = g.homepage_metrics(self.jobs.limit(0), spec).first()
        self.assertEqual((row.posting_count, row.company_count), (0, 0))

    def test_company_blanks_and_dictionary_boundary(self):
        companies = self.spark.sql("""
            SELECT * FROM VALUES ('a', NULL), ('b', ''), ('c', '    '), ('d', 'Unknown'),
            ('e','  sample '), ('f','SAMPLE') AS c(posting_key, normalized_company_name)
        """)
        self.assertEqual(g.homepage_metrics(companies, SPEC).first().company_count, 1)
        old = self.spark.sql("SELECT 'mocksource:GB:001' posting_key,'sql' skill_id,2 dictionary_version")
        other = self.spark.sql("SELECT 'mocksource:GB:002' posting_key,'nosql' skill_id,2 dictionary_version")
        mixed = self.skills.union(old).union(other)
        result = g.skill_demand(self.jobs, mixed, mixed, SPEC).collect()
        self.assertEqual([(r.skill_id, r.posting_count_with_skill) for r in result], [("sql", 1)])

    def test_invalid_salary_evidence(self):
        values = self.spark.sql("""
            SELECT *, timestamp'2026-02-03' published_at, false salary_is_predicted FROM VALUES
            ('missing',NULL,30,'GBP','annual',true),
            ('missing_max',10,NULL,'GBP','annual',true),
            ('zero',0,30,'GBP','annual',true),
            ('negative',-1,30,'GBP','annual',true),
            ('inverted',31,30,'GBP','annual',true),
            ('currency',10,30,'gbp','annual',true),
            ('period',10,30,'GBP','fortnight',true),
            ('invalid',10,30,'GBP','annual',false),
            ('unknown',10,30,'GBP','annual',NULL),
            ('valid',10,30,'GBP','annual',true)
            AS s(posting_key, salary_min, salary_max, salary_currency, salary_period, salary_is_valid)
        """)
        self.assertEqual([r.posting_key for r in g.valid_salaries(values, SPEC).collect()], ["valid"])
        row = g.salary_statistics(values, SPEC).first()
        self.assertEqual((row.valid_observation_count, row.salary_median), (1, None))

    def test_source_coverage_rejects_invalid_complete_evidence(self):
        """Persisted COMPLETE coverage rows with invalid totals must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)

        def base_ev():
            return dict(window_start=SPEC.cutoff.replace(month=2),
                        window_end=SPEC.cutoff, requests_ok=True,
                        last_complete_at=SPEC.cutoff, completed_pages=1,
                        retrieved_records=5)

        # Valid COMPLETE row passes
        valid = g.source_coverage(self.spark, spec, base_ev())
        self.assertTrue(reconcile("source_coverage", valid, valid))

        # Valid empty COMPLETE row passes
        empty_spec = replace(spec, source_reported_total=0)
        empty_ev = dict(base_ev(), retrieved_records=0)
        valid_empty = (g.source_coverage(self.spark, empty_spec, empty_ev)
                       .withColumn("coverage_status", F.lit("COMPLETE"))
                       .withColumn("coverage_complete", F.lit(True))
                       .withColumn("reason_code", F.lit("verified_empty")))
        self.assertTrue(reconcile("source_coverage", valid_empty, valid_empty))

        # Negative source_reported_total fails
        bad = valid.withColumn("source_reported_total", F.lit(-5))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # Negative retrieved_records fails
        bad = valid.withColumn("retrieved_records", F.lit(-5))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # Inconsistent totals fail
        bad = valid.withColumn("source_reported_total", F.lit(5)).withColumn(
            "retrieved_records", F.lit(3))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # NULL source_reported_total fails
        bad = valid.withColumn("source_reported_total", F.lit(None).cast("bigint"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # NULL retrieved_records fails
        bad = valid.withColumn("retrieved_records", F.lit(None).cast("bigint"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # NULL planned_pages fails
        bad = valid.withColumn("planned_pages", F.lit(None).cast("int"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # NULL completed_pages fails
        bad = valid.withColumn("completed_pages", F.lit(None).cast("int"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # NULL coverage_status fails
        bad = valid.withColumn("coverage_status", F.lit(None).cast("string"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # coverage_status PARTIAL fails
        bad = valid.withColumn("coverage_status", F.lit("PARTIAL")).withColumn(
            "coverage_complete", F.lit(False))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # coverage_complete=False fails
        bad = valid.withColumn("coverage_complete", F.lit(False))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # planned_pages=0 fails
        bad = valid.withColumn("planned_pages", F.lit(0)).withColumn(
            "completed_pages", F.lit(0))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # completed_pages <> planned_pages fails
        bad = valid.withColumn("completed_pages", F.lit(0))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # reason_code mismatch: zero totals but not verified_empty
        bad = valid.withColumn("source_reported_total", F.lit(0)).withColumn(
            "retrieved_records", F.lit(0)).withColumn(
            "reason_code", F.lit("all_pages_full"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # reason_code mismatch: positive totals but not all_pages_full
        bad = valid.withColumn("reason_code", F.lit("verified_empty"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_market_trends_rejects_negative_counts(self):
        """market_trends reconciliation rejects negative published/first-seen counts."""
        from data_platform.quality.gold_checks import reconcile

        h = self.jobs.selectExpr("*", "last_seen_at valid_from", "1 version_number")
        obs = self.jobs.selectExpr("posting_key", "source source_id", "last_seen_at observed_at")

        valid = g.market_trends(h, obs, SPEC, True)
        self.assertTrue(reconcile("market_trends", valid, valid))

        # Negative published_posting_count fails
        bad = valid.withColumn("published_posting_count", F.lit(-1))
        self.assertFalse(reconcile("market_trends", bad, bad))

        # Negative first_observed_posting_count fails
        bad = valid.withColumn("first_observed_posting_count", F.lit(-1))
        self.assertFalse(reconcile("market_trends", bad, bad))

        # NULL published_posting_count fails
        bad = valid.withColumn("published_posting_count", F.lit(None).cast("bigint"))
        self.assertFalse(reconcile("market_trends", bad, bad))

        # NULL first_observed_posting_count fails
        bad = valid.withColumn("first_observed_posting_count", F.lit(None).cast("bigint"))
        self.assertFalse(reconcile("market_trends", bad, bad))

    def test_source_coverage_null_coverage_complete_fails(self):
        """NULL coverage_complete must fail source_coverage reconciliation (DQ-01)."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)

        valid = g.source_coverage(self.spark, spec, ev)
        bad = valid.withColumn("coverage_complete", F.lit(None).cast("boolean"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_market_trends_null_coverage_complete_fails(self):
        """NULL coverage_complete must fail market_trends reconciliation (DQ-01)."""
        from data_platform.quality.gold_checks import reconcile

        h = self.jobs.selectExpr("*", "last_seen_at valid_from", "1 version_number")
        obs = self.jobs.selectExpr("posting_key", "source source_id", "last_seen_at observed_at")
        valid = g.market_trends(h, obs, SPEC, True)
        bad = valid.withColumn("coverage_complete", F.lit(None).cast("boolean"))
        self.assertFalse(reconcile("market_trends", bad, bad))

    def test_source_coverage_null_window_boundaries_fail(self):
        """NULL window_start, window_end, or last_complete_at must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        bad = valid.withColumn("window_start", F.lit(None).cast("timestamp"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        bad = valid.withColumn("window_end", F.lit(None).cast("timestamp"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        bad = valid.withColumn("last_complete_at", F.lit(None).cast("timestamp"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_source_coverage_invalid_window_ordering_fails(self):
        """window_start >= window_end must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        # window_start == window_end fails
        bad = valid.withColumn("window_end", F.col("window_start"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # window_start > window_end fails
        bad = valid.withColumn("window_start", F.col("window_end"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_source_coverage_retrieved_above_reported_fails(self):
        """retrieved_records > source_reported_total must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        # retrieved above reported
        bad = valid.withColumn("retrieved_records", F.lit(6))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_source_coverage_equal_negative_totals_fail(self):
        """Equal negative source_reported_total and retrieved_records must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        # Equal negative totals: -5 == -5 passes the equality check but
        # source_reported_total < 0 catches it
        bad = valid.withColumn("source_reported_total", F.lit(-5)).withColumn(
            "retrieved_records", F.lit(-5))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_source_coverage_null_reason_code_fails(self):
        """NULL reason_code must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        bad = valid.withColumn("reason_code", F.lit(None).cast("string"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

    def test_source_coverage_bidirectional_mismatch_fails(self):
        """Candidate/persisted mismatch in both directions must fail reconciliation."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        # Different reason_code between candidate and persisted
        candidate = valid.withColumn("reason_code", F.lit("all_pages_full"))
        persisted = valid.withColumn("reason_code", F.lit("verified_empty"))
        self.assertFalse(reconcile("source_coverage", candidate, persisted))

        # Different source_reported_total between candidate and persisted
        candidate = valid.withColumn("source_reported_total", F.lit(5))
        persisted = valid.withColumn("source_reported_total", F.lit(6))
        self.assertFalse(reconcile("source_coverage", candidate, persisted))

    def test_source_coverage_invalid_coverage_blocks_readiness(self):
        """Invalid coverage evidence causes reconcile to reject (blocks readiness)."""
        from data_platform.quality.gold_checks import reconcile
        from dataclasses import replace

        spec = replace(SPEC, planned_pages=1, source_reported_total=5, stable_total=True)
        ev = dict(window_start=SPEC.cutoff.replace(month=2),
                  window_end=SPEC.cutoff, requests_ok=True,
                  last_complete_at=SPEC.cutoff, completed_pages=1,
                  retrieved_records=5)
        valid = g.source_coverage(self.spark, spec, ev)

        # Invalid: negative totals causes reconcile to reject
        bad = valid.withColumn("source_reported_total", F.lit(-5))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # Invalid: coverage_complete NULL causes reconcile to reject (DQ-01)
        bad = valid.withColumn("coverage_complete", F.lit(None).cast("boolean"))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # Invalid: retrieved above reported causes reconcile to reject
        bad = valid.withColumn("retrieved_records", F.lit(6))
        self.assertFalse(reconcile("source_coverage", bad, bad))

        # Valid coverage passes (controls readiness)
        self.assertTrue(reconcile("source_coverage", valid, valid))


if __name__ == "__main__":
    unittest.main()
