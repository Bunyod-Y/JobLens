"""Integrated GL cases. Delta I/O is simulated only at the local boundary."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
import json
import os
from pathlib import Path
import re
from threading import Barrier
import unittest
from unittest.mock import Mock, patch

from pyspark.sql import SparkSession, functions as F

from data_platform.gold import datasets as g, gold_service as svc, inputs, writer, ownership
from data_platform.gold.context import BuildSpec
from data_platform.silver import scd_type2, skill_extractor
from tests.gold.qa import fixtures as fx

RUN = "fa35e630-117d-4539-84b0-b326140bfe41"
SPEC = BuildSpec("b", "s", "2026-06-10T00:00:00Z", "2026-06-01", "2026-06-10", 1,
                 source_id="test_publisher", planned_pages=1,
                 source_reported_total=0, stable_total=True).bind(RUN)
POST = """posting_key STRING, source STRING, country_code STRING, role_id STRING,
record_status STRING, dictionary_version INT, last_seen_at TIMESTAMP, published_at TIMESTAMP,
job_title STRING, normalized_company_name STRING, company_name STRING, location_name STRING,
work_mode STRING, original_url STRING, salary_min DECIMAL(12,2), salary_max DECIMAL(12,2),
salary_currency STRING, salary_period STRING, salary_is_predicted BOOLEAN, salary_is_valid BOOLEAN"""


def key(k):
    return k.replace("pub_alpha:", "test_publisher:").replace("pub_beta:", "mock:")


def adapt(row):
    source = key(row["posting_key"]).split(":")[0]
    return dict(row, source=source, posting_key=key(row["posting_key"]),
                original_url=f"https://{g.ORIGINS[source]}/jobs/{row['source_job_id']}")


class GoldCorePendingIntegrationTests(unittest.TestCase):
    @classmethod
    def frame(cls, rows, schema):
        # JVM-native literals avoid local Python workers and any external fixture reads.
        data = json.dumps(rows, default=lambda x: str(x) if isinstance(x, Decimal) else x.isoformat())
        return cls.spark.range(1).select(F.explode(F.from_json(
            F.lit(data), "array<struct<" + schema + ">>")).alias("r")).select("r.*")

    @classmethod
    def setUpClass(cls):
        if any(os.getenv(k) for k in ("SPARK_REMOTE", "DATABRICKS_RUNTIME_VERSION",
                                      "SPARK_CONNECT_MODE_ENABLED", "PYSPARK_GATEWAY_PORT")):
            raise RuntimeError("Standalone local Spark required")
        inputs.isolated()
        cls.spark = (SparkSession.builder.master("local[1]").appName("gold-local-qa")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        f = fx.fixture_f1_core_metrics()
        cls.all_rows = cls.frame([adapt(r) for r in f["postings"]], POST)
        cls.pop = g.eligible(cls.all_rows, SPEC).localCheckpoint()
        cls.skills = cls.frame([dict(r, posting_key=key(r["posting_key"])) for r in f["skills"]],
                               "posting_key STRING, skill_id STRING, dictionary_version INT")
        cls.ids = cls.skills.select("skill_id", "dictionary_version").distinct()
        cls.cards = g.job_explorer(cls.pop, cls.skills, SPEC).localCheckpoint()
        cls.home = g.homepage_metrics(cls.pop, SPEC).first()
        cls.demand = {r.skill_id: r for r in g.skill_demand(cls.pop, cls.skills, cls.ids, SPEC).collect()}
        salaries = fx.fixture_f2_salary()
        cls.pay = g.eligible(cls.frame([adapt(r) for r in salaries["postings"]], POST), SPEC)
        cls.stats = g.salary_statistics(cls.pay, SPEC).localCheckpoint()
        cls.groups = {(r.salary_currency, r.salary_period, r.salary_is_predicted): r
                      for r in cls.stats.collect()}
        history = fx.fixture_f3_scd2_history()
        cls.probes = history["probes"]
        raw = cls.frame([dict(r, posting_key=key(r["posting_key"])) for r in history["history"]],
                        "posting_key STRING, version_number INT, valid_from TIMESTAMP, role_id STRING, "
                        "job_title STRING, business_hash STRING")
        other = (set(scd_type2.TRACKED_ATTRIBUTES) | {"salary_midpoint", "salary_is_valid",
                                                       "original_url", "published_at"}) - {"role_id", "job_title"}
        cls.events = raw.selectExpr("posting_key", "role_id", "job_title", "valid_from AS ingested_at",
                                    "version_number AS observation_order", "string(version_number) AS run_id",
                                    "business_hash", "business_hash AS payload_hash",
                                    "cast(array() as array<string>) quality_flags",
                                    *[f"NULL AS {c}" for c in sorted(other)])
        cls.history = scd_type2.build_versions(cls.events, 1, 1, SPEC.cutoff).localCheckpoint()
        obs = cls.spark.sql("""SELECT 'test_publisher' source_id, 'test_publisher:GB:302' posting_key,
            timestamp(d) observed_at FROM VALUES ('2026-06-02'), ('2026-06-06') AS t(d)""")
        enriched = cls.history.withColumn("published_at", F.lit("2026-06-03").cast("timestamp"))
        cls.days = {r.metric_date.day: r for r in g.market_trends(enriched, obs, SPEC, True).collect()}

    def active(self, i):
        when, expected = self.probes[i]
        visible = self.history.where((F.col("valid_from") <= when) &
                                     (F.col("valid_to").isNull() | (F.col("valid_to") > when)) &
                                     (F.col("record_status") == "ACTIVE"))
        self.assertCountEqual([r.posting_key for r in visible.collect()], list(map(key, expected)))

    def aliases(self, case):
        _, text, _, expected, *_ = next(r for r in fx.SKILL_OVERLAP_CASES if r[0] == case)
        path = Path(__file__).resolve().parents[3] / "data_platform/config/skill_dictionary.json"
        rows = [dict(skill_id=s["skill_id"], alias=a,
                     match_pattern=r"(^|[^a-z0-9])" + re.escape(a.strip().lower()) + r"($|[^a-z0-9])")
                for s in json.loads(path.read_text(encoding="utf8"))["skills"] for a in s["aliases"]]
        aliases = self.frame(rows, "skill_id STRING, alias STRING, match_pattern STRING")
        source = self.spark.range(1).select(F.lit("k").alias("posting_key"),
                    F.lit(text).alias("normalized_title"), F.lit("").alias("description"))
        with patch.object(skill_extractor, "load_skill_dictionary", return_value=aliases):
            self.assertCountEqual([r.skill_id for r in skill_extractor.extract_skills(source, 1).collect()],
                                  expected)

    def grants(self, source="test_publisher", revoke=False, retention=None):
        config = self.spark.sql("""SELECT source_id, 'GB' country_code, true is_enabled
            FROM VALUES ('mock'), ('test_publisher') AS t(source_id)""")
        records = [dict(source_id="test_publisher", permission_id=right, permission_type=right,
                        permission_version=1, permission_status="APPROVED", evidence_reference="fixture",
                        effective_from="2026-01-01", retention_days=retention if right == inputs.RIGHTS[-1] else None)
                   for right in inputs.RIGHTS]
        if revoke:
            records += [dict(records[1], permission_version=i, effective_from="2027-01-01")
                        for i in range(3, 15)]
            records.append(dict(records[1], permission_version=2, permission_status="REVOKED"))
        history = self.frame(records, """source_id STRING, permission_id STRING, permission_type STRING,
            permission_version INT, permission_status STRING, evidence_reference STRING,
            effective_from TIMESTAMP, effective_to TIMESTAMP, retention_days INT""")
        history.createOrReplaceTempView("qa_permission_history")
        with patch.object(inputs.permissions, "_table", return_value="qa_permission_history"):
            return inputs.authorize(dict(source_config=config, country_config=config,
                                         source_permissions=history), replace(SPEC, source_id=source), SPEC.cutoff)

    def test_cohort_separation(self):
        period = replace(SPEC, period_start="2026-06-09")
        self.assertEqual(g.homepage_metrics(self.pop, period).first(), self.home)
        self.assertEqual(g.job_explorer(self.pop, self.skills, period).count(), 2)
        rows = g.skill_demand(self.pop, self.skills, self.ids, period).collect()
        self.assertEqual({r.eligible_posting_count for r in rows}, {3})
        self.assertEqual(next(r.posting_count_with_skill for r in rows if r.skill_id == "sql"), 1)
        older = self.pay.withColumn("published_at", F.lit("2026-06-08").cast("timestamp"))
        self.assertFalse(g.salary_statistics(older, period).take(1))

    def test_shared_callers(self):
        from data_platform.ingestion import ingestion_service as bronze
        from data_platform.silver import silver_service as silver

        config = self.spark.sql("SELECT 'mock' source_id, true is_enabled")
        config.createOrReplaceTempView("qa_enabled")
        with (patch.object(inputs.permissions, "_table", return_value="qa_caller"),
              patch.object(silver.md, "table", return_value="qa_enabled"),
              patch.object(bronze.md, "get_source_config", return_value={"is_enabled": True}),
              patch.object(bronze, "evaluate_request_budget", return_value={"allowed": True}),
              patch.object(silver, "resolve_dictionary_version", return_value=1),
              patch.object(silver.md, "get_active_role_aliases", return_value=[1]),
              patch.object(silver.md, "get_active_skill_dictionary", return_value=[1])):
            for denied in ("none", "RAW_STORAGE", "API_ACCESS", "INTERNAL_TRANSFORMATION"):
                self.spark.sql(f"""SELECT 'mock' source_id, right_name permission_type,
                    right_name permission_id, 1 permission_version, 'local' evidence_reference,
                    timestamp('2000-01-01') effective_from, cast(NULL AS timestamp) effective_to,
                    IF(right_name='{denied}', 'REVOKED', 'APPROVED') permission_status
                    FROM VALUES ('RAW_STORAGE'), ('API_ACCESS'), ('INTERNAL_TRANSFORMATION') AS t(right_name)
                """).createOrReplaceTempView("qa_caller")
                self.assertEqual(bronze.check_mock_eligibility("mock")["allowed"],
                                 denied not in ("RAW_STORAGE", "API_ACCESS"))
                self.assertEqual(silver.check_silver_eligibility("mock")["allowed"],
                                 denied != "INTERNAL_TRANSFORMATION")

    def test_GL_01_distinct_posting_counts_gold_core(self):
        self.assertEqual(self.home.posting_count, 4)
        self.assertEqual(g.homepage_metrics(self.pop.union(self.pop), SPEC).first(), self.home)
        self.assertEqual(self.cards.count(), 2)
        facets = g.filter_options(self.cards, self.spark.sql("SELECT 'mode' facet, 'remote' value, 'Remote' label"))
        self.assertTrue(svc.dq.display_membership(self.cards, facets))
        self.assertFalse(svc.dq.display_membership(self.cards, facets.where("facet <> 'skill'")))

    def test_GL_02_out_of_scope_excluded_gold_core(self):
        self.assertFalse(self.pop.where("posting_key LIKE '%:999'").take(1))

    def test_GL_03_cross_source_identity_overlap_diagnostic(self):
        other = g.eligible(self.all_rows, replace(SPEC, source_id="mock"))
        self.assertEqual(other.count(), 1)
        self.assertEqual(self.pop.union(other).select("posting_key").distinct().count(), 5)

    def test_GL_04_missing_and_blank_companies_excluded_gold_core(self):
        self.assertEqual(self.home.company_count, 1)
        self.assertEqual(self.pop.where("trim(normalized_company_name) = '' OR normalized_company_name IS NULL").count(), 2)

    def test_GL_05_multi_skill_denominator_no_inflation(self):
        self.assertEqual(self.demand["sql"].posting_count_with_skill, 2)
        self.assertEqual(self.demand["sql"].demand_ratio, Decimal("0.5"))

    def test_GL_06_multi_alias_single_skill_deduped(self):
        self.assertEqual(self.demand["apache_spark"].posting_count_with_skill, 1)
        self.assertEqual(self.cards.where("posting_key LIKE '%:101'").first().skill_ids.count("apache_spark"), 1)

    def test_GL_07_zero_skill_postings_in_denominator(self):
        self.assertEqual(self.pop.join(self.skills, "posting_key", "left_anti").count(), 2)
        self.assertEqual({r.eligible_posting_count for r in self.demand.values()}, {4})

    def test_GL_08_skill_alias_overlap_policy_enforcement(self):
        self.aliases("OV-01")

    def test_GL_09_skill_word_boundary_regression(self):
        self.aliases("OV-08")

    def test_GL_10_scd2_as_of_cutoff_selection(self):
        for i in (0, 2, 5):
            self.active(i)

    def test_GL_11_scd2_exact_half_open_boundaries(self):
        for i in (1, 3, 4):
            self.active(i)

    def test_GL_12_scd2_reversion_a_b_a(self):
        rows = self.history.where("posting_key LIKE '%:301'").orderBy("version_number").collect()
        self.assertEqual([r.business_hash[0] for r in rows], list("aba"))
        self.assertEqual([r.is_current for r in rows], [False, False, True])

    def test_GL_13_late_arriving_older_event_recompute(self):
        early = self.events.where("observation_order != 2")
        self.assertEqual(scd_type2.build_versions(early, 1, 1, SPEC.cutoff).count(), 2)
        late = early.union(self.events.where("observation_order = 2"))
        rebuilt = scd_type2.build_versions(late, 1, 1, SPEC.cutoff)
        self.assertCountEqual(rebuilt.collect(), self.history.collect())

    def test_GL_14_absence_never_closes_posting(self):
        row = self.history.where("posting_key LIKE '%:302'").first()
        self.assertTrue(row.is_current)
        self.assertIsNone(row.valid_to)

    def test_GL_15_missing_salary_never_zero(self):
        missing = self.pay.where("salary_min IS NULL AND salary_max IS NULL")
        self.assertEqual(missing.count(), 2)
        self.assertFalse(g.salary_statistics(missing, SPEC).take(1))

    def test_GL_16_invalid_salary_excluded_from_quantiles(self):
        valid = g.valid_salaries(self.pay, SPEC)
        self.assertEqual(valid.count(), 22)
        known = valid.where("salary_is_predicted IS NOT NULL")
        self.assertTrue(svc.dq.salary_cohorts(known, self.stats))
        self.assertFalse(svc.dq.salary_cohorts(known, self.stats.where("NOT is_suppressed")))

    def test_GL_17_multi_currency_isolation(self):
        self.assertEqual(self.groups["EUR", "annual", False].valid_observation_count, 1)
        self.assertEqual(len(self.groups), 4)

    def test_GL_18_multi_period_isolation(self):
        self.assertEqual(self.groups["GBP", "hourly", False].valid_observation_count, 1)
        self.assertEqual(self.groups["GBP", "annual", False].valid_observation_count, 10)

    def test_GL_19_predicted_true_false_and_null_excluded(self):
        self.assertNotIn(None, [k[2] for k in self.groups])
        self.assertEqual(sum(r.valid_observation_count for r in self.groups.values()), 21)
        self.assertEqual(self.groups["GBP", "annual", True].valid_observation_count, 9)

    def test_GL_20_salary_suppression_below_10(self):
        for r in self.groups.values():
            if r.valid_observation_count < 10:
                self.assertTrue(r.is_suppressed)
                self.assertEqual((r.salary_p25, r.salary_median, r.salary_p75), (None, None, None))

    def test_GL_21_salary_published_at_exactly_10(self):
        row = self.groups["GBP", "annual", False]
        self.assertFalse(row.is_suppressed)
        self.assertEqual(row.salary_median, 62500)

    def test_GL_22_salary_secondary_differencing_guard(self):
        # Local surface only. Public cross-release differencing remains deferred.
        self.assertFalse(inputs.settings.ALLOW_PUBLIC_METRICS or inputs.settings.ALLOW_PUBLICATION)
        self.assertFalse({"salary_sum", "salary_mean", "salary_min", "salary_max"} & set(self.stats.columns))
        self.assertEqual({r.valid_observation_count for r in self.groups.values() if not r.is_suppressed}, {10})

    def test_GL_23_exact_percentile_determinism(self):
        row = self.groups["GBP", "annual", False]
        self.assertEqual((row.salary_p25, row.salary_median, row.salary_p75), (51250, 62500, 73750))
        self.assertCountEqual(g.salary_statistics(self.pay.orderBy("posting_key"), SPEC).collect(),
                              list(self.groups.values()))

    def test_GL_24_utc_window_vs_asia_tashkent_gold_core(self):
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Tashkent")
        try:
            with self.assertRaisesRegex(ValueError, "UTC"):
                svc._session()
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")
        df = svc._session().sql("""SELECT timestamp(d) published_at FROM VALUES
            ('2026-05-31T23:59:59Z'), ('2026-06-01T00:00:00Z'),
            ('2026-06-09T23:59:59Z'), ('2026-06-10T00:00:00Z') AS t(d)""")
        self.assertEqual(g._period(df, SPEC).count(), 2)

    def test_GL_25_market_trends_published_vs_first_seen(self):
        self.assertEqual(len(self.days), 9)
        self.assertEqual(self.days[3].published_posting_count, 1)
        self.assertEqual(self.days[3].first_observed_posting_count, 0)
        self.assertEqual(sum(r.published_posting_count for r in self.days.values()), 1)

    def test_GL_26_quarantine_resolution_first_seen_reconciliation(self):
        self.assertEqual(self.days[2].first_observed_posting_count, 1)
        self.assertEqual(self.days[6].first_observed_posting_count, 0)
        self.assertEqual(sum(r.first_observed_posting_count for r in self.days.values()), 1)

    def test_GL_27_dictionary_v1_v2_reproducibility_no_current_skill_backfill(self):
        other = self.skills.withColumn("dictionary_version", F.lit(2)).withColumn("skill_id", F.lit("new"))
        mixed = self.skills.union(other)
        ids = mixed.select("skill_id", "dictionary_version")
        self.assertCountEqual(g.skill_demand(self.pop, mixed, ids, SPEC).collect(), self.demand.values())
        self.assertFalse(g.eligible(self.pop, replace(SPEC, dictionary_version=2)).take(1))

        # Directly exercise gold_service._materialize()'s actual stale-skill-evidence guard.
        role_df = self.spark.sql("""SELECT true is_enabled, 1 dictionary_version, 'data_engineer' role_id,
            'Data Engineer' canonical_role_name, timestamp('2026-01-01') effective_from,
            cast(NULL AS timestamp) effective_to""")
        skill_df = self.spark.sql("""SELECT true is_enabled, 1 dictionary_version, skill_id,
            skill_id canonical_skill_name, timestamp('2026-01-01') effective_from,
            cast(NULL AS timestamp) effective_to FROM VALUES ('sql'),('python'),('apache_spark'),('pyspark'),('sql_server') AS t(skill_id)""")
        country_df = self.spark.sql("SELECT 'test_publisher' source_id, 'GB' country_code, 'United Kingdom' country_name")
        cp_df = self.spark.sql(f"""SELECT '{SPEC.scope_id}' scope_id, '{SPEC.bronze_run_id}' last_successful_run_id,
            timestamp('2026-06-01') last_complete_window_start, timestamp('2026-06-10') last_complete_window_end""")
        qm_df = self.spark.sql(f"""SELECT '{SPEC.bronze_run_id}' run_id, 'test_publisher' source_id,
            '{SPEC.scope_id}' scope_id, 'SUCCESS' request_status, 0 records_received,
            parse_json('{{"page":1}}') request_params""")
        hist_df = self.pop.selectExpr(
            "posting_key", "1 version_number", "timestamp('2026-06-01') valid_from",
            "cast(NULL AS timestamp) valid_to", "true is_current", "role_id", "record_status",
            "sha2(posting_key, 256) business_hash")
        cur_df = self.pop.withColumn(
            "source_job_id", F.element_at(F.split("posting_key", ":"), 3)
        ).withColumn("first_seen_at", F.col("last_seen_at")).withColumn(
            "transformation_version", F.lit(1)
        ).withColumn("business_hash", F.sha2("posting_key", 256))
        obs_df = self.pop.selectExpr("'test_publisher' source_id", "posting_key", "timestamp('2026-06-02') observed_at",
                                     "'b' run_id")
        stale_row = self.frame(
            [{"posting_key": "test_publisher:GB:101", "skill_id": "unlisted_v1_skill", "dictionary_version": 1}],
            "posting_key STRING, skill_id STRING, dictionary_version INT")
        base_frames = dict(
            role_aliases=role_df, skill_dictionary=skill_df, country_config=country_df,
            checkpoints=cp_df, query_manifests=qm_df, job_postings=cur_df,
            job_postings_history=hist_df, posting_observations=obs_df,
            job_skills=mixed.union(stale_row),
        )
        ctx = {"barrier": {
            "reference_us": inputs.permissions.epoch_micros(SPEC.cutoff),
            "silver_version": 1,
            "bronze_end_us": inputs.permissions.epoch_micros(SPEC.cutoff),
        }}
        with (patch.object(writer, "write_snapshot", side_effect=lambda _s, _r, _n, df: df),
              patch.object(svc.dq, "record")):
            with self.assertRaisesRegex(ValueError, "Stale skill evidence"):
                svc._materialize(self.spark, RUN, SPEC, ctx, base_frames)
            # Without the unlisted v1 skill, the extra v2 skill row is cleanly ignored.
            clean_frames = dict(base_frames, job_skills=mixed)
            received, displayed = svc._materialize(self.spark, RUN, SPEC, ctx, clean_frames)
            self.assertEqual((received, displayed), (4, 2))

    def test_GL_28_unaligned_or_expired_dictionary_blocks_gold_build(self):
        country = self.spark.sql("SELECT 'test_publisher' source_id, 'GB' country_code, 'United Kingdom' country_name")
        role_ok = self.spark.sql("""SELECT true is_enabled, 1 dictionary_version, 'data_engineer' role_id,
            'Data Engineer' canonical_role_name, timestamp('2026-01-01') effective_from,
            timestamp('2026-06-10') effective_to""")
        skill_ok = self.spark.sql("""SELECT true is_enabled, 1 dictionary_version, 'sql' skill_id,
            'SQL' canonical_skill_name, timestamp('2026-01-01') effective_from,
            timestamp('2026-06-10') effective_to""")
        def ctx_at(dt):
            return {"barrier": {"reference_us": inputs.permissions.epoch_micros(dt)}}
        def us_offset(dt, delta_us):
            from datetime import timedelta
            return dt + timedelta(microseconds=delta_us)

        start = SPEC.cutoff.replace(month=1, day=1)
        end = SPEC.cutoff  # 2026-06-10T00:00:00Z

        # 1. Exact effective-time boundaries [effective_from, effective_to)
        with self.assertRaisesRegex(ValueError, "Missing effective dictionary"):
            svc._labels(dict(role_aliases=role_ok, skill_dictionary=skill_ok, country_config=country),
                        SPEC, ctx_at(us_offset(start, -1)))
        labels_start, _ = svc._labels(dict(role_aliases=role_ok, skill_dictionary=skill_ok, country_config=country),
                                      SPEC, ctx_at(start))
        self.assertTrue(labels_start.take(1))
        labels_last_us, _ = svc._labels(dict(role_aliases=role_ok, skill_dictionary=skill_ok, country_config=country),
                                        SPEC, ctx_at(us_offset(end, -1)))
        self.assertTrue(labels_last_us.take(1))
        with self.assertRaisesRegex(ValueError, "Missing effective dictionary"):
            svc._labels(dict(role_aliases=role_ok, skill_dictionary=skill_ok, country_config=country),
                        SPEC, ctx_at(end))

        # 2. Disabled role or skill dictionary
        role_dis = role_ok.withColumn("is_enabled", F.lit(False))
        skill_dis = skill_ok.withColumn("is_enabled", F.lit(False))
        for label, r_df, s_df in [
            ("role disabled", role_dis, skill_ok),
            ("skill disabled", role_ok, skill_dis),
            ("skill missing", role_ok, skill_ok.limit(0)),
            ("unaligned version", role_ok, skill_ok.withColumn("dictionary_version", F.lit(2))),
        ]:
            with self.subTest(case=label), self.assertRaisesRegex(ValueError, "Missing effective dictionary"):
                svc._labels(dict(role_aliases=r_df, skill_dictionary=s_df, country_config=country),
                            SPEC, ctx_at(start))

        # 3. Duplicate conflicting labels for same (facet, value)
        skill_dup = skill_ok.union(skill_ok.withColumn("canonical_skill_name", F.lit("Structured Query Language")))
        with self.assertRaisesRegex(ValueError, "Invalid or ambiguous facet dictionary"):
            svc._labels(dict(role_aliases=role_ok, skill_dictionary=skill_dup, country_config=country),
                        SPEC, ctx_at(start))

    def test_GL_29_dictionary_version_tagged_explicitly(self):
        self.assertEqual({r.dictionary_version for r in self.demand.values()}, {1})
        self.assertEqual({r.snapshot_id for r in self.demand.values()}, {SPEC.snapshot_id})

    def test_GL_30_internal_analytics_permission_gate(self):
        self.assertEqual(self.grants()["INTERNAL_ANALYTICS"], ["INTERNAL_ANALYTICS", 1])
        with patch.object(inputs.permissions, "evaluate_source_permission", return_value={"decision": "DENIED"}):
            with self.assertRaisesRegex(ValueError, "Grant denied"):
                self.grants()

    def test_GL_33_over_10_permission_versions_revocation_gold_core(self):
        config = self.spark.sql("""SELECT source_id, 'GB' country_code, true is_enabled
            FROM VALUES ('test_publisher') AS t(source_id)""")

        def build_history(active_approved=False):
            recs = [dict(source_id="test_publisher", permission_id=r, permission_type=r,
                         permission_version=1, permission_status="APPROVED", evidence_reference="fixture",
                         effective_from="2026-01-01", effective_to=None, retention_days=None)
                    for r in ("INTERNAL_TRANSFORMATION", "HISTORICAL_RETENTION")]
            # 10 historical expired INTERNAL_ANALYTICS APPROVED rows (v1..v10)
            for v in range(1, 11):
                recs.append(dict(
                    source_id="test_publisher", permission_id=f"ia_v{v}",
                    permission_type="INTERNAL_ANALYTICS", permission_version=v,
                    permission_status="APPROVED", evidence_reference="fixture",
                    effective_from=f"2025-{v:02d}-01",
                    effective_to=("2026-07-01" if (active_approved and v == 10) else f"2025-{v:02d}-20"),
                    retention_days=None))
            # v11: authoritative active REVOKED beyond LIMIT 10
            recs.append(dict(
                source_id="test_publisher", permission_id="ia_v11",
                permission_type="INTERNAL_ANALYTICS", permission_version=11,
                permission_status="REVOKED", evidence_reference="revocation-ref",
                effective_from="2026-06-01", effective_to=None, retention_days=None))
            # v12: future PENDING
            recs.append(dict(
                source_id="test_publisher", permission_id="ia_v12",
                permission_type="INTERNAL_ANALYTICS", permission_version=12,
                permission_status="PENDING", evidence_reference=None,
                effective_from="2027-01-01", effective_to=None, retention_days=None))
            return self.frame(recs, """source_id STRING, permission_id STRING, permission_type STRING,
                permission_version INT, permission_status STRING, evidence_reference STRING,
                effective_from TIMESTAMP, effective_to TIMESTAMP, retention_days INT""")

        # Case 1: Isolated active REVOKED v11 (no overlapping APPROVED row).
        # Verifies exact REVOKED decision AND reason (not masked by ambiguity guard!).
        h_isolated = build_history(active_approved=False)
        h_isolated.createOrReplaceTempView("qa_perm_revoked_isolated")
        with patch.object(inputs.permissions, "_table", return_value="qa_perm_revoked_isolated"):
            verdict = inputs.permissions.evaluate_source_permission(
                "test_publisher", "INTERNAL_ANALYTICS", at=SPEC.cutoff)
            self.assertEqual(verdict["decision"], "DENIED")
            self.assertEqual(verdict["permission_status"], "REVOKED")
            self.assertEqual(verdict["reason"], "active REVOKED record")
            self.assertIsNone(verdict["permission_id"])
            self.assertEqual([r["permission_version"] for r in verdict["active_records"]], [11])
            with self.assertRaisesRegex(ValueError, "Grant denied"):
                inputs.authorize(dict(source_config=config, country_config=config,
                                      source_permissions=h_isolated), SPEC, SPEC.cutoff)

        # Case 2: Overlapping active APPROVED v10 + active REVOKED v11.
        # Shared resolver STILL reports exact REVOKED dominance (not generic conflict).
        h_overlap = build_history(active_approved=True)
        h_overlap.createOrReplaceTempView("qa_perm_revoked_overlap")
        with patch.object(inputs.permissions, "_table", return_value="qa_perm_revoked_overlap"):
            verdict_ov = inputs.permissions.evaluate_source_permission(
                "test_publisher", "INTERNAL_ANALYTICS", at=SPEC.cutoff)
            self.assertEqual(verdict_ov["decision"], "DENIED")
            self.assertEqual(verdict_ov["permission_status"], "REVOKED")
            self.assertEqual(verdict_ov["reason"], "active REVOKED record")
            self.assertEqual(sorted(r["permission_version"] for r in verdict_ov["active_records"]), [10, 11])
            # Gold's independent guard also fails closed on >1 active row.
            with self.assertRaisesRegex(ValueError, "ambiguous active grant"):
                inputs.authorize(dict(source_config=config, country_config=config,
                                      source_permissions=h_overlap), SPEC, SPEC.cutoff)

    def test_GL_34_mixed_authorized_and_denied_sources(self):
        with self.assertRaisesRegex(ValueError, "Missing"):
            self.grants(source="mock")
        self.assertEqual(self.home.posting_count, 4)
        self.assertEqual(self.demand["sql_server"].posting_count_with_skill, 0)

    def test_GL_35_retention_days_enforcement(self):
        with self.assertRaisesRegex(ValueError, "Finite retention"):
            self.grants(retention=1)

    def test_GL_36_empty_silver_valid_gold_snapshot(self):
        empty = self.pop.limit(0)
        self.assertEqual(g.homepage_metrics(empty, SPEC).first().posting_count, 0)
        rows = g.skill_demand(empty, self.skills, self.ids, SPEC).collect()
        self.assertTrue(rows)
        self.assertTrue(all(r.eligible_posting_count == 0 and r.demand_ratio is None for r in rows))

    def test_GL_37_missing_optional_dimensions_honest_null_unknown(self):
        unknown = self.pop.withColumn("work_mode", F.lit("unknown")).withColumn("location_name", F.lit("  "))
        rows = g.job_explorer(unknown, self.skills, SPEC).collect()
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(r.mode is None and r.location is None for r in rows))

    def test_GL_38_empty_complete_vs_incomplete_vs_unknown_coverage(self):
        base_ev = dict(window_start=SPEC.cutoff.replace(day=1), window_end=SPEC.cutoff,
                       completed_pages=1, retrieved_records=0, requests_ok=True, last_complete_at=SPEC.cutoff)
        empty_hist = self.history.limit(0).withColumn("published_at", F.lit(None).cast("timestamp"))
        empty_obs = self.spark.sql("SELECT '' source_id, '' posting_key, cast(NULL AS timestamp) observed_at WHERE false")

        # 1. Verified COMPLETE empty retrieval -> succeeds; market_trends counts are 0.
        complete_frame = g.source_coverage(self.spark, SPEC, base_ev)
        self.assertEqual((complete_frame.first().coverage_status, complete_frame.first().reason_code),
                         ("COMPLETE", "verified_empty"))
        mt_complete = g.market_trends(empty_hist, empty_obs, SPEC, True)
        self.assertTrue(all(r.published_posting_count == 0 and r.first_observed_posting_count == 0
                            for r in mt_complete.collect()))
        self.assertTrue(svc.dq.reconcile("source_coverage", complete_frame, complete_frame))
        self.assertTrue(svc.dq.reconcile("market_trends", mt_complete, mt_complete))

        # 2. Incomplete outcomes: UNKNOWN, PARTIAL (window_gap), FAILED (requests_ok=False ->
        #    evaluate_coverage maps to PARTIAL/request_failure), and NO_DATA without
        #    authoritative completeness (planned_pages=0, stable_total=False -> PARTIAL/no_pages_planned).
        incomplete_cases = [
            ("UNKNOWN", SPEC, {}, "UNKNOWN", "missing_evidence"),
            ("PARTIAL_WINDOW", SPEC, dict(base_ev, window_start=SPEC.cutoff.replace(day=2)), "PARTIAL", "window_gap"),
            ("FAILED_REQUEST", SPEC, dict(base_ev, requests_ok=False), "PARTIAL", "request_failure"),
            ("NO_DATA_UNPROVEN", replace(SPEC, planned_pages=0, source_reported_total=0, stable_total=False),
             dict(base_ev, completed_pages=0), "PARTIAL", "no_pages_planned"),
        ]
        for label, case_spec, ev, expected_status, expected_reason in incomplete_cases:
            with self.subTest(case=label):
                cov = g.source_coverage(self.spark, case_spec, ev)
                row = cov.first()
                self.assertEqual((row.coverage_status, row.reason_code, row.coverage_complete),
                                 (expected_status, expected_reason, False))
                self.assertFalse(svc.dq.reconcile("source_coverage", cov, cov))
                mt = g.market_trends(empty_hist, empty_obs, case_spec, False)
                self.assertTrue(all(r.published_posting_count is None and r.first_observed_posting_count is None
                                    for r in mt.collect()))
                self.assertFalse(svc.dq.reconcile("market_trends", mt, mt))
                # Confirm CriticalFailure is raised when recording failed coverage DQ.
                with patch.object(svc.dq, "merge"):
                    with self.assertRaises(svc.dq.CriticalFailure):
                        svc.dq.record(self.spark, RUN, "source_coverage", False, row.coverage_status)

        # 3. Regression: stable totals alone cannot prove an empty retrieval.
        zero_plan_stable = g.source_coverage(
            self.spark, replace(SPEC, planned_pages=0, source_reported_total=0, stable_total=True),
            dict(base_ev, completed_pages=0))
        zero = zero_plan_stable.first()
        self.assertEqual((zero.coverage_status, zero.reason_code, zero.coverage_complete),
                         ("PARTIAL", "no_pages_planned", False))
        self.assertFalse(svc.dq.reconcile("source_coverage", zero_plan_stable, zero_plan_stable))

        # 4. BLOCKED outcome: denied permission blocks build_gold before source_coverage writes
        #    and releases the exclusive guard cleanly after terminal block write succeeds.
        with (patch.object(inputs, "isolated"),
              patch.object(ownership, "exclusive") as excl,
              patch.object(ownership, "assert_owner"),
              patch.object(svc, "_session", return_value=self.spark),
              patch.object(writer, "restore_inputs", return_value=None),
              patch.object(svc, "_run", return_value=Mock(
                  environment="test", run_id=RUN, pipeline_name="gold_core",
                  source_id=SPEC.source_id, country_code=SPEC.country_code,
                  role_id="gold", status="CREATED", snapshot_id=None)),
              patch.object(svc, "_registry", return_value=self.spark.sql("SELECT 1 WHERE false")),
              patch.object(svc.rm, "initialize_run"),
              patch.object(svc.rm, "block_run") as block_run,
              patch.object(inputs, "capture", side_effect=ValueError("Grant denied")),
              patch.object(writer, "write_snapshot") as write_snap,
              patch.object(self.spark, "table", return_value=self.spark.sql(
                  f"SELECT '{RUN}' run_id, 'CREATED' status, 'gold_core' pipeline_name, cast(NULL AS string) snapshot_id"))):
            with self.assertRaisesRegex(svc.CaptureBlocked, "Gold capture blocked") as caught:
                svc.build_gold(RUN, SPEC)
            self.assertIsInstance(caught.exception.__cause__, ValueError)
            self.assertIn("Grant denied", str(caught.exception.__cause__))
            block_run.assert_called_once_with(RUN, "GOLD_CAPTURE_BLOCKED")
            excl.return_value.__enter__.return_value.release.assert_called_once_with(self.spark)
            write_snap.assert_not_called()

    def test_GL_39_pinned_delta_input_reproducibility_identical_output(self):
        reader = Mock()
        pins = dict.fromkeys(inputs.dependencies(), 7)
        versions = {7: self.pop}
        reader.read.option.side_effect = lambda option, v: Mock(table=lambda name: versions[v])
        for latest in (self.pop, self.pop.limit(0)):
            versions[8] = latest
            pinned = inputs.read_pins(reader, pins)
            self.assertEqual(g.homepage_metrics(pinned["job_postings"], SPEC).first(), self.home)
        reader.read.option.assert_called_with("versionAsOf", 7)
        self.assertEqual(reader.read.option.call_count, 2 * len(pins))

    def test_GL_40_full_snapshot_rebuild_equivalence_after_role_flip(self):
        # Move a posting out of scope, then restore the original pinned population.
        flipped = self.pop.withColumn("role_id", F.when(~F.col("posting_key").endswith(":102"), F.col("role_id")))
        self.assertEqual(g.homepage_metrics(g.eligible(flipped, SPEC), SPEC).first().posting_count, 3)
        rebuilt = g.job_explorer(g.eligible(self.all_rows, SPEC), self.skills, SPEC)
        self.assertCountEqual(rebuilt.collect(), self.cards.collect())

    def test_GL_41_recovery_replay_failure_injection_g_f01_g_f07(self):
        # Inject ambiguous MERGE results at each dataset boundary, without a Delta runtime.
        running = self.spark.sql(f"""SELECT '{RUN}' run_id, '{SPEC.snapshot_id}' snapshot_id,
            'RUNNING' status, 'gold_core' pipeline_name""")
        for name in writer.KEYS:
            with self.subTest(name=name), patch.object(ownership, "acquire") as acquire:
                acquire.return_value.run_id = RUN
                db = Mock()
                dropped = []
                db.catalog.dropTempView.side_effect = lambda view: dropped.append(
                    (view, self.spark.catalog.dropTempView(view)))
                db.table.return_value = running
                db.sql.side_effect = TimeoutError("unknown write outcome")
                with self.assertRaises(TimeoutError), ownership.exclusive(db, RUN):
                    writer.write_snapshot(db, RUN, name, running)
                acquire.return_value.check.assert_called_once_with(db)
                acquire.return_value.release.assert_not_called()
                sql = db.sql.call_args.args[0]
                view = sql.split(" USING ")[1].split()[0]
                self.assertEqual(dropped, [(view, True)])
                self.assertIn(f"MERGE INTO joblens.test.gold_{name}", sql)
                self.assertIn(f"AND t.snapshot_id='{SPEC.snapshot_id}' THEN DELETE", sql)

    def test_GL_42_previous_snapshot_immutability_rejects_overwrite(self):
        db = Mock()
        db.table.return_value = self.spark.sql(f"""SELECT '{RUN}' run_id, '{SPEC.snapshot_id}' snapshot_id,
            'SUCCESS' status, 'gold_core' pipeline_name""")
        with self.assertRaisesRegex(ValueError, "Immutable"):
            writer.write_snapshot(db, RUN, "job_explorer", self.cards)
        db.sql.assert_not_called()

    def test_GL_43_terminal_run_replay_strict_noop(self):
        with (patch.object(writer, "restore_inputs", return_value=(SPEC, {})),
              patch.object(svc, "_run", return_value=Mock(status="SUCCESS")),
              patch.object(svc, "is_gold_ready", return_value=True) as ready,
              patch.object(ownership, "exclusive") as claim, patch.object(writer, "write_snapshot") as write):
            self.assertTrue(svc.build_gold(RUN)["recovery"])
            ready.return_value = False
            with self.assertRaisesRegex(ValueError, "lost readiness"):
                svc.build_gold(RUN)
            claim.assert_not_called()
            write.assert_not_called()

    def test_GL_44_production_isolation_zero_rows_in_gold_prod(self):
        db = Mock()
        for name in writer.KEYS:
            self.assertEqual(inputs.table("gold", name), "joblens.test.gold_" + name)
            with self.assertRaisesRegex(ValueError, "Outside test"):
                writer.merge(db, RUN, self.cards, "joblens.gold." + name, "true", "")
        db.sql.assert_not_called()

    def test_GL_45_concurrent_builds_no_temp_view_collision(self):
        barrier = Barrier(2)
        def concurrent(_):
            db, frame = Mock(), Mock()
            db.sql.side_effect = lambda sql: barrier.wait(timeout=10)
            writer.merge(db, RUN, frame, inputs.table("gold", "job_explorer"), "true", "")
            view = frame.createOrReplaceTempView.call_args.args[0]
            db.catalog.dropTempView.assert_called_once_with(view)
            return view
        with patch.object(ownership, "assert_owner"), ThreadPoolExecutor(2) as pool:
            self.assertEqual(len(set(pool.map(concurrent, range(2)))), 2)

    def test_GL_46_spark_explain_plan_sanity(self):
        plan = g.job_explorer(self.pop, self.skills, SPEC)._jdf.queryExecution().executedPlan().toString()
        self.assertIn("Window", plan)
        for node in ("CartesianProduct", "PythonUDF", "BatchEvalPython"):
            self.assertNotIn(node, plan)

    def test_GL_LINEAGE_snapshot_input_lineage_table_complete(self):
        deps = inputs.dependencies()
        context = dict(pins=dict.fromkeys(deps, 1), identities=dict(deps),
                       grants={r: [r, 1] for r in inputs.RIGHTS},
                       barrier=dict(reference_us=1, silver_version=1, bronze_end_us=1, silver_end_us=2))
        frame = writer.input_frame(self.spark, RUN, SPEC, context)
        self.assertEqual(frame.count(), 13)
        db = Mock()
        db.table.return_value = frame
        self.assertEqual(writer.restore_inputs(db, RUN), (SPEC, context))
        db.table.return_value = frame.limit(12)
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            writer.restore_inputs(db, RUN)

    def test_GL_ROW_ID_published_at_desc_posting_key_asc(self):
        tie = self.pop.withColumn("published_at", F.lit(SPEC.cutoff))
        rows = g.job_explorer(tie, self.skills, SPEC).orderBy("row_id").collect()
        self.assertEqual([(r.row_id, r.posting_key[-3:]) for r in rows], [(0, "101"), (1, "102")])
        self.assertEqual(self.cards.orderBy("row_id").first().posting_key[-3:], "102")
