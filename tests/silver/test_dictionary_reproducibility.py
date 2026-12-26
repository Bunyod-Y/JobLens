"""JobLens Phase 5.1 dictionary reproducibility regression tests (R05 + R08).

Standalone local Spark unittest suite. It uses temporary views only - no Unity
Catalog, Delta writes, network calls or production resources.

R05 proves:
  * future dictionary versions are not selected before effective_from;
  * effective-date boundaries are half-open [effective_from, effective_to)
    and independent of the Spark session timezone;
  * historical replay uses an explicit UTC reference time, not wall-clock now;
  * explicitly pinned versions are validated at the same reference time, and
    missing/future/expired versions fail explicitly;
  * the common role/skill dictionary rule is preserved: a skill-only version
    never overrides a valid common version;
  * dictionary refreshes cannot fabricate source-driven SCD2 changes for
    unchanged source events, and repeated execution is deterministic;
  * Silver crash recovery keeps the run's pinned version and original
    reference-time context.

R08 proves:
  * Silver eligibility resolves an eligible common version at the reference
    time and requires enabled, effective rows in BOTH dictionaries;
  * an expired, disabled or mismatched dictionary blocks processing instead
    of silently classifying every posting as OUT_OF_SCOPE;
  * a blocked Silver run writes no transformation state.

Run from the repository root:
    python -B tests/silver/test_dictionary_reproducibility.py
"""
import os
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

REPO = Path(__file__).resolve().parents[2]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, IntegerType, StringType,
    StructField, StructType, TimestampType,
)

from data_platform.shared import metadata_reader as md
from data_platform.silver import role_classifier, scd_type2, silver_service as ssvc
from data_platform.silver import skill_extractor


# Fixture timestamps are explicitly UTC-aware: PySpark otherwise interprets
# naive datetimes in the client machine's local timezone when building rows.
JAN1 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
FEB1 = datetime(2026, 2, 1, 0, 0, 0, tzinfo=timezone.utc)
JAN15 = datetime(2026, 1, 15, 12, 0, 0, tzinfo=timezone.utc)

ROLE_SCHEMA = StructType([
    StructField("role_id", StringType()),
    StructField("canonical_role_name", StringType()),
    StructField("alias", StringType()),
    StructField("normalized_alias", StringType()),
    StructField("match_type", StringType()),
    StructField("matching_priority", IntegerType()),
    StructField("is_search_term", BooleanType()),
    StructField("is_enabled", BooleanType()),
    StructField("dictionary_version", IntegerType()),
    StructField("effective_from", TimestampType()),
    StructField("effective_to", TimestampType()),
])

SKILL_SCHEMA = StructType([
    StructField("skill_id", StringType()),
    StructField("canonical_skill_name", StringType()),
    StructField("skill_category", StringType()),
    StructField("alias", StringType()),
    StructField("normalized_alias", StringType()),
    StructField("match_type", StringType()),
    StructField("matching_priority", IntegerType()),
    StructField("is_enabled", BooleanType()),
    StructField("dictionary_version", IntegerType()),
    StructField("effective_from", TimestampType()),
    StructField("effective_to", TimestampType()),
])

SOURCE_CONFIG_SCHEMA = StructType([
    StructField("source_id", StringType()),
    StructField("is_enabled", BooleanType()),
])

DEFAULT_ROLE_ROWS = [
    # v1: January only; title 'Data Engineer' -> data_engineer
    ("data_engineer", "Data Engineer", "Data Engineer", "data engineer",
     "EXACT", 10, False, True, 1, JAN1, FEB1),
    ("data_engineer", "Data Engineer", "Data Eng", "data eng",
     "CONTAINS", 5, False, True, 1, JAN1, FEB1),
    # v2: effective from February; title 'Data Engineer' -> lead_data_engineer
    ("lead_data_engineer", "Lead Data Engineer", "Data Engineer",
     "data engineer", "EXACT", 10, False, True, 2, FEB1, None),
    ("lead_data_engineer", "Lead Data Engineer", "Data Eng", "data eng",
     "CONTAINS", 5, False, True, 2, FEB1, None),
]

DEFAULT_SKILL_ROWS = [
    # v1: January only (sql/python)
    ("sql", "SQL", "Programming Languages", "SQL", "sql",
     "CONTAINS", 10, True, 1, JAN1, FEB1),
    ("python", "Python", "Programming Languages", "Python", "python",
     "CONTAINS", 10, True, 1, JAN1, FEB1),
    # v2: effective from February (adds Apache Spark)
    ("sql", "SQL", "Programming Languages", "SQL", "sql",
     "CONTAINS", 10, True, 2, FEB1, None),
    ("python", "Python", "Programming Languages", "Python", "python",
     "CONTAINS", 10, True, 2, FEB1, None),
    ("apache_spark", "Apache Spark", "Data Engineering", "Apache Spark",
     "apache spark", "CONTAINS", 10, True, 2, FEB1, None),
]

STD_EVENT_SCHEMA = StructType([
    StructField("posting_key", StringType()),
    StructField("run_id", StringType()),
    StructField("payload_hash", StringType()),
    StructField("ingested_at", TimestampType()),
    StructField("observation_order", IntegerType()),
    StructField("job_title", StringType()),
    StructField("normalized_title", StringType()),
    StructField("company_name", StringType()),
    StructField("normalized_company_name", StringType()),
    StructField("location_name", StringType()),
    StructField("region_name", StringType()),
    StructField("city_name", StringType()),
    StructField("work_mode", StringType()),
    StructField("seniority_level", StringType()),
    StructField("contract_time", StringType()),
    StructField("contract_type", StringType()),
    StructField("salary_min", DoubleType()),
    StructField("salary_max", DoubleType()),
    StructField("salary_currency", StringType()),
    StructField("salary_period", StringType()),
    StructField("salary_is_predicted", BooleanType()),
    StructField("salary_midpoint", DoubleType()),
    StructField("salary_is_valid", BooleanType()),
    StructField("original_url", StringType()),
    StructField("published_at", TimestampType()),
    StructField("quality_flags", ArrayType(StringType())),
])

POSTING_SCHEMA = StructType([
    StructField("posting_key", StringType()),
    StructField("normalized_title", StringType()),
    StructField("description", StringType()),
])

_owned_spark = False


def _spark():
    """Reuse an active Spark session; otherwise create a local[1] session."""
    global _owned_spark
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    active = (SparkSession.builder.master("local[1]")
              .appName("JobLens dictionary reproducibility tests")
              .config("spark.driver.bindAddress", "127.0.0.1")
              .config("spark.ui.enabled", "false")
              .config("spark.ui.showConsoleProgress", "false")
              .config("spark.sql.session.timeZone", "UTC")
              .config("spark.sql.catalogImplementation", "in-memory")
              .config("spark.sql.shuffle.partitions", "1")
              .getOrCreate())
    _owned_spark = True
    active.sparkContext.setLogLevel("ERROR")
    return active


def _disabled(rows):
    """Copy fixture rows with is_enabled=False (same indexes for both dicts)."""
    return [r[:7] + (False,) + r[8:] for r in rows]


def _v1_only(rows):
    """Only the January v1 rows (expired at the February boundary)."""
    return [r for r in rows if r[8] == 1]


class DictionaryReproducibilityTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = _spark()

    @classmethod
    def tearDownClass(cls):
        if _owned_spark:
            cls.spark.stop()

    def setUp(self):
        # Resolve metadata table names to temp views - never UC/production.
        self.enterContext(patch.object(
            md, "table", side_effect=lambda layer, name: name))
        # Alias loaders materialize small driver-side rows too. Use the same
        # JVM-only boundary for their test DataFrames while exercising their
        # actual normalization, dictionary reads and Spark query plans.
        self.enterContext(patch.object(
            self.spark, "createDataFrame", side_effect=self.fixture_frame))
        self.install_source_config()
        self.install_roles(DEFAULT_ROLE_ROWS)
        self.install_skills(DEFAULT_SKILL_ROWS)

    def fixture_frame(self, rows, schema):
        """Use Spark literals to keep these local fixtures independent of Python workers."""
        frame = self.spark.range(0).select(*[
            F.lit(None).cast(field.dataType).alias(field.name) for field in schema])
        for row in rows:
            values = (row[field.name] for field in schema) if isinstance(row, dict) else row
            frame = frame.unionByName(self.spark.range(1).select(*[
                F.lit(value).cast(field.dataType).alias(field.name)
                for field, value in zip(schema, values, strict=True)]))
        return frame

    def install_source_config(self, enabled=True):
        self.fixture_frame(
            [("mock", enabled)], schema=SOURCE_CONFIG_SCHEMA) \
            .createOrReplaceTempView("source_config")

    def install_roles(self, rows):
        self.fixture_frame(rows, schema=ROLE_SCHEMA) \
            .createOrReplaceTempView("role_aliases")

    def install_skills(self, rows):
        self.fixture_frame(rows, schema=SKILL_SCHEMA) \
            .createOrReplaceTempView("skill_dictionary")

    def granted_permission(self):
        return patch.object(
            ssvc, "evaluate_source_permission",
            return_value={"decision": "GRANTED", "reason": "test",
                          "permission_status": "APPROVED",
                          "permission_id": "test-permission"})

    def std_events(self):
        """Two technical-only observations of one unchanged business state."""
        base = {
            "posting_key": "mock:GB:777", "job_title": "Data Engineer",
            "normalized_title": "data engineer", "company_name": "Acme",
            "normalized_company_name": "acme", "location_name": "London",
            "region_name": "Greater London", "city_name": "London",
            "work_mode": "unknown", "seniority_level": "unknown",
            "contract_time": "full_time", "contract_type": "permanent",
            "salary_min": 50000.0, "salary_max": 70000.0,
            "salary_currency": "GBP", "salary_period": "annual",
            "salary_is_predicted": False, "salary_midpoint": 60000.0,
            "salary_is_valid": True, "original_url": None,
            "published_at": None, "quality_flags": [],
        }
        rows = []
        for run_id, payload_hash, ts, order in (
                ("r1", "h1", datetime(2026, 1, 10, 8, 0, 0, tzinfo=timezone.utc), 0),
                ("r2", "h2", datetime(2026, 1, 20, 8, 0, 0, tzinfo=timezone.utc), 1)):
            rows.append(dict(base, run_id=run_id, payload_hash=payload_hash,
                             ingested_at=ts, observation_order=order))
        return self.fixture_frame(rows, schema=STD_EVENT_SCHEMA)

    def postings(self, description="We use SQL and Apache Spark"):
        return self.fixture_frame([
            ("mock:GB:777", "data engineer", description),
        ], schema=POSTING_SCHEMA)

    # ------------------------------------------------------------------
    # R05: dictionary resolution, effective dates and replay
    # ------------------------------------------------------------------

    def test_future_dictionary_version_not_selected_before_effective_from(self):
        rows = md.get_active_role_aliases(reference_time=JAN15)
        self.assertEqual(len(rows), 2)
        self.assertEqual({r["dictionary_version"] for r in rows}, {1})
        self.assertEqual({r["role_id"] for r in rows}, {"data_engineer"})

        skills = md.get_active_skill_dictionary(reference_time=JAN15)
        self.assertEqual({r["dictionary_version"] for r in skills}, {1})
        self.assertEqual({r["skill_id"] for r in skills}, {"sql", "python"})

        self.assertEqual(
            md.resolve_dictionary_version("role_aliases", JAN15), 1)
        self.assertEqual(
            md.resolve_dictionary_version("skill_dictionary", JAN15), 1)
        self.assertEqual(
            md.resolve_common_dictionary_version(reference_time=JAN15), 1)
        self.assertEqual(
            ssvc.resolve_dictionary_version(reference_time=JAN15), 1)

    def test_historical_replay_uses_reference_time_not_wall_clock(self):
        # Wall-clock now is after FEB1; a January reference still reproduces v1.
        jan_roles = md.get_active_role_aliases(reference_time=JAN15)
        feb_roles = md.get_active_role_aliases(reference_time=FEB1)
        self.assertEqual({r["dictionary_version"] for r in jan_roles}, {1})
        self.assertEqual({r["dictionary_version"] for r in feb_roles}, {2})

        jan_again = md.get_active_role_aliases(reference_time=JAN15)
        self.assertEqual(
            [r.asDict() for r in jan_again],
            [r.asDict() for r in jan_roles],
            "replaying the January reference after February must yield v1")

        events = self.std_events()
        jan_classified = role_classifier.classify_roles(
            events, reference_time=JAN15).orderBy("ingested_at").collect()
        feb_classified = role_classifier.classify_roles(
            events, reference_time=FEB1).orderBy("ingested_at").collect()
        self.assertEqual([r["role_id"] for r in jan_classified],
                         ["data_engineer", "data_engineer"])
        self.assertEqual([r["role_id"] for r in feb_classified],
                         ["lead_data_engineer", "lead_data_engineer"])

        jan_dv = md.resolve_common_dictionary_version(reference_time=JAN15)
        feb_dv = md.resolve_common_dictionary_version(reference_time=FEB1)
        jan_skills = skill_extractor.extract_skills(
            self.postings(), dictionary_version=jan_dv,
            reference_time=JAN15).orderBy("skill_id").collect()
        feb_skills = skill_extractor.extract_skills(
            self.postings(), dictionary_version=feb_dv,
            reference_time=FEB1).orderBy("skill_id").collect()
        self.assertEqual([(r["skill_id"], r["dictionary_version"])
                          for r in jan_skills], [("sql", 1)])
        self.assertEqual([(r["skill_id"], r["dictionary_version"])
                          for r in feb_skills], [("apache_spark", 2), ("sql", 2)])

        # Repeated execution is deterministic at the same explicit reference.
        jan_skills_again = skill_extractor.extract_skills(
            self.postings(), dictionary_version=jan_dv,
            reference_time=JAN15).orderBy("skill_id").collect()
        self.assertEqual([r.asDict() for r in jan_skills_again],
                         [r.asDict() for r in jan_skills])

    def test_explicit_version_selection_is_validated_at_reference_time(self):
        pinned_v1 = md.get_active_role_aliases(
            dictionary_version=1, reference_time=JAN15)
        self.assertEqual({r["dictionary_version"] for r in pinned_v1}, {1})
        self.assertEqual(
            md.resolve_common_dictionary_version(
                reference_time=JAN15, dictionary_version=1), 1)
        self.assertEqual(
            ssvc.resolve_dictionary_version(
                reference_time=JAN15, dictionary_version=1), 1)

        # Future version at January reference -> explicit failure.
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_role_aliases(dictionary_version=2, reference_time=JAN15)
        # Expired pinned version at February reference -> explicit failure.
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_role_aliases(dictionary_version=1, reference_time=FEB1)
        # Missing pinned version -> explicit failure.
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_role_aliases(dictionary_version=99, reference_time=JAN15)
        # Pinned skill dictionary and common pair are validated identically.
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_skill_dictionary(
                dictionary_version=1, reference_time=FEB1)
        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_common_dictionary_version(
                reference_time=JAN15, dictionary_version=2)
        with self.assertRaises(md.MetadataConfigurationError):
            ssvc.resolve_dictionary_version(
                reference_time=JAN15, dictionary_version=2)
        for bad in (0, -1, True):
            with self.assertRaises(md.MetadataConfigurationError):
                md.get_active_role_aliases(
                    dictionary_version=bad, reference_time=JAN15)

        pinned_v2 = md.get_active_skill_dictionary(
            dictionary_version=2, reference_time=FEB1)
        self.assertEqual({r["dictionary_version"] for r in pinned_v2}, {2})

    def test_effective_date_boundaries_are_half_open_utc(self):
        def version_at(ref):
            return md.resolve_dictionary_version("role_aliases", ref)

        self.assertEqual(version_at(JAN1), 1)  # effective_from inclusive
        self.assertEqual(
            version_at(datetime(2026, 1, 31, 23, 59, 59, 999999)), 1)
        self.assertEqual(version_at(FEB1), 2)  # effective_to exclusive
        # Aware timestamp converted to UTC: 2026-01-31 19:00-05:00 == FEB1 UTC.
        before = datetime(2026, 1, 31, 18, 59, 59,
                          tzinfo=timezone(timedelta(hours=-5)))
        boundary = datetime(2026, 1, 31, 19, 0, 0,
                            tzinfo=timezone(timedelta(hours=-5)))
        self.assertEqual(version_at(before), 1)
        self.assertEqual(version_at(boundary), 2)
        # ISO-8601 strings are accepted for run configuration.
        self.assertEqual(version_at("2026-02-01T00:00:00Z"), 2)
        # Before any effective version -> explicit failure.
        with self.assertRaises(md.MetadataConfigurationError):
            version_at(datetime(2025, 12, 31, 23, 59, 59))
        # Pinned version at its effective_to boundary is unavailable.
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_role_aliases(dictionary_version=1, reference_time=FEB1)

        # Explicit UTC reference is independent of the Spark session timezone.
        self.spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        try:
            with self.assertRaises(md.MetadataConfigurationError):
                version_at(JAN1 - timedelta(seconds=1))
            self.assertEqual(version_at(JAN1), 1)
            self.assertEqual(version_at(FEB1 - timedelta(microseconds=1)), 1)
            self.assertEqual(version_at(FEB1), 2)
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")

    def test_skill_only_version_does_not_override_common_version(self):
        # Skill-only v3 (future version, effective February) has no matching
        # role_aliases v3; the aligned common version must remain v2.
        self.install_skills(DEFAULT_SKILL_ROWS + [
            ("kafka", "Kafka", "Streaming", "Kafka", "kafka",
             "CONTAINS", 10, True, 3, FEB1, None),
        ])
        self.assertEqual(
            md.resolve_dictionary_version("role_aliases", FEB1), 2)
        self.assertEqual(
            md.resolve_dictionary_version("skill_dictionary", FEB1), 3)
        self.assertEqual(
            md.resolve_common_dictionary_version(reference_time=FEB1), 2)
        self.assertEqual(
            ssvc.resolve_dictionary_version(reference_time=FEB1), 2)
        self.assertEqual(
            ssvc.resolve_dictionary_version(reference_time=JAN15), 1)

        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_common_dictionary_version(
                reference_time=FEB1, dictionary_version=3)

        skills = skill_extractor.extract_skills(
            self.postings("We use SQL, Apache Spark and Kafka"),
            dictionary_version=2, reference_time=FEB1) \
            .orderBy("skill_id").collect()
        self.assertEqual([r["skill_id"] for r in skills],
                         ["apache_spark", "sql"])
        self.assertNotIn("kafka", {r["skill_id"] for r in skills})

        with self.granted_permission():
            eligible = ssvc.check_silver_eligibility(
                "mock", reference_time=FEB1)
        self.assertTrue(eligible["allowed"], eligible["reasons"])

    def test_missing_dictionary_versions_fail_explicitly(self):
        self.install_roles([])
        with self.assertRaises(md.MetadataConfigurationError) as ctx:
            md.get_active_role_aliases(reference_time=JAN15)
        self.assertIn("role_aliases", str(ctx.exception))
        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_common_dictionary_version(reference_time=JAN15)
        with self.assertRaises(md.MetadataConfigurationError):
            role_classifier.classify_roles(
                self.std_events(), reference_time=JAN15)

        # Disabled rows are unavailable even if present.
        self.install_skills([
            ("sql", "SQL", "Programming Languages", "SQL", "sql",
             "CONTAINS", 10, False, 1, JAN1, None),
        ])
        with self.assertRaises(md.MetadataConfigurationError):
            md.get_active_skill_dictionary(reference_time=JAN15)

        # No common role/skill version -> explicit failure.
        self.install_roles([
            ("data_engineer", "Data Engineer", "Data Engineer",
             "data engineer", "EXACT", 10, False, True, 1, JAN1, None),
        ])
        self.install_skills([
            ("sql", "SQL", "Programming Languages", "SQL", "sql",
             "CONTAINS", 10, True, 7, JAN1, None),
        ])
        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_common_dictionary_version(reference_time=JAN15)

        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_dictionary_version("unknown_dictionary", JAN15)
        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_dictionary_version("role_aliases", "not-a-timestamp")

    def test_dictionary_refresh_does_not_fabricate_scd2_versions(self):
        jan_classified = role_classifier.classify_roles(
            self.std_events(), dictionary_version=1,
            reference_time=JAN15)
        jan_versions = scd_type2.build_versions(
            scd_type2.with_business_hash(jan_classified),
            transformation_version=1, dictionary_version=1,
            processed_at="2026-01-16 00:00:00").orderBy("version_number").collect()
        # Two technical-only source events = ONE business version.
        self.assertEqual(len(jan_versions), 1)
        self.assertEqual(jan_versions[0]["version_number"], 1)
        self.assertEqual(jan_versions[0]["role_id"], "data_engineer")
        self.assertEqual(jan_versions[0]["dictionary_version"], 1)
        jan_hash = jan_versions[0]["business_hash"]

        # After the v2 refresh (effective February), replaying the January
        # reference still yields the identical single version/hash.
        replay_versions = scd_type2.build_versions(
            scd_type2.with_business_hash(role_classifier.classify_roles(
                self.std_events(), reference_time=JAN15)),
            transformation_version=1, dictionary_version=1,
            processed_at="2026-02-15 00:00:00").orderBy("version_number").collect()
        self.assertEqual(len(replay_versions), 1)
        self.assertEqual(replay_versions[0]["business_hash"], jan_hash)
        self.assertEqual(replay_versions[0]["role_id"], "data_engineer")
        self.assertEqual(replay_versions[0]["valid_from"],
                         jan_versions[0]["valid_from"])
        # Recovery pinned to the original version context is likewise stable.
        pinned_versions = scd_type2.build_versions(
            scd_type2.with_business_hash(role_classifier.classify_roles(
                self.std_events(), dictionary_version=1,
                reference_time=JAN15)),
            transformation_version=1, dictionary_version=1,
            processed_at="2026-02-15 00:00:00").orderBy("version_number").collect()
        self.assertEqual([r.asDict() for r in pinned_versions],
                         [r.asDict() for r in replay_versions])

        # Using the February dictionary on the SAME source events changes the
        # classification but still produces ONE version (no source-driven
        # SCD2 boundary fabricated by the dictionary refresh itself).
        feb_classified = role_classifier.classify_roles(
            self.std_events(), dictionary_version=2, reference_time=FEB1)
        feb_versions = scd_type2.build_versions(
            scd_type2.with_business_hash(feb_classified),
            transformation_version=1, dictionary_version=2,
            processed_at="2026-02-15 00:00:00").orderBy("version_number").collect()
        self.assertEqual(len(feb_versions), 1)
        self.assertEqual(feb_versions[0]["version_number"], 1)
        self.assertEqual(feb_versions[0]["role_id"], "lead_data_engineer")
        self.assertEqual(feb_versions[0]["valid_from"],
                         jan_versions[0]["valid_from"])
        self.assertEqual(feb_versions[0]["dictionary_version"], 2)

        # Deterministic repeated execution.
        repeat_versions = scd_type2.build_versions(
            scd_type2.with_business_hash(role_classifier.classify_roles(
                self.std_events(), dictionary_version=2,
                reference_time=FEB1)),
            transformation_version=1, dictionary_version=2,
            processed_at="2026-02-15 00:00:00").orderBy("version_number").collect()
        self.assertEqual(
            [r.asDict() for r in repeat_versions],
            [r.asDict() for r in feb_versions])

    def test_silver_recovery_preserves_run_dictionary_context(self):
        running = {"run_id": "run-jan", "status": "RUNNING",
                   "started_at": FEB1, "dictionary_version": 1,
                   "dictionary_reference_time": JAN15}
        ref, pinned = ssvc._resolve_dictionary_context(
            running, {"source_id": "mock", "country_code": "GB"})
        self.assertEqual(ref, JAN15.replace(tzinfo=None))
        self.assertEqual(pinned, 1)
        # Even replayed much later (February/later wall clock), the original
        # run reference + pinned version reproduce January v1 classification.
        classified = role_classifier.classify_roles(
            self.std_events(), dictionary_version=pinned,
            reference_time=ref).orderBy("ingested_at").collect()
        self.assertEqual([r["role_id"] for r in classified],
                         ["data_engineer", "data_engineer"])

        # A conflicting version request on recovery is refused.
        with self.assertRaises(ssvc.rm.RunConflictError):
            ssvc._resolve_dictionary_context(
                running, {"source_id": "mock", "country_code": "GB",
                          "dictionary_version": 2})

        # Recovery accepts equivalent instants expressed in different offsets.
        ref2, pin2 = ssvc._resolve_dictionary_context(
            running, {"reference_time": "2026-01-15T07:00:00-05:00",
                      "dictionary_version": 1})
        self.assertEqual(ref2, JAN15.replace(tzinfo=None))
        self.assertEqual(pin2, 1)
        with self.assertRaises(ssvc.rm.RunConflictError):
            ssvc._resolve_dictionary_context(running, {"reference_time": FEB1})

        created = {"run_id": "run-new", "status": "CREATED",
                   "started_at": FEB1, "dictionary_version": None}
        ref3, pin3 = ssvc._resolve_dictionary_context(
            created, {"source_id": "mock", "country_code": "GB"})
        self.assertEqual(ref3, FEB1.replace(tzinfo=None))
        self.assertIsNone(pin3)

    # ------------------------------------------------------------------
    # R08: missing/expired/disabled dictionary rows must block Silver
    # ------------------------------------------------------------------

    def test_silver_eligibility_blocks_expired_or_disabled_dictionaries(self):
        with self.granted_permission():
            jan_ok = ssvc.check_silver_eligibility(
                "mock", reference_time=JAN15)
            self.assertTrue(jan_ok["allowed"], jan_ok["reasons"])
            feb_ok = ssvc.check_silver_eligibility(
                "mock", reference_time=FEB1)
            self.assertTrue(feb_ok["allowed"], feb_ok["reasons"])
            # Pinned future/missing version at the reference time is blocked.
            blocked_pin = ssvc.check_silver_eligibility(
                "mock", reference_time=JAN15, dictionary_version=2)
            self.assertFalse(blocked_pin["allowed"])
            self.assertTrue(any("dictionaries unusable" in r
                                for r in blocked_pin["reasons"]))
            missing_pin = ssvc.check_silver_eligibility(
                "mock", reference_time=JAN15, dictionary_version=99)
            self.assertFalse(missing_pin["allowed"])

        # Entirely expired dictionaries (only v1 remains, ends at FEB1).
        self.install_roles(_v1_only(DEFAULT_ROLE_ROWS))
        self.install_skills(_v1_only(DEFAULT_SKILL_ROWS))
        with self.assertRaises(md.MetadataConfigurationError):
            md.resolve_common_dictionary_version(reference_time=FEB1)
        with self.assertRaises(md.MetadataConfigurationError):
            ssvc.resolve_dictionary_version(reference_time=FEB1)
        with self.granted_permission():
            expired = ssvc.check_silver_eligibility(
                "mock", reference_time=FEB1)
        self.assertFalse(expired["allowed"])
        self.assertTrue(any("dictionaries unusable" in r
                            for r in expired["reasons"]))
        # No silent OUT_OF_SCOPE classification when the dictionary is gone.
        with self.assertRaises(md.MetadataConfigurationError):
            role_classifier.classify_roles(
                self.std_events(), reference_time=FEB1)
        with self.assertRaises(md.MetadataConfigurationError):
            skill_extractor.extract_skills(
                self.postings(), dictionary_version=1, reference_time=FEB1)

        # Entirely disabled dictionaries at the reference time.
        self.install_roles(_disabled(DEFAULT_ROLE_ROWS))
        self.install_skills(_disabled(DEFAULT_SKILL_ROWS))
        with self.granted_permission():
            disabled = ssvc.check_silver_eligibility(
                "mock", reference_time=JAN15)
        self.assertFalse(disabled["allowed"])
        self.assertTrue(any("dictionaries unusable" in r
                            for r in disabled["reasons"]))
        with self.assertRaises(md.MetadataConfigurationError):
            role_classifier.classify_roles(
                self.std_events(), reference_time=JAN15)

        # Either required dictionary having no eligible rows blocks Silver.
        cases = (
            ("role_aliases expired",
             _v1_only(DEFAULT_ROLE_ROWS), DEFAULT_SKILL_ROWS, FEB1),
            ("skill_dictionary expired",
             DEFAULT_ROLE_ROWS, _v1_only(DEFAULT_SKILL_ROWS), FEB1),
            ("role_aliases disabled",
             _disabled(DEFAULT_ROLE_ROWS), DEFAULT_SKILL_ROWS, JAN15),
            ("skill_dictionary disabled",
             DEFAULT_ROLE_ROWS, _disabled(DEFAULT_SKILL_ROWS), JAN15),
        )
        for label, roles, skills, ref in cases:
            with self.subTest(label=label):
                self.install_roles(roles)
                self.install_skills(skills)
                with self.granted_permission():
                    result = ssvc.check_silver_eligibility(
                        "mock", reference_time=ref)
                self.assertFalse(result["allowed"], label)
                self.assertTrue(any("dictionaries unusable" in r
                                    for r in result["reasons"]), label)

    def test_blocked_silver_run_returns_blocked_without_transformation_writes(self):
        self.install_roles(_v1_only(DEFAULT_ROLE_ROWS))
        self.install_skills(_v1_only(DEFAULT_SKILL_ROWS))
        run = {"run_id": "run-blocked", "status": "CREATED",
               "started_at": FEB1, "dictionary_version": None}
        block_calls = []
        with self.granted_permission(), \
                patch.object(ssvc.rm, "initialize_run", return_value=run), \
                patch.object(ssvc, "_read_silver_run", return_value=run), \
                patch.object(ssvc.rm, "block_run",
                             side_effect=lambda rid, reason: block_calls.append(
                                 (rid, reason))):
            result = ssvc.run_silver_processing(
                {"source_id": "mock", "country_code": "GB",
                 "reference_time": FEB1},
                run_id="run-blocked")
        self.assertEqual(result["status"], "BLOCKED")
        self.assertFalse(result["replay"])
        self.assertFalse(result["eligibility"]["allowed"])
        self.assertEqual(len(block_calls), 1)
        self.assertEqual(block_calls[0][0], "run-blocked")
        self.assertTrue(block_calls[0][1].startswith(
            "silver_blocked:dictionaries unusable"))


    def test_r09_service_pins_and_recovers_explicit_context(self):
        stamp = "2026-01-15T12:00:00.123456Z"
        original_timezone = self.spark.conf.get("spark.sql.session.timeZone")
        self.addCleanup(self.spark.conf.set, "spark.sql.session.timeZone", original_timezone)
        self.spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        self.spark.sql("""
            SELECT 'r09' run_id, 'CREATED' status, timestamp('2026-02-01T00:00:00Z') started_at,
                   cast(NULL AS INT) transformation_version, cast(NULL AS INT) dictionary_version,
                   cast(NULL AS TIMESTAMP) dictionary_reference_time
        """).createOrReplaceTempView("pipeline_runs")
        self.spark.sql("""
            SELECT 'mock' source, timestamp('2026-02-01T00:00:00Z') ingested_at,
                   parse_json('{"country_code":"GB"}') request_context,
                   parse_json('{"id":"007"}') payload
        """).createOrReplaceTempView("adzuna_jobs")
        updates = []
        live = Mock()

        def sql(statement):
            if not statement.startswith("UPDATE"):
                return self.spark.sql(statement)
            self.spark._jsparkSession.sessionState().sqlParser().parsePlan(statement)
            updates.append(statement)
            reference = re.search(r"dictionary_reference_time = timestamp_micros\((-?\d+)\)",
                                  statement)[1]
            version = re.search(r"dictionary_version = (\d+)", statement)[1]
            transform = re.search(r"transformation_version = (\d+)", statement)[1]
            predicate = statement.split(" WHERE ", 1)[1]
            frame = self.spark.sql(f"""
                SELECT run_id, 'RUNNING' status, started_at,
                       {transform} transformation_version, {version} dictionary_version,
                       timestamp_micros({reference}) dictionary_reference_time
                FROM pipeline_runs WHERE {predicate}
            """)
            self.assertEqual(frame.count(), 1)
            frame.createOrReplaceTempView("pipeline_runs")

        live.sql.side_effect = sql
        scope = {"source_id": "mock", "country_code": "GB"}
        with (self.granted_permission(),
              patch.object(ssvc, "_spark", return_value=live),
              patch.object(ssvc.rm, "initialize_run", return_value={"run_id": "r09"}),
              patch.object(md, "get_checkpoint", return_value=None),
              patch.object(ssvc, "check_silver_eligibility",
                           wraps=ssvc.check_silver_eligibility) as check):
            for params in ({**scope, "reference_time": stamp, "transformation_version": 2}, scope):
                with self.assertRaises(ssvc.SilverInterrupt):
                    ssvc.run_silver_processing(params, run_id="r09",
                                               failure_injection={"point": "S-F01"})
            stored = ssvc._read_silver_run("r09")
            reference = datetime(2026, 1, 15, 12, microsecond=123456)
            self.assertEqual(stored["dictionary_reference_time"], reference)
            self.assertEqual(stored["started_at"], FEB1.replace(tzinfo=None))
            self.assertEqual((stored["dictionary_version"], stored["transformation_version"]), (1, 2))
            self.assertEqual(check.call_args.kwargs,
                             {"reference_time": reference, "dictionary_version": 1})
            for conflict in ({"reference_time": FEB1}, {"dictionary_version": 2},
                             {"transformation_version": 1}):
                with self.assertRaises(ssvc.rm.RunConflictError):
                    ssvc.run_silver_processing({**scope, **conflict}, run_id="r09", run_mode="RECOVERY")
        self.assertEqual(len(updates), 1)

    def test_r09_legacy_run_and_failed_pin_fail_closed(self):
        legacy = {"run_id": "legacy", "status": "RUNNING", "started_at": JAN15,
                  "dictionary_version": 1, "dictionary_reference_time": None}
        with self.assertRaisesRegex(ssvc.rm.RunConflictError, "complete durable dictionary context"):
            ssvc._resolve_dictionary_context(legacy, {"reference_time": JAN15})
        with (patch.object(ssvc, "_spark") as spark,
              patch.object(ssvc, "_read_silver_run", return_value=legacy)):
            with self.assertRaisesRegex(ssvc.rm.RunConflictError, "did not persist"):
                ssvc._start_silver_run("legacy", JAN15.replace(tzinfo=None), 1, 1)
        self.assertIn("status = 'CREATED'", spark.return_value.sql.call_args.args[0])

    def test_r09_migration_syntax_and_namespace(self):
        migration = (REPO / "data_platform/setup/12_dictionary_reference_time_migration.sql")
        blocks = re.findall(r"^BEGIN\n.*?^END;", migration.read_text(encoding="utf-8"),
                            flags=re.S | re.M)
        self.assertEqual(len(blocks), 2)
        sql_parser = self.spark._jsparkSession.sessionState().sqlParser()
        for block, scope in zip(blocks, ("test.metadata_pipeline_runs", "metadata.pipeline_runs")):
            sql_parser.parsePlan(block)
            self.assertIn(f"ALTER TABLE joblens.{scope} ADD COLUMNS", block)
            self.assertIn("dictionary_reference_time TIMESTAMP", block)
            self.assertIn("IF NOT EXISTS", block)
            self.assertNotIn("UPDATE", block)


if __name__ == "__main__":
    unittest.main(verbosity=2)
