"""JVM-backed PySpark runtime checks for Phase 6E Gold QA.

Mirrors tests/silver/test_dictionary_reproducibility.py (JVM-only local[1]
session, explicit UTC-aware fixtures, session timezone switching to
Asia/Tashkent and America/New_York).

Skips cleanly with an explicit diagnostic when a local JDK is not installed.
"""

from __future__ import annotations

import os
import shutil
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))


def _java_available() -> bool:
    java_home = os.environ.get("JAVA_HOME")
    if java_home and (Path(java_home) / "bin" / "java.exe").exists():
        return True
    if java_home and (Path(java_home) / "bin" / "java").exists():
        return True
    return shutil.which("java") is not None


@unittest.skipUnless(
    _java_available(),
    "SKIPPED_NO_JDK: JAVA_HOME points to missing JDK; run on JDK 21 or Databricks test cluster",
)
class SparkRuntimeGoldQATests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("JobLens Gold QA JVM runtime checks")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_spark_p0_02_standardization_null_to_empty(self):
        from data_platform.silver import standardization

        expr = standardization._norm_expr("col")
        val = self.spark.sql(f"SELECT {expr} AS v FROM (SELECT CAST(NULL AS STRING) AS col)").first()["v"]
        self.assertEqual(val, "")

    def test_spark_p0_06_naive_timestamp_literal_shift_in_tashkent(self):
        orig = self.spark.conf.get("spark.sql.session.timeZone")
        try:
            self.spark.conf.set("spark.sql.session.timeZone", "Asia/Tashkent")
            row = self.spark.sql(
                "SELECT unix_micros(timestamp('2026-06-09 22:00:00')) AS naive_us, "
                "       unix_micros(timestamp_micros(1781042400000000)) AS utc_us"
            ).first()
            self.assertEqual(row["utc_us"] - row["naive_us"], 5 * 3600 * 1_000_000)
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", orig)

    def test_spark_exact_percentile_matches_oracle(self):
        vals = ",".join(f"({v})" for v in (40000, 45000, 50000, 55000, 60000, 65000, 70000, 75000, 80000, 90000))
        row = self.spark.sql(
            f"SELECT percentile(CAST(v AS DECIMAL(12,2)), array(0.25, 0.5, 0.75)) AS q "
            f"FROM VALUES {vals} AS t(v)"
        ).first()["q"]
        self.assertEqual([float(x) for x in row], [51250.0, 62500.0, 73750.0])

    def test_spark_utc_date_bucketing_independent_of_session_tz(self):
        ts = datetime(2026, 6, 8, 22, 0, 0, tzinfo=timezone.utc)
        epoch_us = int(ts.timestamp() * 1_000_000)
        orig = self.spark.conf.get("spark.sql.session.timeZone")
        try:
            self.spark.conf.set("spark.sql.session.timeZone", "Asia/Tashkent")
            d_local = self.spark.sql(f"SELECT to_date(timestamp_micros({epoch_us})) AS d").first()["d"]
            # A UTC-to-UTC conversion is an identity. A local date cast
            # still uses the session timezone. Exercise the actual Gold gate.
            from data_platform.gold.gold_service import _session
            with self.assertRaisesRegex(ValueError, "UTC"):
                _session()
            self.spark.conf.set("spark.sql.session.timeZone", "UTC")
            d_utc = _session().sql(
                f"SELECT to_date(timestamp_micros({epoch_us})) AS d"
            ).first()["d"]
            self.assertEqual(str(d_local), "2026-06-09")
            self.assertEqual(str(d_utc), "2026-06-08")
        finally:
            self.spark.conf.set("spark.sql.session.timeZone", orig)


if __name__ == "__main__":
    unittest.main(verbosity=2)
