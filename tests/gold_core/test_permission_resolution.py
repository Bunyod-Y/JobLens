"""Exercise the actual permission SQL on standalone Spark, with no remote catalog."""
from datetime import datetime, timedelta, timezone
import os
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from data_platform.shared import permissions as p

AT = datetime(2026, 11, 1, 6, 0, 0, 123456, tzinfo=timezone.utc)
US = p.epoch_micros(AT)


class PermissionResolution(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if any(os.getenv(k) for k in ("SPARK_REMOTE", "SPARK_CONNECT_MODE_ENABLED",
                                      "PYSPARK_GATEWAY_PORT", "DATABRICKS_RUNTIME_VERSION")):
            raise RuntimeError("Local Spark required")
        os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        cls.addClassCleanup(os.chdir, os.getcwd())
        os.chdir(scratch.name)
        cls.spark = (SparkSession.builder.master("local[1]").appName("permission-regression")
                     .config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")
        redirect = patch.object(p, "_table", return_value="permission_cases")
        redirect.start()
        cls.addClassCleanup(redirect.stop)

    def resolve(self, rows, when=AT):
        values = []
        for i, (status, start, end, evidence) in enumerate(rows, 1):
            stop = "NULL" if end is None else str(US + end)
            ref = "NULL" if evidence is None else f"'{evidence}'"
            values.append(f"('p{i}',{i},'{status}',{US + start},{stop},{ref})")
        self.spark.sql(f"""
            SELECT 'mock' source_id, 'API_ACCESS' permission_type, permission_id, permission_version,
                   permission_status, timestamp_micros(lo) effective_from,
                   timestamp_micros(cast(hi AS BIGINT)) effective_to, evidence_reference
            FROM VALUES {','.join(values)} AS grants(permission_id,permission_version,
                permission_status,lo,hi,evidence_reference)
        """).createOrReplaceTempView("permission_cases")
        return p.evaluate_source_permission("mock", "API_ACCESS", when)

    def test_boundaries_and_dst(self):
        rows = [("APPROVED", 0, 1, "ok")]
        for zone in ("UTC", "Asia/Tashkent", "America/New_York"):
            with self.subTest(zone=zone):
                self.spark.conf.set("spark.sql.session.timeZone", zone)
                for offset, expected in [(-1, p.DENIED), (0, p.GRANTED), (1, p.DENIED)]:
                    at = (AT + timedelta(microseconds=offset)).astimezone(ZoneInfo(zone))
                    result = self.resolve(rows, at)
                    self.assertEqual(result["evaluated_at_us"], US + offset)
                    self.assertEqual(result["decision"], expected)
        self.assertEqual(self.resolve(rows, AT.replace(tzinfo=None))["decision"], p.GRANTED)

    def test_long_history_and_attribution(self):
        history = [("APPROVED", -i-1, -i, "ok") for i in range(12)]
        approved = ("APPROVED", 0, None, "ok")
        result = self.resolve(history + [approved])
        self.assertEqual((result["decision"], result["permission_id"], result["permission_version"],
                          result["effective_from_us"]), ("GRANTED", "p13", 13, US))
        revoked = self.resolve([approved] + history + [("REVOKED", 0, None, None)])
        self.assertEqual((revoked["decision"], revoked["permission_status"]), ("DENIED", "REVOKED"))
        self.assertEqual(len(revoked["active_records"]), 2)

    def test_conflicts_and_evidence(self):
        approved = ("APPROVED", -1, 2, "ok")
        for status in ("APPROVED", "PENDING", "DENIED", "OTHER"):
            result = self.resolve([approved, (status, 0, 1, "ok")])
            self.assertEqual(result["decision"], p.DENIED)
            self.assertIn("conflict", result["reason"])
        for evidence in ("", "  ", None):
            self.assertEqual(self.resolve([("APPROVED", 0, None, evidence)])["decision"], p.DENIED)

    def test_active_pending_after_expired_approval(self):
        result = self.resolve([("APPROVED", -10, 0, "old"), ("PENDING", 0, None, "new")])
        self.assertEqual((result["decision"], result["permission_status"], result["reason"]),
                         (p.DENIED, "PENDING", "active permission is not APPROVED"))
        self.assertEqual([r["permission_id"] for r in result["active_records"]], ["p2"])
        self.assertIsNone(result["permission_id"])

    def test_inactive_and_missing(self):
        self.assertIn("expired", self.resolve([("APPROVED", -1, 0, "ok")])["reason"])
        self.assertEqual(self.resolve([("APPROVED", 1, 2, "ok")])["decision"], p.DENIED)
        self.assertEqual(p.evaluate_source_permission("missing", "API_ACCESS")["decision"], p.DENIED)
        self.assertEqual(p.evaluate_source_permission("mock", "NO_SUCH_RIGHT")["decision"], p.DENIED)
