"""UTC timestamp correctness regression tests for Phase 6F-B Task 1.

Verifies all 9 corrected timestamp sites across the 5 authorized Silver modules:
  - Zero remaining naive timestamp('{...}') literals.
  - Emitted SQL uses exact UTC timestamp_micros(<int_epoch_us>).
  - Identical epoch_micros emitted for UTC, Asia/Tashkent (+05:00), and
    America/New_York (-04:00 EDT / -05:00 EST) equivalent instants.
  - String timestamp inputs (e.g. '2026-01-16 00:00:00') work identically.
  - SCD2 business_hash expression, valid_from/valid_to, and quarantine
    rejection_id format remain unchanged.
"""

from __future__ import annotations

import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

REPO = Path(__file__).resolve().parents[2]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from data_platform.quality import silver_checks
from data_platform.quarantine import rejection_handler
from data_platform.silver import scd_type2, silver_service, silver_writer

AUTHORIZED_MODULES = (
    "data_platform/silver/silver_service.py",
    "data_platform/silver/silver_writer.py",
    "data_platform/silver/scd_type2.py",
    "data_platform/quarantine/rejection_handler.py",
    "data_platform/quality/silver_checks.py",
)

EXPECTED_INSTANT_UTC = datetime(2026, 6, 9, 22, 0, 0, tzinfo=timezone.utc)
EXPECTED_EPOCH_US = 1781042400_000_000
EXPECTED_SQL = f"timestamp_micros({EXPECTED_EPOCH_US})"


class _FakeRow:
    def __init__(self, d):
        self._d = d

    def __getitem__(self, k):
        return self._d[k]


class _FakeDF:
    def __init__(self, rows=None):
        self._rows = rows or []

    def select(self, *cols):
        return self

    def distinct(self):
        return self

    def collect(self):
        return [_FakeRow(r) for r in self._rows]

    def count(self):
        return len(self._rows)

    def first(self):
        return _FakeRow({"n": 0})

    def createTempView(self, name):
        return None

    def createOrReplaceTempView(self, name):
        return None


class SilverUtcTimestampRegressionTests(unittest.TestCase):

    def test_zero_naive_timestamp_literals_remain_in_five_modules(self):
        pat = re.compile(r"timestamp\('\{[^}]+\}'\)")
        remaining = {}
        for rel in AUTHORIZED_MODULES:
            text = (REPO / rel).read_text(encoding="utf-8")
            hits = pat.findall(text)
            if hits:
                remaining[rel] = hits
        self.assertEqual(remaining, {}, f"Remaining naive timestamp literals: {remaining}")

    def test_all_module_helpers_match_across_utc_tashkent_and_new_york(self):
        tashkent = EXPECTED_INSTANT_UTC.astimezone(timezone(timedelta(hours=5)))      # 2026-06-10 03:00+05:00
        ny_edt = EXPECTED_INSTANT_UTC.astimezone(timezone(timedelta(hours=-4)))       # 2026-06-09 18:00-04:00
        naive_utc = EXPECTED_INSTANT_UTC.replace(tzinfo=None)
        iso_z = "2026-06-09T22:00:00Z"
        sql_str = "2026-06-09 22:00:00"
        variants = (EXPECTED_INSTANT_UTC, tashkent, ny_edt, naive_utc, iso_z, sql_str)

        for mod in (silver_service, silver_writer, scd_type2, rejection_handler, silver_checks):
            for val in variants:
                with self.subTest(module=mod.__name__, value=repr(val)):
                    self.assertEqual(mod._utc_ts(val), EXPECTED_SQL)

    def test_emitted_sql_in_scd_type2_uses_timestamp_micros(self):
        captured = []

        class _CapSpark:
            def sql(self, stmt):
                captured.append(stmt)
                return _FakeDF()

        with patch.object(scd_type2, "_spark", return_value=_CapSpark()):
            scd_type2.build_versions(_FakeDF(), 1, 1, "2026-06-09 22:00:00")
            scd_type2.build_current(_FakeDF(), _FakeDF(), 1, 1, EXPECTED_INSTANT_UTC)

        self.assertEqual(len(captured), 2)
        for stmt in captured:
            self.assertIn(f"{EXPECTED_SQL} AS processed_at", stmt)
            self.assertNotIn("timestamp('", stmt)
        # Verify SCD2 half-open validity structure & business_hash untouched
        self.assertIn("ingested_at AS valid_from", captured[0])
        self.assertIn("next_valid_from AS valid_to", captured[0])
        self.assertIn("sha2(to_json(named_struct(", scd_type2.business_hash_expr())

    def test_emitted_sql_in_silver_writer_merge_skills_uses_timestamp_micros(self):
        captured = []

        class _CapSpark:
            def sql(self, stmt):
                captured.append(stmt)
                return _FakeDF()

        tashkent = EXPECTED_INSTANT_UTC.astimezone(timezone(timedelta(hours=5)))
        with patch.object(silver_writer, "_spark", return_value=_CapSpark()), \
                patch.object(silver_writer, "skills_table", return_value="joblens.test.silver_job_skills"):
            silver_writer.merge_skills(_FakeDF(), _FakeDF(), tashkent, EXPECTED_INSTANT_UTC)

        joined = "\n".join(captured)
        self.assertIn(f"coalesce(x.detected_at, {EXPECTED_SQL}) AS detected_at", joined)
        self.assertIn(f"{EXPECTED_SQL} AS updated_at", joined)
        self.assertNotIn("timestamp('", joined)

    def test_emitted_sql_in_rejection_handler_uses_timestamp_micros(self):
        captured = []

        class _CapSpark:
            def sql(self, stmt):
                captured.append(stmt)
                return _FakeDF()

        ny_edt = EXPECTED_INSTANT_UTC.astimezone(timezone(timedelta(hours=-4)))
        with patch.object(rejection_handler, "_spark", return_value=_CapSpark()), \
                patch.object(rejection_handler, "quarantine_table",
                             return_value="joblens.test.quarantine_rejected_postings"):
            rejection_handler.derive_rejections(_FakeDF(), 1, ny_edt)
            rejection_handler.resolve_posting("mock:GB:1", ny_edt)

        joined = "\n".join(captured)
        self.assertIn(f"{EXPECTED_SQL} AS rejected_at", joined)
        self.assertIn(f"resolved_at = {EXPECTED_SQL}", joined)
        self.assertIn("concat(run_id, '#', payload_hash) AS rejection_id", joined)
        self.assertNotIn("timestamp('", joined)

    def test_emitted_sql_in_silver_checks_uses_timestamp_micros(self):
        captured = []

        class _CapSpark:
            catalog = Mock()

            def sql(self, stmt):
                captured.append(stmt)
                return _FakeDF()

        with patch.object(silver_checks, "_spark", return_value=_CapSpark()), \
                patch.object(silver_checks, "_now", return_value=EXPECTED_INSTANT_UTC.replace(tzinfo=None)), \
                patch.object(silver_checks.md, "table", return_value="joblens.test.metadata_data_quality_results"):
            silver_checks._record("r1", "SL-DQ-01", "test", "CRITICAL", "PASS", "job_postings")

        joined = "\n".join(captured)
        self.assertIn(f"{EXPECTED_SQL} AS checked_at", joined)
        self.assertIn(f"{EXPECTED_SQL} AS created_at", joined)
        self.assertNotIn("timestamp('", joined)


if __name__ == "__main__":
    unittest.main(verbosity=2)
