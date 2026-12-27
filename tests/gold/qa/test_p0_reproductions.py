"""Deterministic reproduction tests for all six Phase 6B P0 findings.

Directly imports and exercises the UNMODIFIED production modules in
data_platform/ without requiring a JVM or Databricks cluster, printing exact
EXPECTED (approved policy) vs ACTUAL (current code) evidence for each finding.

NOTE: These tests PASS when they faithfully reproduce each documented P0 defect.
When upstream fixes are merged, invert/promote them to regression guards.

Run from the repository root (D:\\JobLens-phase-6-gold-qa):
    python -B -m unittest tests.gold.qa.test_p0_reproductions -v
"""

from __future__ import annotations

import json
import re
import sys
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from data_platform.shared import permissions
from data_platform.silver import silver_writer, standardization
from tests.gold.qa.fixtures import (
    AS_OF_UTC,
    SKILL_OVERLAP_CASES,
    fixture_f2_salary,
    fixture_f4_permissions,
)
from tests.gold.qa.reference_oracle import (
    compute_salary_statistics,
    evaluate_permission_reference,
)


class _FakeRow:
    def __init__(self, data: dict):
        self._data = data

    def __getitem__(self, key):
        return self._data[key]

    def asDict(self):
        return dict(self._data)


class _FakeDF:
    def __init__(self, rows: list[dict]):
        self._rows = rows

    def select(self, *cols: str):
        return _FakeDF([{c: r[c] for c in cols} for r in self._rows])

    def distinct(self):
        seen = set()
        out = []
        for r in self._rows:
            k = tuple(sorted(r.items()))
            if k not in seen:
                seen.add(k)
                out.append(r)
        return _FakeDF(out)

    def collect(self):
        return [_FakeRow(r) for r in self._rows]

    def count(self):
        return len(self._rows)

    def createOrReplaceTempView(self, name: str):
        return None


class P0FindingsReproductionTests(unittest.TestCase):

    # ------------------------------------------------------------------
    # P0-1: silver_writer.merge_skills deletes prior dictionary_version rows
    # ------------------------------------------------------------------
    def test_p0_01_merge_skills_deletes_prior_dictionary_version_rows(self):
        """Reproduces cross-version deletion in silver_writer.merge_skills()."""
        # Existing job_skills holds v1 AND v2-unrelated rows for two postings.
        target_rows = [
            {"posting_key": "pub_alpha:GB:101", "skill_id": "sql", "dictionary_version": 1,
             "matched_aliases": ["SQL"], "detected_at": "2026-01-10", "updated_at": "2026-01-10"},
            {"posting_key": "pub_alpha:GB:101", "skill_id": "python", "dictionary_version": 1,
             "matched_aliases": ["Python"], "detected_at": "2026-01-10", "updated_at": "2026-01-10"},
            {"posting_key": "pub_alpha:GB:999", "skill_id": "sql", "dictionary_version": 1,
             "matched_aliases": ["SQL"], "detected_at": "2026-01-10", "updated_at": "2026-01-10"},
        ]
        # New run recomputes pub_alpha:GB:101 under dictionary_version = 2 ONLY.
        new_src_rows = [
            {"posting_key": "pub_alpha:GB:101", "skill_id": "sql", "dictionary_version": 2,
             "matched_aliases": ["SQL"], "detected_at": "2026-06-10", "updated_at": "2026-06-10"},
        ]
        affected_keys = {"pub_alpha:GB:101"}
        emitted_sql: list[str] = []

        class _MergeSkillsSpark:
            def sql(self, stmt: str):
                emitted_sql.append(stmt)
                return _FakeDF([])

        with patch.object(silver_writer, "_spark", return_value=_MergeSkillsSpark()), \
                patch.object(silver_writer, "skills_table", return_value="joblens.test.silver_job_skills"):
            silver_writer.merge_skills(
                _FakeDF(new_src_rows),
                _FakeDF([{"posting_key": k} for k in affected_keys]),
                "2026-06-10 00:00:00",
                "2026-06-10 00:00:00",
            )

        survivor_sql = next(s for s in emitted_sql if "UNION ALL" in s)
        delete_sql = next(s for s in emitted_sql if "WHEN NOT MATCHED BY SOURCE THEN DELETE" in s)

        # Verify the emitted survivor query filters ONLY on posting_key (no dictionary_version!).
        self.assertIn("WHERE posting_key NOT IN (SELECT posting_key", survivor_sql)
        self.assertNotIn("dictionary_version", survivor_sql.split("WHERE", 1)[1].split("UNION ALL", 1)[0])
        self.assertIn("WHEN NOT MATCHED BY SOURCE THEN DELETE", delete_sql)

        # Faithfully execute the emitted survivor-set semantics against target_rows.
        survivors = [
            r for r in target_rows if r["posting_key"] not in affected_keys
        ] + new_src_rows
        survivor_keys = {(r["posting_key"], r["skill_id"], r["dictionary_version"]) for r in survivors}
        # Expected (approved policy): v1 rows for pub_alpha:GB:101 MUST be preserved!
        expected_v1_preserved = {
            ("pub_alpha:GB:101", "sql", 1),
            ("pub_alpha:GB:101", "python", 1),
        }
        actual_v1_remaining = {k for k in survivor_keys if k[0] == "pub_alpha:GB:101" and k[2] == 1}
        print(
            f"[P0-1] EXPECTED v1 preserved={sorted(expected_v1_preserved)} | "
            f"ACTUAL v1 remaining={sorted(actual_v1_remaining)} | "
            f"unaffected key kept={('pub_alpha:GB:999', 'sql', 1) in survivor_keys}"
        )
        self.assertEqual(actual_v1_remaining, set(), "Expected defect: v1 rows deleted on v2 recompute")
        self.assertIn(("pub_alpha:GB:999", "sql", 1), survivor_keys)

    # ------------------------------------------------------------------
    # P0-2: standardization.py coerces NULL optional strings to ''
    #       and silver_writer drops company_display
    # ------------------------------------------------------------------
    def test_p0_02_standardization_coerces_null_fields_to_empty_string(self):
        """Reproduces NULL -> '' coercion for company/location/city/region/contract."""
        norm_sql = standardization._norm_expr("company_name")
        self.assertIn("coalesce(company_name, '')", norm_sql)

        # Inspect source of standardization.apply_standardization() directly.
        std_src = (REPO / "data_platform" / "silver" / "standardization.py").read_text(encoding="utf-8")
        coerced_fields = [
            "company_name", "location_name", "city_name",
            "region_name", "contract_time", "contract_type",
        ]
        for field in coerced_fields:
            self.assertIn(f"_norm_expr('{field}')", std_src)

        # Simulate Spark's regexp_replace(trim(coalesce(NULL, '')), '\\s+', ' ')
        def eval_norm(val):
            coalesced = "" if val is None else val
            return re.sub(r"\s+", " ", coalesced.strip())

        actual_null_company = eval_norm(None)
        expected_null_company = None
        has_company_display_in_current = "company_display" in silver_writer.CURRENT_COLUMNS
        has_company_display_in_history = "company_display" in silver_writer.HISTORY_COLUMNS

        print(
            f"[P0-2] EXPECTED company_name(NULL)={expected_null_company!r} | "
            f"ACTUAL company_name(NULL)={actual_null_company!r} | "
            f"company_display in CURRENT_COLUMNS={has_company_display_in_current} | "
            f"company_display in HISTORY_COLUMNS={has_company_display_in_history}"
        )
        self.assertEqual(actual_null_company, "")
        self.assertFalse(has_company_display_in_current)
        self.assertFalse(has_company_display_in_history)

        # Verify downstream impact on public-snapshot-v1.schema.json (company minLength: 1)
        schema = json.loads((REPO / "contracts" / "public-snapshot-v1.schema.json").read_text(encoding="utf-8"))
        self.assertEqual(schema["definitions"]["label"]["minLength"], 1)

    # ------------------------------------------------------------------
    # P0-3: salary_statistics grain in table_dictionary.md omits
    #       salary_period and salary_is_predicted
    # ------------------------------------------------------------------
    def test_p0_03_salary_statistics_grain_omits_period_and_predicted(self):
        """Reproduces grain ambiguity & demonstrates pooling distortion on F2."""
        doc = (REPO / "docs" / "table_dictionary.md").read_text(encoding="utf-8")
        line = next(ln for ln in doc.splitlines() if "gold.salary_statistics" in ln)
        self.assertIn("(period, country, role, currency)", line)
        self.assertNotIn("salary_period", line)
        self.assertNotIn("salary_is_predicted", line)

        f2 = fixture_f2_salary()
        # Naive grain pooling (GBP annual advertised + predicted + NULL pred + GBP hourly!)
        naive_gbp = sorted(
            Decimal(str(p["salary_midpoint"]))
            for p in f2["postings"]
            if p["salary_is_valid"] is True and p["salary_currency"] == "GBP"
        )
        # Approved policy: segmented by (currency, salary_period, salary_is_predicted),
        # NULL prediction excluded from benchmarks.
        approved = compute_salary_statistics(f2["postings"])
        adv_annual = approved["slices"][("GBP", "annual", False)]

        print(
            f"[P0-3] DOC grain line={line.split('|')[3].strip()!r} | "
            f"NAIVE GBP count={len(naive_gbp)}, min={naive_gbp[0]} (hourly 50 mixed with annual!) | "
            f"APPROVED (GBP,annual,False) count={adv_annual['valid_salary_count']}, "
            f"median={adv_annual['median_midpoint']}, "
            f"excluded_unknown_pred={approved['excluded_unknown_prediction_count']}"
        )
        # Naive pools 10 adv + 9 pred + 1 unknown pred + 1 hourly = 21 rows (polluted by £50/hr!)
        self.assertEqual(len(naive_gbp), 21)
        self.assertEqual(naive_gbp[0], Decimal("50.00"))
        self.assertEqual(adv_annual["valid_salary_count"], 10)
        self.assertEqual(adv_annual["median_midpoint"], Decimal("62500.00"))
        self.assertEqual(approved["excluded_unknown_prediction_count"], 1)

    # ------------------------------------------------------------------
    # P0-4: skill_extractor.py ignores match_type/matching_priority &
    #       double-matches 9 cross-skill alias pairs inconsistently
    # ------------------------------------------------------------------
    def test_p0_04_skill_extractor_alias_overlaps_and_ignored_metadata(self):
        """Audits real skill_dictionary.json + seed + extractor SQL behavior."""
        skill_dict = json.loads((REPO / "data_platform" / "config" / "skill_dictionary.json").read_text(encoding="utf-8"))
        seed_src = (REPO / "data_platform" / "setup" / "05_seed_metadata.py").read_text(encoding="utf-8")
        extractor_src = (REPO / "data_platform" / "silver" / "skill_extractor.py").read_text(encoding="utf-8")

        # 1. Seed hardcodes match_type='EXACT', while extractor ignores match_type & matching_priority.
        self.assertIn('"EXACT",\n                len(alias.split())', seed_src)
        where_clause = extractor_src.split("FROM jl_skill_postings p", 1)[1].split("GROUP BY", 1)[0]
        self.assertNotIn("match_type", where_clause)
        self.assertNotIn("matching_priority", where_clause)

        # 2. Enumerate all real cross-skill overlapping alias pairs using extractor's exact regex.
        aliases = [
            (s["skill_id"], a, a.strip().lower())
            for s in skill_dict["skills"]
            for a in s["aliases"]
        ]
        overlaps = []
        for s1, a1, n1 in aliases:
            pat = r"(^|[^a-z0-9])" + re.escape(n1) + r"($|[^a-z0-9])"
            for s2, a2, n2 in aliases:
                if s1 != s2 and re.search(pat, n2):
                    overlaps.append((s1, a1, s2, a2))

        def extract_current(text: str) -> list[str]:
            low = text.lower()
            found = set()
            for sid, _alias, norm in aliases:
                pat = r"(^|[^a-z0-9])" + re.escape(norm) + r"($|[^a-z0-9])"
                if re.search(pat, low):
                    found.add(sid)
            return sorted(found)

        results = {}
        for case_id, text, category, expected_current, _proposed, _note in SKILL_OVERLAP_CASES:
            actual = extract_current(text)
            self.assertEqual(actual, expected_current, f"{case_id} mismatch ({category})")
            results[case_id] = actual

        print(
            f"[P0-4] REAL dict={len(skill_dict['skills'])} skills/{len(aliases)} aliases | "
            f"overlapping cross-skill pairs={len(overlaps)} | "
            f"SQL Server={results['OV-01']} vs MSSQL={results['OV-02']} | "
            f"AWS S3={results['OV-03']} vs Amazon S3={results['OV-04']} | "
            f"ADF full={results['OV-05']} vs ADF={results['OV-06']} | "
            f"boundary_safe={results['OV-08']}"
        )
        self.assertEqual(len(overlaps), 9)

    # ------------------------------------------------------------------
    # P0-5: permissions.py LIMIT 10 drops active REVOKED v11 row +
    #       client-timezone naive timestamp comparison shift
    # ------------------------------------------------------------------
    def test_p0_05_permissions_limit_10_incorrectly_grants_revoked_source(self):
        """CRITICAL: >10 permission versions with active REVOKED v11 -> current code returns GRANTED!"""
        f4 = fixture_f4_permissions()
        perm_rows = f4["permissions"]
        at_utc = f4["at_utc"]
        captured_sql: list[str] = []

        # Deterministic fake Spark enforcing SQL LIMIT 10 in storage/insertion order
        # (matching non-ORDER-BY LIMIT 10 behavior in permissions.py line 85-90).
        class _Limit10Spark:
            def sql(self, stmt: str):
                captured_sql.append(stmt)
                src_m = re.search(r"source_id = '([^']+)'", stmt)
                pt_m = re.search(r"permission_type = '([^']+)'", stmt)
                lim_m = re.search(r"LIMIT\s+(\d+)", stmt)
                filtered = [
                    r for r in perm_rows
                    if r["source_id"] == src_m.group(1) and r["permission_type"] == pt_m.group(1)
                ]
                # Convert aware UTC to naive UTC (exact UTC client scenario so only LIMIT 10 triggers).
                converted = [
                    dict(
                        r,
                        effective_from=r["effective_from"].astimezone(timezone.utc).replace(tzinfo=None),
                        effective_to=(
                            r["effective_to"].astimezone(timezone.utc).replace(tzinfo=None)
                            if r["effective_to"] is not None else None
                        ),
                    )
                    for r in filtered
                ]
                if lim_m:
                    converted = converted[: int(lim_m.group(1))]
                return _FakeDF(converted)

        with patch.object(permissions, "_spark", return_value=_Limit10Spark()), \
                patch.object(permissions, "_table", return_value="joblens.test.metadata_source_permissions"):
            actual = permissions.evaluate_source_permission(
                "pub_over_10_revoked", "INTERNAL_ANALYTICS", at=at_utc
            )

        expected = evaluate_permission_reference(
            perm_rows, "pub_over_10_revoked", "INTERNAL_ANALYTICS", at_utc
        )
        self.assertIn("LIMIT 10", captured_sql[0])
        self.assertNotIn("ORDER BY", captured_sql[0])
        print(
            f"[P0-5a LIMIT 10] EXPECTED={expected['decision']} ({expected['reason']}) | "
            f"ACTUAL={actual['decision']} ({actual['reason']}, pid={actual['permission_id']})"
        )
        # Reproduces the CRITICAL fail-open defect:
        self.assertEqual(expected["decision"], "DENIED")
        self.assertEqual(actual["decision"], "GRANTED")
        self.assertEqual(actual["permission_id"], "pub_over_10_revoked#INTERNAL_ANALYTICS#v10")

    def test_p0_05b_permissions_non_utc_client_timestamp_boundary_shift(self):
        """Reproduces boundary shift when Spark client returns naive local time instead of UTC."""
        # Approved from 2026-06-01T00:00:00Z; evaluated at 2026-05-31T21:00:00Z (3h BEFORE start!).
        # In Asia/Tashkent (UTC+5), PySpark converts 2026-06-01T00:00:00Z to naive 2026-06-01 05:00:00;
        # in America/New_York (UTC-4 EDT), PySpark converts 2026-06-01T00:00:00Z to naive 2026-05-31 20:00:00!
        # permissions.py compares at_naive=2026-05-31 21:00:00 against local-naive 2026-05-31 20:00:00 -> GRANTED!
        perm_rows = [
            {
                "permission_id": "pub_tz#INTERNAL_ANALYTICS#v1",
                "source_id": "pub_tz",
                "permission_type": "INTERNAL_ANALYTICS",
                "permission_status": "APPROVED",
                "effective_from": datetime(2026, 6, 1, 0, 0, 0, tzinfo=timezone.utc),
                "effective_to": None,
                "evidence_reference": "REF-TZ",
            }
        ]
        at_utc = datetime(2026, 5, 31, 21, 0, 0, tzinfo=timezone.utc)  # 3h BEFORE effective_from!
        ny_edt = timezone(timedelta(hours=-4))

        class _LocalTzSpark:
            def sql(self, stmt: str):
                converted = [
                    dict(
                        r,
                        effective_from=r["effective_from"].astimezone(ny_edt).replace(tzinfo=None),
                        effective_to=None,
                    )
                    for r in perm_rows
                ]
                return _FakeDF(converted)

        with patch.object(permissions, "_spark", return_value=_LocalTzSpark()), \
                patch.object(permissions, "_table", return_value="joblens.test.metadata_source_permissions"):
            actual = permissions.evaluate_source_permission(
                "pub_tz", "INTERNAL_ANALYTICS", at=at_utc
            )
        expected = evaluate_permission_reference(perm_rows, "pub_tz", "INTERNAL_ANALYTICS", at_utc)
        print(
            f"[P0-5b TZ SHIFT] at_utc={at_utc.isoformat()} (3h before 2026-06-01T00:00Z) | "
            f"EXPECTED={expected['decision']} | ACTUAL(EDT client)={actual['decision']} ({actual['reason']})"
        )
        self.assertEqual(expected["decision"], "DENIED")
        self.assertEqual(actual["decision"], "GRANTED")

    # ------------------------------------------------------------------
    # P0-6: Naive timestamp('{...}') SQL literals -> FIXED in Phase 6F-B!
    # ------------------------------------------------------------------
    def test_p0_06_naive_timestamp_sql_literals_in_silver_modules(self):
        """Regression guard: verifies all 9 naive literals were replaced with timestamp_micros."""
        targets = [
            "data_platform/silver/silver_service.py",
            "data_platform/silver/silver_writer.py",
            "data_platform/silver/scd_type2.py",
            "data_platform/quarantine/rejection_handler.py",
            "data_platform/quality/silver_checks.py",
        ]
        pat = re.compile(r"timestamp\('\{[^}]+\}'\)")
        hits: dict[str, int] = {}
        micros_hits: dict[str, int] = {}
        for rel in targets:
            text = (REPO / rel).read_text(encoding="utf-8")
            hits[rel] = len(pat.findall(text))
            micros_hits[rel] = text.count("_utc_ts(")

        total_naive = sum(hits.values())
        total_fixed = sum(micros_hits.values())
        print(
            f"[P0-6 FIXED] remaining naive timestamp('{{...}}') literals={total_naive} | "
            f"_utc_ts() definitions+calls={total_fixed} across {micros_hits}"
        )
        self.assertEqual(total_naive, 0, f"Naive timestamp literals still present: {hits}")
        self.assertGreaterEqual(total_fixed, 14)  # 5 helper defs + 9 call sites


if __name__ == "__main__":
    unittest.main(verbosity=2)
