"""Deterministic QA oracle & approved-policy regression tests (GL-01..GL-38).

Validates the Driver-approved Gold analytical policies, synthetic fixtures F1-F7,
mathematical invariants (GL-DQ-01..18), production safety config floors, and
public-snapshot-v1 JSON Schema draft-07 contract compatibility (no exporter!).

IMPORTANT: These tests validate the INDEPENDENT QA REFERENCE ORACLE and fixtures,
NOT Codex's unfinished data_platform/gold/* implementation. Integration tests
against Codex's Gold core live in test_gold_core_pending_integration.py and are
marked PENDING INTEGRATION (skipped, never reported as PASS).

Run from the repository root (D:\\JobLens-phase-6-gold-qa):
    python -B -m unittest tests.gold.qa.test_gold_qa_oracle -v
"""

from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from jsonschema import Draft7Validator

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from data_platform.config import settings
from tests.gold.qa import fixtures as fx
from tests.gold.qa import reference_oracle as oracle


class GoldApprovedPolicyOracleTests(unittest.TestCase):

    def test_gl_01_distinct_posting_counts_source_scoped(self):
        data = fx.fixture_f1_core_metrics()
        # Inject duplicate rows with identical posting_key (simulating multi-alias/join blowup).
        duped = data["postings"] + [data["postings"][0]]
        eligible = oracle.filter_analytical_eligible(duped, {"pub_alpha", "pub_beta"})
        metrics = oracle.compute_homepage_metrics(eligible)
        self.assertEqual(metrics["active_posting_count"], data["expected"]["active_posting_count"])
        self.assertEqual(metrics["distinct_country_count"], 1)
        self.assertEqual(metrics["distinct_role_count"], 1)

    def test_gl_02_out_of_scope_excluded_from_all_active_datasets(self):
        data = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(data["postings"], {"pub_alpha", "pub_beta"})
        keys = {p["posting_key"] for p in eligible}
        self.assertNotIn("pub_alpha:GB:999", keys)
        sd = oracle.compute_skill_demand(eligible, data["skills"], dictionary_version=1)
        py = next(r for r in sd["rows"] if r["skill_id"] == "python")
        # Only pub_alpha:GB:101 counts; pub_alpha:GB:999 OUT_OF_SCOPE excluded!
        self.assertEqual(py["posting_count"], 1)

    def test_gl_03_cross_source_duplicates_stay_distinct_and_flagged(self):
        data = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(data["postings"], {"pub_alpha", "pub_beta"})
        self.assertIn("pub_alpha:GB:101", {p["posting_key"] for p in eligible})
        self.assertIn("pub_beta:GB:201", {p["posting_key"] for p in eligible})
        self.assertEqual(
            oracle.count_cross_source_duplicates(eligible),
            data["expected"]["potential_cross_source_duplicates"],
        )

    def test_gl_04_missing_and_blank_companies_excluded_from_company_counts(self):
        data = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(data["postings"], {"pub_alpha", "pub_beta"})
        metrics = oracle.compute_homepage_metrics(eligible)
        # 101, 102, 201 normalize to 'acme ltd'; 103 (NULL) & 104 ('') excluded!
        self.assertEqual(metrics["distinct_company_count"], 1)
        self.assertLessEqual(metrics["distinct_company_count"], metrics["active_posting_count"])
        self.assertEqual(metrics["work_mode_counts"], data["expected"]["work_mode_counts"])
        self.assertEqual(sum(metrics["work_mode_counts"].values()), metrics["active_posting_count"])

    def test_gl_05_06_07_skill_denominator_and_multi_alias_invariants(self):
        data = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(data["postings"], {"pub_alpha", "pub_beta"})
        sd = oracle.compute_skill_demand(eligible, data["skills"], dictionary_version=1)
        self.assertEqual(sd["eligible_posting_count"], 5)
        self.assertEqual(sd["postings_with_any_skill_count"], 3)
        self.assertEqual(sd["postings_without_skill_count"], 2)
        by_skill = {r["skill_id"]: r for r in sd["rows"]}
        for sid, expected_num in data["expected"]["skill_numerators"].items():
            self.assertEqual(by_skill[sid]["posting_count"], expected_num)
            self.assertEqual(by_skill[sid]["eligible_posting_count"], 5)
            self.assertGreaterEqual(by_skill[sid]["demand_share"], Decimal("0"))
            self.assertLessEqual(by_skill[sid]["demand_share"], Decimal("1"))
        # Multi-skill postings allow sum(demand_share) > 1.0 (6 skill links / 5 postings = 1.2)
        total_share = sum(r["demand_share"] for r in sd["rows"])
        self.assertEqual(total_share, Decimal("1.200000"))

    def test_gl_10_11_12_14_scd2_half_open_boundaries_reversion_and_absence(self):
        data = fx.fixture_f3_scd2_history()
        for as_of, expected_keys in data["probes"]:
            selected = oracle.select_as_of_history(data["history"], as_of)
            active = oracle.filter_analytical_eligible(
                [dict(r, source="pub_alpha") for r in selected], {"pub_alpha"}
            )
            self.assertEqual(sorted(p["posting_key"] for p in active), expected_keys, str(as_of))

    def test_gl_15_to_21_salary_segmentation_suppression_and_unknown_pred_excluded(self):
        data = fx.fixture_f2_salary()
        res = oracle.compute_salary_statistics(data["postings"])
        self.assertEqual(res["excluded_unknown_prediction_count"], 1)
        self.assertEqual(res["missing_salary_count"], 2)
        self.assertEqual(res["invalid_salary_count"], 2)
        self.assertEqual(set(res["slices"]), set(data["expected"]["benchmark_eligible_slices"]))
        for key, exp in data["expected"]["benchmark_eligible_slices"].items():
            self.assertEqual(res["slices"][key], exp, f"slice={key}")
        # Verify NULL prediction slice never appears in benchmark keys.
        self.assertTrue(all(k[2] is not None for k in res["slices"]))

    def test_gl_23_exact_percentile_order_independence(self):
        vals = [Decimal(x) for x in [90000, 40000, 75000, 55000, 60000, 80000, 45000, 70000, 50000, 65000]]
        self.assertEqual(oracle.exact_linear_percentile(vals, 0.25), Decimal("51250.00"))
        self.assertEqual(oracle.exact_linear_percentile(list(reversed(vals)), 0.50), Decimal("62500.00"))
        self.assertEqual(oracle.exact_linear_percentile(sorted(vals), 0.75), Decimal("73750.00"))

    def test_gl_24_25_utc_window_bucketing_vs_asia_tashkent(self):
        data = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(data["postings"], {"pub_alpha", "pub_beta"})
        # 2026-06-08T22:00:00Z is 2026-06-09T03:00:00+05:00 in Asia/Tashkent.
        tashkent_date = eligible[0]["first_seen_at"].astimezone(fx.TASHKENT_TZ).date().isoformat()
        self.assertEqual(tashkent_date, "2026-06-09")
        trends = oracle.compute_market_trends(eligible, data["as_of_utc"])
        self.assertEqual(trends["newly_observed"], data["expected"]["utc_newly_observed"])
        self.assertEqual(trends["published"], data["expected"]["utc_published"])

    def test_gl_25b_future_and_null_published_at_excluded_from_trends(self):
        data = fx.fixture_f6_display_eligibility()
        eligible = oracle.filter_analytical_eligible(
            data["postings"], data["approved_analytical_sources"]
        )
        trends = oracle.compute_market_trends(eligible, fx.AS_OF_UTC)
        # Future date 2026-06-15 must never appear in published series.
        self.assertTrue(all(d <= "2026-06-10" for d in trends["published"]))
        self.assertNotIn("2026-06-15", trends["published"])

    def test_gl_30_33_34_permissions_reference_revocation_and_mixed_sources(self):
        f4 = fx.fixture_f4_permissions()
        rows, at_utc = f4["permissions"], f4["at_utc"]
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "pub_over_10_revoked", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "pub_alpha", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "GRANTED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "pub_no_evidence", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "pub_expired", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "pub_conflict", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "adzuna", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )
        self.assertEqual(
            oracle.evaluate_permission_reference(rows, "unknown_src", "INTERNAL_ANALYTICS", at_utc)["decision"],
            "DENIED",
        )

    def test_gl_36_38_empty_vs_incomplete_vs_unknown_coverage(self):
        for rec in fx.fixture_f5_coverage():
            actual = oracle.classify_coverage(rec)
            self.assertEqual(actual, rec["expected_status"], rec["source_id"])
            self.assertIn(actual, fx.COVERAGE_STATUSES)
        # Empty eligible set -> 0 homepage metrics, NULL skill share if computed, empty salary slices
        empty_metrics = oracle.compute_homepage_metrics([])
        self.assertEqual(empty_metrics["active_posting_count"], 0)
        self.assertEqual(empty_metrics["distinct_company_count"], 0)
        empty_sd = oracle.compute_skill_demand([], [], dictionary_version=1)
        self.assertEqual(empty_sd["eligible_posting_count"], 0)
        self.assertEqual(empty_sd["rows"], [])
        empty_sal = oracle.compute_salary_statistics([])
        self.assertEqual(empty_sal["slices"], {})

    def test_gl_display_vs_analytical_eligibility_and_row_id_order(self):
        f1 = fx.fixture_f1_core_metrics()
        eligible = oracle.filter_analytical_eligible(f1["postings"], {"pub_alpha", "pub_beta"})
        indexed_all = oracle.assign_row_ids(eligible)
        self.assertEqual([r["posting_key"] for r in indexed_all], f1["expected"]["ordered_active_keys"])
        self.assertEqual([r["row_id"] for r in indexed_all], [0, 1, 2, 3, 4])

        display = [
            p for p in eligible if oracle.is_display_eligible(p, fx.AS_OF_UTC, {"pub_alpha", "pub_beta"})
        ]
        indexed_display = oracle.assign_row_ids(display)
        self.assertEqual([r["posting_key"] for r in indexed_display], f1["expected"]["ordered_display_keys"])
        self.assertEqual([r["row_id"] for r in indexed_display], [0, 1, 2])

        # Facets omit work_mode='unknown' and match strictly ascending row IDs.
        for j in indexed_display:
            j["skill_ids"] = sorted({
                s["skill_id"] for s in f1["skills"] if s["posting_key"] == j["posting_key"]
            })
        facets = oracle.build_filter_options(indexed_display)
        self.assertNotIn("unknown", {o["id"] for o in facets["mode"]})
        self.assertEqual(
            {o["id"]: o["rows"] for o in facets["mode"]},
            {"hybrid": [0], "onsite": [1], "remote": [2]},
        )

        # Separate analytical vs display eligibility on F6.
        f6 = fx.fixture_f6_display_eligibility()
        analyt = oracle.filter_analytical_eligible(f6["postings"], f6["approved_analytical_sources"])
        disp = [
            p for p in f6["postings"]
            if oracle.is_display_eligible(p, fx.AS_OF_UTC, f6["approved_display_sources"])
        ]
        self.assertEqual(sorted(p["posting_key"] for p in analyt), sorted(f6["expected_analytical_keys"]))
        self.assertEqual([p["posting_key"] for p in disp], f6["expected_display_keys"])

    def test_gl_policy_safety_floors_disabled(self):
        self.assertEqual(settings.ENVIRONMENT, "test")
        self.assertFalse(settings.ALLOW_EXTERNAL_CALLS)
        self.assertFalse(settings.ALLOW_PUBLICATION)
        self.assertFalse(settings.ALLOW_PUBLIC_METRICS)
        self.assertEqual(settings.APPROVED_TEST_CALLS_REMAINING, 0)
        self.assertEqual(settings.PROCESSING_TIMEZONE, "UTC")
        self.assertEqual(settings.SCHEDULE_TIMEZONE, "Asia/Tashkent")

    def test_gl_public_snapshot_v1_schema_blocks_adzuna_and_remotive(self):
        schema_path = REPO / "contracts" / "public-snapshot-v1.schema.json"
        schema = json.loads(schema_path.read_text(encoding="utf-8"))
        Draft7Validator.check_schema(schema)
        manifest_validator = Draft7Validator(
            {"$ref": "#/definitions/manifest", "definitions": schema["definitions"]}
        )
        base_manifest = {
            "snapshot_id": "snap-2026-06-10",
            "schema_version": 1,
            "published_at": "2026-06-10T00:00:00Z",
            "sources": {
                "pub_alpha": {
                    "public_index": True,
                    "label": "Synthetic Alpha",
                    "site_url": "https://pub-alpha.example/",
                    "link_origins": ["https://pub-alpha.example/"],
                }
            },
            "files": {
                "jobs": {"url": "/data/v/snap-2026-06-10/jobs.json", "bytes": 100, "sha256": "a" * 64},
                "facets": {"url": "/data/v/snap-2026-06-10/facets.json", "bytes": 100, "sha256": "b" * 64},
            },
        }
        self.assertEqual(list(manifest_validator.iter_errors(base_manifest)), [])
        for blocked in ("adzuna", "Adzuna", "remotive", "REMOTIVE"):
            bad = json.loads(json.dumps(base_manifest))
            bad["sources"][blocked] = bad["sources"].pop("pub_alpha")
            self.assertGreater(len(list(manifest_validator.iter_errors(bad))), 0, blocked)


if __name__ == "__main__":
    unittest.main(verbosity=2)
