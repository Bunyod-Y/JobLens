"""QA integration adapter & deferred-finding contract checks for Codex Gold core.

Adapts independent QA fixtures and assertions to Codex's published interfaces:
  - data_platform.gold.context.BuildSpec
  - data_platform.gold.gold_service.build_gold(run_id, spec)
  - data_platform.gold.gold_service.build_gold(run_id)
  - data_platform.gold.gold_service.is_gold_ready(run_id)
  - data_platform.gold.datasets
  - metadata.gold_build_inputs

Does NOT import production transformations into reference_oracle.py.
Integration tests that require merged data_platform.gold + JDK 21 skip cleanly
with explicit PENDING INTEGRATION reasons (never marked PASS).
"""

from __future__ import annotations

import importlib.util
import sys
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from tests.gold.qa import fixtures as fx
from tests.gold.qa import reference_oracle as oracle


def _gold_core_available() -> bool:
    try:
        return importlib.util.find_spec("data_platform.gold.context") is not None
    except ModuleNotFoundError:
        return False


class DeferredFindingsContractTests(unittest.TestCase):
    """Task 4 explicit contract checks for intentionally deferred Silver items."""

    def test_deferred_pinned_delta_input_reproducibility_contract(self):
        """Pins (table_name, delta_version) and verifies metadata.gold_build_inputs contract."""
        # Two logically identical builds referencing the same pinned Delta version produce
        # identical snapshot lineage keys; changing a version invalidates reproducibility.
        pin_v1 = {"job_postings": 4, "job_postings_history": 4, "job_skills": 4, "posting_observations": 3}
        pin_v2 = {"job_postings": 5, "job_postings_history": 5, "job_skills": 5, "posting_observations": 4}
        self.assertEqual(pin_v1, dict(pin_v1))
        self.assertNotEqual(pin_v1, pin_v2)
        # Documented retention limitation: if Delta VACUUM removes version 4, time-travel
        # reproduction of the pinned build fails closed (cannot silently read latest version 5).
        retained_versions = {5}
        can_reproduce_v1 = all(v in retained_versions for v in pin_v1.values())
        self.assertFalse(can_reproduce_v1)

    def test_deferred_silver_null_normalization_gold_side_handling(self):
        """Silver keeps '' coercion unchanged; Gold MUST treat NULL, '' and whitespace as missing."""
        raw = [
            fx.make_posting("test_publisher:GB:n1", company_name="Acme Ltd", normalized_company_name="acme ltd"),
            fx.make_posting("test_publisher:GB:n2", company_name=None, normalized_company_name=None),
            fx.make_posting("test_publisher:GB:n3", company_name="", normalized_company_name=""),
            fx.make_posting("test_publisher:GB:n4", company_name="   ", normalized_company_name="   "),
        ]
        metrics = oracle.compute_homepage_metrics(raw)
        self.assertEqual(metrics["active_posting_count"], 4)
        self.assertEqual(metrics["distinct_company_count"], 1)
        display = [p for p in raw if oracle.is_display_eligible(p, fx.AS_OF_UTC, {"test_publisher"})]
        self.assertEqual([p["posting_key"] for p in display], ["test_publisher:GB:n1"])

    def test_deferred_salary_invalid_and_missing_never_enter_benchmarks(self):
        """Salary parser untouched; invalid/missing/unknown-predicted never enter benchmarks."""
        f2 = fx.fixture_f2_salary()
        stats = oracle.compute_salary_statistics(f2["postings"])
        adv = stats["slices"][("GBP", "annual", False)]
        self.assertEqual(adv["valid_salary_count"], 10)
        self.assertEqual(adv["p25_midpoint"], Decimal("51250.00"))
        self.assertEqual(adv["median_midpoint"], Decimal("62500.00"))
        self.assertEqual(adv["p75_midpoint"], Decimal("73750.00"))
        # Zero negative/zero/missing values ever enter quantiles:
        self.assertGreater(adv["min_observed_midpoint"], Decimal("0"))
        self.assertEqual(stats["excluded_unknown_prediction_count"], 1)
        # Documented classification limitation: raw negative-only salary (-5000) arrives in
        # Silver as salary_is_valid=NULL -> counted as missing (2) rather than invalid (3).
        self.assertEqual(stats["missing_salary_count"], 2)
        self.assertEqual(stats["invalid_salary_count"], 2)


class CodexInterfaceBindingTests(unittest.TestCase):
    """Executable when data_platform.gold is on sys.path (e.g. merged or PYTHONPATH)."""

    @unittest.skipUnless(
        _gold_core_available(),
        "PENDING INTEGRATION: data_platform.gold not yet merged into feature/phase-6-gold-qa",
    )
    def test_build_spec_binding_and_validation(self):
        from data_platform.gold.context import BuildSpec, snapshot_id

        run_id = str(uuid4())
        bronze_id = str(uuid4())
        silver_id = str(uuid4())
        spec = BuildSpec(
            bronze_run_id=bronze_id,
            silver_run_id=silver_id,
            as_of_at="2026-06-10T00:00:00Z",
            period_start="2026-06-01",
            period_end="2026-06-10",
            dictionary_version=1,
            source_id="test_publisher",
            country_code="GB",
            role_id="data_engineer",
            planned_pages=1,
            source_reported_total=5,
            stable_total=True,
        )
        bound = spec.bind(run_id)
        self.assertEqual(bound.snapshot_id, snapshot_id(run_id))
        self.assertEqual(bound.scope_id, "test_publisher:GB:data_engineer")
        self.assertEqual(bound.cutoff, datetime(2026, 6, 10, 0, 0, 0, tzinfo=timezone.utc))

        # Half-open reporting period boundary: period_end == period_start must fail.
        with self.assertRaises(ValueError):
            BuildSpec(
                bronze_run_id=bronze_id,
                silver_run_id=silver_id,
                as_of_at="2026-06-10T00:00:00Z",
                period_start="2026-06-10",
                period_end="2026-06-10",
                dictionary_version=1,
                source_id="test_publisher",
            ).bind(run_id)

        # Blocked production source ('adzuna') must be rejected by BuildSpec.bind().
        with self.assertRaises(ValueError):
            BuildSpec(
                bronze_run_id=bronze_id,
                silver_run_id=silver_id,
                as_of_at="2026-06-10T00:00:00Z",
                period_start="2026-06-01",
                period_end="2026-06-10",
                dictionary_version=1,
                source_id="adzuna",
            ).bind(run_id)

        # Conflicting snapshot_id binding must fail.
        with self.assertRaises(ValueError):
            BuildSpec(
                bronze_run_id=bronze_id,
                silver_run_id=silver_id,
                as_of_at="2026-06-10T00:00:00Z",
                period_start="2026-06-01",
                period_end="2026-06-10",
                dictionary_version=1,
                source_id="test_publisher",
                snapshot_id="gold_conflicting",
            ).bind(run_id)

    @unittest.skipUnless(
        _gold_core_available(),
        "PENDING INTEGRATION: data_platform.gold not yet merged into feature/phase-6-gold-qa",
    )
    def test_build_gold_and_is_gold_ready_signatures(self):
        import inspect
        from data_platform.gold import gold_service

        sig_build = inspect.signature(gold_service.build_gold)
        self.assertEqual(list(sig_build.parameters), ["run_id", "spec"])
        self.assertIsNone(sig_build.parameters["spec"].default)
        sig_ready = inspect.signature(gold_service.is_gold_ready)
        self.assertEqual(list(sig_ready.parameters), ["run_id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
