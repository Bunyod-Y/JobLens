"""Dedicated tests for isolated v2 skill matching policy (Phase 6F-B).

Verifies:
  - Longest-span-first non-overlapping direct matching.
  - Explicit metadata-driven parent-skill rollups with provenance.
  - Equivalence across aliases of the same product.
  - SQL Server / MSSQL do NOT imply SQL language; explicit SQL still matches.
  - Word-boundary safety (NoSQL, JavaScript, PySpark, GitHub).
  - Cycle detection fails closed.
  - Existing v1 skill_extractor.py remains untouched.
"""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from data_platform.silver import skill_matcher_v2 as m2


class SkillMatcherV2Tests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        raw = json.loads((REPO / "data_platform" / "config" / "skill_dictionary.json").read_text(encoding="utf-8"))
        cls.rules = m2.rules_from_dictionary_json(raw)
        cls.parents = m2.PROPOSED_V2_PARENT_MAP

    def _ids(self, title: str, description: str = "") -> list[str]:
        return [r["skill_id"] for r in m2.match_posting_skills(title, description, self.rules, self.parents)]

    def _by_id(self, title: str, description: str = "") -> dict[str, dict]:
        return {r["skill_id"]: r for r in m2.match_posting_skills(title, description, self.rules, self.parents)}

    def test_aws_s3_and_amazon_s3_and_s3_equivalent_imply_aws(self):
        for phrase in ("Data stored in AWS S3", "Data stored in Amazon S3", "Data stored in S3"):
            with self.subTest(phrase=phrase):
                out = self._by_id("Data Engineer", phrase)
                self.assertEqual(sorted(out), ["amazon_s3", "aws"])
                self.assertEqual(out["aws"]["match_sources"], ["PARENT_ROLLUP"])
                self.assertEqual(out["aws"]["rolled_up_from"], ["amazon_s3"])
                self.assertEqual(out["amazon_s3"]["match_sources"], ["DIRECT"])

    def test_azure_data_factory_and_adf_equivalent_imply_azure(self):
        for phrase in ("Built with Azure Data Factory", "Built with ADF"):
            with self.subTest(phrase=phrase):
                out = self._by_id("Data Engineer", phrase)
                self.assertEqual(sorted(out), ["azure", "azure_data_factory"])
                self.assertEqual(out["azure"]["match_sources"], ["PARENT_ROLLUP"])
                self.assertEqual(out["azure"]["rolled_up_from"], ["azure_data_factory"])

    def test_other_azure_and_aws_children_rollup_consistently(self):
        self.assertEqual(self._ids("DE", "Azure Synapse Analytics"), ["azure", "synapse"])
        self.assertEqual(self._ids("DE", "Synapse"), ["azure", "synapse"])
        self.assertEqual(self._ids("DE", "Azure Data Lake Storage"), ["adls", "azure"])
        self.assertEqual(self._ids("DE", "ADLS"), ["adls", "azure"])
        self.assertEqual(self._ids("DE", "Azure Event Hubs"), ["azure", "event_hubs"])
        self.assertEqual(self._ids("DE", "Event Hubs"), ["azure", "event_hubs"])
        self.assertEqual(self._ids("DE", "Amazon Redshift"), ["aws", "redshift"])
        self.assertEqual(self._ids("DE", "Redshift"), ["aws", "redshift"])
        self.assertEqual(self._ids("DE", "Amazon Kinesis"), ["amazon_kinesis", "aws"])
        self.assertEqual(self._ids("DE", "Kinesis"), ["amazon_kinesis", "aws"])
        self.assertEqual(self._ids("DE", "Google BigQuery"), ["bigquery", "gcp"])
        self.assertEqual(self._ids("DE", "BigQuery"), ["bigquery", "gcp"])

    def test_sql_server_and_mssql_do_not_imply_sql_language(self):
        for phrase in ("Microsoft SQL Server admin", "SQL Server pipelines", "MSSQL cluster"):
            with self.subTest(phrase=phrase):
                self.assertEqual(self._ids("Data Engineer", phrase), ["sql_server"])

    def test_independent_explicit_sql_still_matches_alongside_sql_server(self):
        out = self._by_id("Data Engineer", "We run Microsoft SQL Server and write complex SQL queries daily.")
        self.assertEqual(sorted(out), ["sql", "sql_server"])
        self.assertEqual(out["sql"]["matched_aliases"], ["SQL"])
        self.assertEqual(out["sql"]["match_sources"], ["DIRECT"])
        self.assertEqual(out["sql_server"]["matched_aliases"], ["Microsoft SQL Server"])

    def test_direct_and_rollup_combined_when_parent_also_mentioned(self):
        out = self._by_id("Data Engineer", "We use AWS and Amazon S3 extensively")
        self.assertEqual(sorted(out), ["amazon_s3", "aws"])
        self.assertEqual(out["aws"]["match_sources"], ["DIRECT", "PARENT_ROLLUP"])
        self.assertEqual(out["aws"]["matched_aliases"], ["AWS"])
        self.assertEqual(out["aws"]["rolled_up_from"], ["amazon_s3"])

    def test_word_boundary_safety_preserved(self):
        self.assertEqual(
            self._ids("Engineer", "NoSQL, JavaScript, PySpark, GitHub, GitLab"),
            ["pyspark"],
        )

    def test_overlapping_repeated_multi_word_alias_deduped(self):
        out = self._by_id("Spark Engineer", "Apache Spark and Spark jobs in Python")
        self.assertEqual(sorted(out), ["apache_spark", "python"])
        self.assertEqual(out["apache_spark"]["matched_aliases"], ["Apache Spark", "Spark"])

    def test_cycle_in_parent_map_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "Cycle detected"):
            m2.match_posting_skills("DE", "SQL", self.rules, {"a": "b", "b": "a"})

    def test_empty_parent_map_yields_direct_matches_only(self):
        self.assertEqual(
            [r["skill_id"] for r in m2.match_posting_skills("DE", "Amazon S3", self.rules, {})],
            ["amazon_s3"],
        )

    def test_v1_skill_extractor_remains_untouched(self):
        v1_src = (REPO / "data_platform" / "silver" / "skill_extractor.py").read_text(encoding="utf-8")
        self.assertNotIn("skill_matcher_v2", v1_src)
        self.assertNotIn("PARENT_ROLLUP", v1_src)


if __name__ == "__main__":
    unittest.main(verbosity=2)
