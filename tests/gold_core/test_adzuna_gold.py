"""Adzuna-shaped rows in local Spark: role, link and removal of closed vacancies. No Delta."""
from dataclasses import replace
import json
from pathlib import Path
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from data_platform.config import settings
from data_platform.gold import context, datasets as ds, gold_service
from data_platform.silver import role_classifier
import test_gold_core as core  # as a module: its own tests must not run twice

ROOT = Path(__file__).resolve().parents[2]
SPEC = context.BuildSpec("b2", "s2", "2026-03-01T00:00:00Z", "2026-02-22", "2026-03-01", 2, source_id="adzuna")
LINK = "https://www.adzuna.co.uk/jobs/land/ad/{}?se=aB-_9&utm_medium=api&utm_source=1a2b3c4d&v=0A"


class AdzunaGold(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        core.GoldSmoke.setUpClass.__func__(cls)

    def frame(self, rows, schema):
        """Rows as JSON text: local Spark on Windows needs no Python worker for them."""
        names = [part.split()[0] for part in schema.split(", ")]
        body = json.dumps([dict(zip(names, row)) for row in rows])
        return self.spark.sql(f"SELECT inline(from_json(:body, 'array<struct<{schema.replace(' ', ':').replace(',:', ',')}>>'))",
                              args={"body": body})

    def test_each_environment_builds_only_its_own_sources(self):
        with self.assertRaises(ValueError):
            SPEC.bind(core.RUN)
        with patch.object(settings, "ENVIRONMENT", "production"):
            self.assertEqual(SPEC.bind(core.RUN).scope_id, "adzuna:GB:data_engineer")
            for source in context.SOURCES["test"]:
                with self.assertRaises(ValueError):
                    replace(SPEC, source_id=source).bind(core.RUN)

    def test_role_names_inside_longer_titles(self):
        data = json.loads((ROOT / "data_platform/config/role_aliases_v2.json").read_text(encoding="utf-8"))
        rows = [dict(alias, role_id=role["role_id"], normalized_alias=alias["alias"].lower())
                for role in data["roles"] for alias in role["aliases"]]
        titles = {"Senior Data Engineer - AWS / Python (Hybrid)": True, "Data Engineer": True,
                  "Lead Data Platform Engineer": True, "Data Engineers x3, Leeds": True,
                  "Head of Data Engineering": False, "Data Centre Engineer": False,
                  "Big Data Engineering Course": False, "Metadata Engineer": False, "Data Analyst": False}
        events = self.frame([(f"k{i}", "r", "h", title.lower()) for i, title in enumerate(titles)],
                            "posting_key string, run_id string, payload_hash string, normalized_title string")
        spark = SimpleNamespace(sql=self.spark.sql, createDataFrame=lambda data, schema: self.frame(
            data, ", ".join(f"{field.name} {field.dataType.simpleString()}" for field in schema.fields)))
        with (patch.object(role_classifier.md, "get_active_role_aliases", return_value=rows),
              patch.object(role_classifier, "_spark", return_value=spark)):
            found = {row.normalized_title: row.role_id == "data_engineer"
                     for row in role_classifier.classify_roles(events, 2).collect()}
        self.assertEqual(found, {title.lower(): expected for title, expected in titles.items()})

    def test_links(self):
        good = [LINK.format(5), "https://www.adzuna.co.uk/jobs/details/5?utm_medium=api&utm_source=1a"]
        bad = ["http://www.adzuna.co.uk/jobs/details/5?v=1", "https://www.adzuna.co.uk.example/jobs/details/5?v=1",
               "https://www.adzuna.co.uk/jobs/details/5?next=https://x", "https://www.adzuna.co.uk/jobs/details/5",
               "https://www.adzuna.co.uk/login?v=1", LINK.format(5) + "#a", LINK.format(5) + "\n"]
        links = self.frame([(link,) for link in good + bad], "link string")
        found = {row.link for row in links.where(links.link.rlike(ds.link_policy("adzuna"))).collect()}
        self.assertEqual(found, set(good))

    def frames(self, seen_now):
        """Ten postings of an earlier night; the newest run returned only ``seen_now`` of them."""
        jobs = self.spark.sql("""
            SELECT concat('adzuna:GB:', id) posting_key, cast(id AS string) source_job_id, 'adzuna' source,
              'GB' country_code, 'data_engineer' role_id, 'ACTIVE' record_status, 2 dictionary_version,
              1 transformation_version, concat('h', id) business_hash, timestamp'2026-02-10' first_seen_at,
              timestamp'2026-02-10' last_seen_at, timestamp'2026-02-09' published_at FROM range(10)""")
        observations = self.spark.sql(f"""
            SELECT 'adzuna' source_id, concat('adzuna:GB:', id) posting_key, 'b1' run_id,
              timestamp'2026-02-10' observed_at FROM range(10)
            UNION ALL SELECT 'adzuna', concat('adzuna:GB:', id), 'b2', timestamp'2026-03-01' FROM range({seen_now})""")
        history = jobs.selectExpr("posting_key", "business_hash", "true is_current",
                                  "cast(NULL AS timestamp) valid_to", "first_seen_at valid_from")
        return dict(job_postings=jobs, posting_observations=observations, job_postings_history=history)

    def test_a_vacancy_that_a_complete_search_no_longer_returns_is_removed(self):
        barrier = {"barrier": {"silver_version": 1}}
        for complete, expected in ((True, 4), (False, 10)):  # an incomplete search proves nothing
            with self.subTest(complete=complete):
                listed, history, _ = gold_service._population(self.frames(4), SPEC, barrier, complete)
                self.assertEqual((listed.count(), history.count()), (expected, 10))
        self.assertEqual(gold_service._population(self.frames(10), SPEC, barrier, True)[0].count(), 10)


if __name__ == "__main__":
    unittest.main()
