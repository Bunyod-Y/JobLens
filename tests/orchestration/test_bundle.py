"""The deployment definition. Offline: nothing here contacts a workspace."""
from datetime import date, datetime, timedelta, timezone
import json
import os
import re
import shutil
import subprocess
import unittest
from pathlib import Path

try:
    import yaml
except ImportError:
    yaml = None
try:
    import jsonschema
except ImportError:
    jsonschema = None

from data_platform.orchestration import context, stages

ROOT = Path(__file__).resolve().parents[2]
BUNDLE, JOB = ROOT / "databricks.yml", ROOT / "resources" / "nightly_snapshot.job.yml"


@unittest.skipIf(yaml is None, "PyYAML is not installed")
class Definition(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bundle = yaml.safe_load(BUNDLE.read_text(encoding="utf-8"))
        jobs = yaml.safe_load(JOB.read_text(encoding="utf-8"))["resources"]["jobs"]
        assert list(jobs) == ["nightly_snapshot"]
        cls.job = jobs["nightly_snapshot"]
        cls.tasks = {task["task_key"]: task for task in cls.job["tasks"]}

    def test_dag(self):
        order = list(stages.TASKS)
        self.assertEqual(list(self.tasks), order)
        for index, name in enumerate(order):
            needs = [item["task_key"] for item in self.tasks[name].get("depends_on", [])]
            expected = order[:-1] if name == order[-1] else order[index - 1:index] if index else []
            with self.subTest(task=name):
                self.assertEqual(needs, expected)
                self.assertEqual(self.tasks[name].get("run_if"), "ALL_DONE" if name == order[-1] else None)

    def test_schedule_is_active_at_half_past_five_in_tashkent(self):
        self.assertEqual(self.job["schedule"], {"quartz_cron_expression": "0 30 5 * * ?",
                                                "timezone_id": "Asia/Tashkent", "pause_status": "UNPAUSED"})
        self.assertFalse({"trigger", "triggers", "continuous"} & set(self.job))

    def test_runs_never_overlap_and_wait_in_the_queue(self):
        self.assertEqual((self.job["max_concurrent_runs"], self.job["queue"]), (1, {"enabled": True}))

    def test_retries_are_explicit(self):
        self.assertEqual({name: task["max_retries"] for name, task in self.tasks.items()}, {
            "open_execution": 1, "ingest_bronze": 2, "transform_silver": 2, "build_gold": 0,
            "rehearse_publication": 0, "close_execution": 1})
        for name, task in self.tasks.items():
            with self.subTest(task=name):
                self.assertIs(task["disable_auto_optimization"], True)
                self.assertIs(task["retry_on_timeout"], False)
                self.assertGreater(task["timeout_seconds"], 0)

    def test_every_task_is_serverless_and_runs_the_entry_point_with_all_parameters(self):
        cluster = {"new_cluster", "existing_cluster_id", "job_cluster_key", "libraries"}
        self.assertNotIn("job_clusters", self.job)
        keys = {env["environment_key"] for env in self.job["environments"]}
        for name, task in self.tasks.items():
            script = task["spark_python_task"]
            with self.subTest(task=name):
                self.assertFalse(cluster & set(task))
                self.assertIn(task["environment_key"], keys)
                self.assertTrue((JOB.parent / script["python_file"]).resolve().samefile(
                    ROOT / "data_platform" / "orchestration" / "run_task.py"))
                self.assertEqual(script["parameters"], [
                    name, "--repo-root=${workspace.file_path}", "--scope={{job.parameters.scope}}",
                    "--logical-date={{job.parameters.logical_date}}", "--label={{job.parameters.label}}",
                    "--generation={{job.parameters.generation}}", "--job-run-id={{job.run_id}}",
                    "--code-commit=${bundle.git.commit}"])

    def test_job_parameters(self):
        self.assertEqual({item["name"]: item["default"] for item in self.job["parameters"]}, {
            "logical_date": "{{job.trigger.time.iso_date}}", "scope": "mock:GB:data_engineer",
            "label": "scheduled", "generation": "0"})

    def test_the_utc_date_of_a_scheduled_start_is_the_tashkent_date(self):
        """The default date has no arithmetic. That is right only while both dates are the same."""
        second, minute, hour = map(int, self.job["schedule"]["quartz_cron_expression"].split()[:3])
        self.assertEqual(self.job["schedule"]["timezone_id"], "Asia/Tashkent")
        offset = context.SCHEDULE_OFFSET
        for day in (date(2026, 12, 31), date(2027, 1, 1), date(2028, 2, 29)):
            planned = datetime(day.year, day.month, day.day, hour, minute, second, tzinfo=timezone(offset))
            default = planned.astimezone(timezone.utc).date().isoformat()  # what Databricks fills in
            execution = context.parse_execution(
                scope="mock:GB:data_engineer", logical_date=default, label="scheduled", generation="0",
                job_run_id="1", code_commit="a" * 40)
            with self.subTest(day=day):
                self.assertEqual(execution.logical_date, day)
                context.require_current(execution, planned.astimezone(timezone.utc))  # on time
                context.require_current(execution, planned.astimezone(timezone.utc) + timedelta(hours=40))  # queued
                # Bronze starts a little later and still covers the seven whole UTC days before.
                bronze = planned.astimezone(timezone.utc) + timedelta(minutes=3)
                period = context.gold_dates(round(bronze.timestamp() * 1_000_000))
                first = day - timedelta(days=7)
                self.assertEqual((period["period_start"], period["period_end"]), (first.isoformat(), default))
                self.assertLessEqual(bronze - timedelta(days=context.LOOKBACK_DAYS),
                                     datetime(first.year, first.month, first.day, tzinfo=timezone.utc))
                with self.assertRaises(ValueError):  # a day later it names an old night
                    context.require_current(execution, planned.astimezone(timezone.utc) + timedelta(hours=48))

    def test_the_test_target_changes_nothing_and_production_stays_paused(self):
        self.assertEqual(set(self.bundle["targets"]), {"test", "production"})
        self.assertEqual(self.bundle["targets"]["test"],
                         {"default": True, "presets": {"trigger_pause_status": "PAUSED"}})
        production = self.bundle["targets"]["production"]
        self.assertEqual(set(production), {"presets", "resources"})
        self.assertEqual(set(production["resources"]["jobs"]), {"nightly_snapshot"})
        job = production["resources"]["jobs"]["nightly_snapshot"]
        self.assertEqual(set(job), {"name", "description", "tags", "schedule", "parameters"})
        self.assertNotEqual(job["name"], self.job["name"])
        self.assertEqual(job["schedule"]["pause_status"], "PAUSED")
        self.assertEqual(job["parameters"], [{"name": "scope", "default": "adzuna:GB:data_engineer"}])

    def test_the_job_is_included(self):
        found = [path for pattern in self.bundle["include"] for path in ROOT.glob(pattern)]
        self.assertEqual(found, [JOB])

    def test_every_outcome_sends_a_mail_to_the_private_list(self):
        self.assertEqual(self.job["email_notifications"], {
            "on_success": "${var.alert_emails}", "on_failure": "${var.alert_emails}", "no_alert_for_skipped_runs": False})

    def test_the_job_outlasts_its_tasks(self):
        self.assertGreaterEqual(self.job["timeout_seconds"], sum(t["timeout_seconds"] for t in self.tasks.values()))
        self.assertGreaterEqual(self.tasks["open_execution"]["timeout_seconds"],  # it may finish both
                                self.tasks["ingest_bronze"]["timeout_seconds"] + self.tasks["transform_silver"]["timeout_seconds"])
        self.assertEqual(self.job["environments"], [{"environment_key": "default", "spec": {"environment_version": "5"}}])

    def test_only_code_and_contracts_are_deployed(self):
        self.assertEqual(self.bundle["sync"], {"paths": ["data_platform", "contracts"]})

    def test_nothing_private_is_committed(self):
        for path in (BUNDLE, JOB):
            text = path.read_text(encoding="utf-8")
            with self.subTest(path=path.name):
                self.assertFalse(re.findall(r"[\w.+-]+@[\w-]+\.\w+|https?://|cloud\.databricks|dapi[0-9a-f]", text))
        self.assertEqual(self.bundle["variables"]["alert_emails"]["default"], [])
        self.assertIn(".databricks/", (ROOT / ".gitignore").read_text(encoding="utf-8").split())


def _cli():
    return os.environ.get("JOBLENS_DATABRICKS_CLI") or shutil.which("databricks")


@unittest.skipIf(yaml is None or jsonschema is None or _cli() is None,
                 "needs PyYAML, jsonschema and the Databricks CLI (offline use only)")
class CliSchema(unittest.TestCase):
    def test_files_match_the_schema_of_the_installed_cli(self):
        printed = subprocess.run([_cli(), "bundle", "schema"], capture_output=True, check=True).stdout

        def python_patterns(node):  # the schema uses Go character classes
            if isinstance(node, dict):
                return {key: value.replace(r"[\p{L}\p{N}]", "[a-zA-Z0-9]").replace(r"\p{L}", "[a-zA-Z]")
                        if key == "pattern" and isinstance(value, str) else python_patterns(value)
                        for key, value in node.items()}
            return [python_patterns(item) for item in node] if isinstance(node, list) else node
        schema = python_patterns(json.loads(printed))
        validator = jsonschema.validators.validator_for(schema)(schema)
        for path in (BUNDLE, JOB):
            document = yaml.safe_load(path.read_text(encoding="utf-8"))
            with self.subTest(path=path.name):
                self.assertEqual([error.message[:200] for error in validator.iter_errors(document)], [])
        document["resources"]["jobs"]["nightly_snapshot"]["max_concurent_runs"] = 1
        self.assertTrue(list(validator.iter_errors(document)))  # the check can fail


if __name__ == "__main__":
    unittest.main()
