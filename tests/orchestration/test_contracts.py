"""The orchestrator against the real modules it calls. No Spark session is started."""
import inspect
import re
import unittest
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from data_platform.bronze.change_detection import extract_batch
from data_platform.config import settings
from data_platform.gold import gold_service, inputs
from data_platform.gold.datasets import ORIGINS
from data_platform.ingestion import ingestion_service
from data_platform.ingestion.base_adapter import SourceRequest
from data_platform.orchestration import context, run_task, stages, state, synthetic
from data_platform.publishing import publisher
from data_platform.publishing.authorization import PUBLICATION_RIGHTS, SYNTHETIC_SOURCE_POLICY
from data_platform.shared import run_manager
from data_platform.shared.sql_utils import split_statements
from data_platform.silver import silver_service
from tests.orchestration.support import SCOPE, FakeSpark

ROOT = Path(__file__).resolve().parents[2]
SETUP = ROOT / "data_platform" / "setup"


class ServiceSignatures(unittest.TestCase):
    def test_signatures_the_stages_rely_on(self):
        expected = {
            ingestion_service.run_ingestion: ["adapter", "config", "run_id", "failure_injection", "run_mode"],
            silver_service.run_silver_processing: ["config", "run_id", "failure_injection", "run_mode"],
            gold_service.build_gold: ["run_id", "spec"], gold_service.is_gold_ready: ["run_id"],
            publisher.SnapshotPublisher.publish: ["self", "run_id"]}
        for function, names in expected.items():
            with self.subTest(function.__qualname__):
                self.assertEqual(list(inspect.signature(function).parameters), names)
        self.assertIn("ttl", inspect.signature(publisher.SnapshotPublisher).parameters)

    def test_run_statuses_are_all_classified(self):
        self.assertEqual(set(run_manager.VALID_RUN_STATUSES) - set(state.UNFINISHED_RUNS) - {"SUCCESS"},
                         {"PARTIAL", "FAILED", "BLOCKED", "CANCELLED"})
        self.assertIn("RECOVERY", run_manager.VALID_RUN_MODES)

    def test_the_critical_bronze_error_code_is_the_one_the_service_writes(self):
        self.assertIn(f'"FAILED", "{state.CRITICAL_BRONZE_FAILURE}"',
                      inspect.getsource(ingestion_service.run_ingestion))

    def test_the_orchestration_tables_are_not_pinned_by_gold(self):
        self.assertFalse({"pipeline_executions", "orchestration_guard"} & set(inputs.META))

    def test_repository_settings_stay_isolated(self):
        self.assertEqual((settings.ENVIRONMENT, settings.ALLOW_EXTERNAL_CALLS, settings.ALLOW_PUBLICATION,
                          settings.ALLOW_PUBLIC_METRICS, settings.APPROVED_TEST_CALLS_REMAINING),
                         ("test", False, False, False, 0))


class SyntheticSource(unittest.TestCase):
    day = date(2026, 12, 31)
    scope = context.SCOPES[SCOPE]

    def fetch(self, day):
        source = synthetic.adapter(self.scope, day)
        self.assertIs(source.external, False)
        plan = source.plan_pages("GB", self.scope.role_alias, 8, self.scope.page_size)
        records = []
        for page in range(1, plan.pages + 1):
            response = source.fetch_page(SourceRequest(f"r-p{page}", page, page, self.scope.page_size, 8), "GB", "x")
            self.assertEqual(source.validate_response(response), (True, "valid"))
            records += response.records
        return plan, records

    def test_all_pages_together_give_the_reported_total(self):
        plan, records = self.fetch(self.day)
        self.assertEqual((plan.pages, plan.total_available, len(records)), (2, 21, 21))

    def test_the_same_night_is_reproduced_exactly_and_nothing_is_rejected(self):
        hashes = []
        for _ in range(2):
            eligible, rejected = extract_batch(self.fetch(self.day)[1], "mock", "GB", "r", 0)
            self.assertEqual((len({row["posting_key"] for row in eligible}), rejected), (21, []))
            hashes.append([row["payload_hash"] for row in eligible])
        self.assertEqual(*hashes)
        # Pinned: recovery of a stored night needs these bytes. Raise Scope.generator_version to change them.
        import hashlib
        self.assertEqual(hashlib.sha256("".join(hashes[0]).encode()).hexdigest(), "07d3596921cfd1005ac26d596f379c76d9c90417639d5714c4d9bd2390196d44")

    def test_consecutive_nights_have_new_changed_and_unchanged_postings(self):
        def hashes(day):
            return {row["posting_key"]: row["payload_hash"]
                    for row in extract_batch(self.fetch(day)[1], "mock", "GB", "r", 0)[0]}
        first, second = hashes(self.day), hashes(self.day + timedelta(1))
        shared = first.keys() & second.keys()
        self.assertEqual((len(second.keys() - first.keys()), len(first.keys() - second.keys()),
                          sum(first[key] != second[key] for key in shared), len(shared)), (3, 3, 1, 18))

    def test_postings_are_displayable_and_published_before_the_night_can_start(self):
        link = re.compile(rf"https://{re.escape(ORIGINS['mock'])}/[A-Za-z0-9/_~.-]+")
        for posting in self.fetch(self.day)[1]:
            self.assertRegex(posting["redirect_url"], rf"\A{link.pattern}\Z")
            self.assertLess(posting["created"], "2026-12-30T19:00:00Z")  # midnight in Tashkent


class SetupScripts(unittest.TestCase):
    def statements(self, name):
        return split_statements((SETUP / name).read_text(encoding="utf-8"))

    def test_scripts_only_create_or_insert_in_the_test_schema(self):
        for name in ("17_orchestration_test.sql", "18_orchestration_test_seed.sql"):
            for statement in self.statements(name):
                code = re.sub(r"--[^\n]*", "", statement).strip()
                with self.subTest(name=name, statement=code[:60]):
                    self.assertRegex(code, r"\A(CREATE TABLE IF NOT EXISTS|INSERT INTO|ALTER TABLE) joblens\.test\.metadata_")
                    if code.startswith("ALTER"):
                        self.assertRegex(code, r"\AALTER TABLE joblens\.test\.metadata_(pipeline_executions|"
                                               r"orchestration_guard) ADD CONSTRAINT valid_\w+ CHECK \(")
                    self.assertFalse(re.findall(r"joblens\.(?!test\.metadata_)", code))
                    if code.startswith("INSERT"):
                        self.assertIn("WHERE NOT EXISTS", code)

    def test_table_columns_match_the_store(self):
        executions, guard = (re.sub(r"--[^\n]*", "", statement)
                             for statement in self.statements("17_orchestration_test.sql")[:2])
        body = executions[executions.index("(") + 1:executions.rindex(") USING")]
        body = re.sub(r"COMMENT '[^']*'", "", body)
        columns = [part.split()[0] for part in body.split(",") if part.strip()]
        fake = [row["name"] for row in FakeSpark().run("PRAGMA table_info(metadata_pipeline_executions)")]
        self.assertEqual(columns, fake)
        self.assertEqual(set(state._COLUMNS) | {"created_at", "updated_at"}, set(columns))
        fake = [row["name"] for row in FakeSpark().run("PRAGMA table_info(metadata_orchestration_guard)")]
        self.assertEqual(re.findall(r"AS (\w+)(?:,|\s*\Z)", guard), fake)
        self.assertIn(f"AS SELECT '{state.RESOURCE}' AS resource, CAST(0 AS BIGINT) AS generation", guard)
        self.assertRegex(executions, r"\brevision BIGINT NOT NULL")
        for statement in (executions, guard):
            self.assertIn("'delta.isolationLevel' = 'Serializable'", statement)

    def test_seed_columns_exist_and_match_their_values(self):
        ddl = (SETUP / "04_create_metadata_tables.sql").read_text(encoding="utf-8")
        for statement in self.statements("18_orchestration_test_seed.sql"):
            code = re.sub(r"--[^\n]*", "", statement)
            table, names, values = re.search(
                r"INSERT INTO joblens\.test\.metadata_(\w+)\s*\(([^)]*)\)\s*SELECT(.*?)\bWHERE NOT EXISTS",
                code, re.S).groups()
            names = [name.strip() for name in names.split(",")]
            body = ddl[ddl.index(f"joblens.metadata.{table} ("):]
            body = body[:body.index("\n)\n")]
            required = re.findall(r"^  (\w+) \w+ NOT NULL", body, re.M)
            with self.subTest(table=table):
                self.assertLessEqual(set(names), set(re.findall(r"^  (\w+) [A-Z]+", body, re.M)))
                self.assertLessEqual(set(required), set(names))
                self.assertEqual(len(re.sub(r"\([^)]*\)|'[^']*'", "", values).split(",")), len(names))

    def test_seeded_rights_and_attribution(self):
        text = (SETUP / "18_orchestration_test_seed.sql").read_text(encoding="utf-8")
        rights = re.findall(r"SELECT 'mock#(\w+)#v1', 'mock', '(\w+)', 'APPROVED'", text)
        self.assertTrue(all(first == second for first, second in rights))
        self.assertEqual({right for right, _ in rights},
                         {"API_ACCESS", "RAW_STORAGE", *inputs.RIGHTS, *PUBLICATION_RIGHTS})
        for statement in self.statements("18_orchestration_test_seed.sql"):
            if "metadata_source_permissions" in statement:
                self.assertEqual(len(set(re.findall(r"#(\w+)#v1|permission_type = '(\w+)'", statement))), 2)
                first, second = (a or b for a, b in re.findall(r"#(\w+)#v1|permission_type = '(\w+)'", statement))
                self.assertEqual(first, second)  # the NOT EXISTS clause names the same right
                # No end and no day limit: Gold refuses finite retention.
                self.assertIn("CAST(NULL AS TIMESTAMP), CAST(NULL AS INT), ", statement)
        self.assertRegex(text, r"CAST\(NULL AS TIMESTAMP\), 100000, 0, 0, 0, true,")
        entry = SYNTHETIC_SOURCE_POLICY["mock"]
        self.assertEqual(text.count(f"true, '{entry.label}', '{entry.site_url}'"), len(PUBLICATION_RIGHTS))
        scope = context.SCOPES[SCOPE]
        self.assertIn(f"'mock#{scope.budget_identity}#DAILY'", text)
        self.assertIn(f"\n       {scope.page_size}, {scope.page_size}, {context.LOOKBACK_DAYS}, 30, 1,", text)


class EntryPoint(unittest.TestCase):
    ARGS = ["open_execution", f"--repo-root={ROOT}", f"--scope={SCOPE}", "--logical-date=2026-12-31",
            "--label=rerun-1", "--generation=3", "--job-run-id=41", f"--code-commit={'b' * 40}"]

    def test_parameters_reach_the_task(self):
        seen = []
        row = SimpleNamespace(execution_id="e", status="OPEN", bronze_run_id=None, silver_run_id=None,
                              gold_run_id=None, publication=None)
        with (mock.patch.object(run_task, "session", FakeSpark), mock.patch("builtins.print"),
              mock.patch.dict(stages.TASKS, open_execution=lambda *args: seen.append(args) or row)):
            run_task.main(self.ARGS)
        store, services, execution = seen[0]
        self.assertIsInstance(store, state.Store)
        self.assertIsInstance(services, stages.Services)
        self.assertEqual((execution.scope.scope_id, execution.logical_date.isoformat(), execution.label,
                          execution.generation, execution.job_run_id, execution.code_commit),
                         (SCOPE, "2026-12-31", "rerun-1", 3, "41", "b" * 40))

    def test_the_file_works_as_a_script_from_another_folder(self):
        import subprocess, sys, tempfile
        arguments = [arg.replace(SCOPE, "other:GB:data_engineer") for arg in self.ARGS]
        with tempfile.TemporaryDirectory() as elsewhere:
            result = subprocess.run([sys.executable, "-B", str(ROOT / "data_platform" / "orchestration" / "run_task.py"),
                                     *arguments], cwd=elsewhere, capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("ScopeNotConfigured", result.stderr)  # imported from --repo-root and really ran

    def test_unknown_tasks_and_parameters_start_nothing(self):
        with mock.patch.object(run_task, "session", side_effect=AssertionError("no session expected")):
            with self.assertRaises(ValueError):
                run_task.main(["publish_public", *self.ARGS[1:]])
            with self.assertRaises(ValueError):
                run_task.main([arg.replace(SCOPE, "other:GB:data_engineer") for arg in self.ARGS])
            with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
                run_task.main([*self.ARGS, "--allow-publication=true"])

    def test_the_scope_decides_the_environment_once_per_process(self):
        import os
        with mock.patch.dict(os.environ), mock.patch.object(run_task, "session", side_effect=AssertionError):
            with self.assertRaisesRegex(RuntimeError, "other environment"):  # this process runs in test
                run_task.main([arg.replace(SCOPE, "adzuna:GB:data_engineer") for arg in self.ARGS])
        import subprocess, sys
        code = ("import sys; sys.path.insert(0, sys.argv[1]); from data_platform.orchestration import run_task; "
                "run_task._enter_environment('adzuna:GB:data_engineer'); "
                "from data_platform import monitoring; from data_platform.gold import inputs; "
                "from data_platform.orchestration import context; inputs.isolated(); "
                "scope = context.configured_scope('adzuna:GB:data_engineer'); "
                "print(list(context.SCOPES), scope.lookback_days, scope.dictionary_version, "
                "inputs.table('gold', 'job_explorer'), monitoring.VOLUME)")
        result = subprocess.run([sys.executable, "-B", "-c", code, str(ROOT)], capture_output=True, text=True)
        self.assertEqual(result.stdout.strip(), "['adzuna:GB:data_engineer'] 30 2 joblens.gold.job_explorer "
                         "/Volumes/joblens/metadata/operational_health", result.stderr[-600:])

    def test_production_is_refused_by_the_publisher(self):
        from data_platform.publishing.authorization import (
            ADZUNA_SOURCE_POLICY, APPROVED_PUBLIC_SOURCES, Channel, environment_problems)
        self.assertEqual(APPROVED_PUBLIC_SOURCES, frozenset())
        production = SimpleNamespace(
            validate_settings=lambda: None, ENVIRONMENT="production", ALLOW_EXTERNAL_CALLS=True,
            ALLOW_PUBLICATION=True, ALLOW_PUBLIC_METRICS=False, APPROVED_TEST_CALLS_REMAINING=0)
        tables = SimpleNamespace(visibility="private", conditional_create=True, conditional_replace=True,
                                 conditional_delete=True, strong_readback=True, cache_control=False, purge=False)
        problems = " ".join(environment_problems(production, Channel.PUBLIC, tables, ADZUNA_SOURCE_POLICY))
        for reason in ("blocked by the public snapshot contract", "requires public storage", "approved public source"):
            self.assertIn(reason, problems)

    def test_the_production_control_tables_are_those_of_the_test(self):
        import importlib.util
        path = ROOT / "data_platform" / "setup" / "21_production_adzuna.py"
        spec = importlib.util.spec_from_file_location("production_setup", path)
        setup = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(setup)
        text = "\n".join(setup.statements())
        self.assertNotIn("joblens.test", text)
        self.assertNotIn("INSERT", text)
        for name in ("gold_writer_guard", "pipeline_executions", "orchestration_guard", "publication_objects",
                     "publication_registry", "publisher_guard", "operational_health", "source_requests"):
            self.assertIn(f"CREATE TABLE IF NOT EXISTS joblens.metadata.{name}", text)
        self.assertIn("CREATE VOLUME IF NOT EXISTS joblens.metadata.operational_health", text)

    def test_a_session_needs_isolation_and_gets_the_exact_time_zone(self):
        from pyspark.sql import SparkSession
        session = mock.Mock()
        with mock.patch.object(SparkSession, "builder", mock.Mock(getOrCreate=lambda: session)):
            self.assertIs(run_task.session(), session)
            session.conf.set.assert_called_once_with("spark.sql.session.timeZone", "UTC")
            with mock.patch.object(settings, "ALLOW_PUBLICATION", True), self.assertRaises(ValueError):
                run_task.session()


if __name__ == "__main__":
    unittest.main()
