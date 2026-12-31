import json
import re
import unittest
from datetime import datetime, timezone
from unittest.mock import mock_open, patch

from data_platform.monitoring import health as h, LATEST, VOLUME, worst

NOW = datetime(2026, 12, 31, tzinfo=timezone.utc)
EXEC = "aaaaaaaa-aaaa-5aaa-8aaa-aaaaaaaaaaaa"
GOLD = "bbbbbbbb-bbbb-5bbb-8bbb-bbbbbbbbbbbb"
SCOPE = "mock:GB:data_engineer"
SID = h.snapshot_id(GOLD)
REQUIRED = {s: [s + "-check"] for s in h.STAGES}


def us(hours):
    return int((NOW.timestamp() + hours * 3600) * 1000000)


def fixture():
    guard = dict(generation=0, acquired_us=None)
    return {
        "pipeline_executions": [dict(execution_id=EXEC, scope_id=SCOPE, job_run_id="42",
                                     bronze_run_id="b", silver_run_id="s", gold_run_id=GOLD,
                                     status="COMPLETE", created_us=us(-.5), updated_us=us(0))],
        "orchestration_guard": [dict(guard, resource="orchestration", execution_id=None,
                                     job_run_id=None, reviews_json=None)],
        "gold_writer_guard": [dict(guard, resource="gold", held=False, run_id=None)],
        "pipeline_runs": [dict(run_id=GOLD, role_id="gold", status="SUCCESS", start_us=us(-1))],
        "data_quality_results": [dict(layer=s, check_id=s + "-check", severity="CRITICAL",
                                      result_status="PASS") for s in h.STAGES],
        "checkpoints": [dict(end_us=us(-26))],
        "source_coverage": [dict(coverage_status="COMPLETE", coverage_complete=True)],
        "publication_registry": [dict(status="PUBLISHED", snapshot_id=SID, expiry_us=us(6))],
        "publisher_guard": [dict(guard, resource="publisher", held=False, holder=None)],
    }


class LocalInputs:
    META = ("pipeline_runs", "checkpoints", "data_quality_results")

    def __init__(self):
        self.events = []

    def isolated(self):
        self.events.append("isolated")

    def table(self, layer, key):
        self.events.append(key)
        return f"joblens.test.{layer}_{key}"


class Spark:
    def __init__(self):
        self.tables = fixture()
        self.calls = []

    def sql(self, sql, args):
        self.calls.append((sql, args))
        if sql.startswith("SELECT"):
            name = re.search(r"FROM joblens\.test\.(metadata|gold)_(\w+)", sql)[2]
            self.rows = self.tables[name]
            if isinstance(self.rows, Exception):
                raise self.rows
        else:
            self.rows = []
        return self

    def collect(self):
        return self.rows


class Health(unittest.TestCase):
    def setUp(self):
        self.spark = Spark()
        self.t = self.spark.tables
        self.inputs = LocalInputs()
        self.enterContext(patch.object(h, "_inputs", return_value=self.inputs))
        self.enterContext(patch.object(h, "_required_checks", return_value=REQUIRED))

    def report(self):
        return h.evaluate(self.spark, scope_id=SCOPE, execution_id=EXEC, job_run_id="42", now=NOW)

    def check(self, key, expected):
        row = next(c for c in self.report()["checks"] if c["id"] == key)
        self.assertEqual(row["status"], expected, row)
        return row

    def change(self, table, **changes):
        self.t[table][0].update(changes)

    def test_all_ok_select_only_once_each(self):
        report = self.report()
        self.assertEqual(report["status"], "OK", report)
        self.assertEqual(len(report["checks"]), 10)
        for row in report["checks"]:
            self.assertEqual(row["status"], "OK")
            self.assertEqual(set(row), {"id", "status", "observed", "threshold", "reason"})
        self.assertEqual(self.inputs.events[0], "isolated")
        self.assertCountEqual(self.inputs.events[1:], self.t)
        self.assertEqual(len(self.spark.calls), len(self.t))
        for sql, args in self.spark.calls:
            self.assertRegex(sql, r"^SELECT .* FROM joblens\.test\.")
            self.assertNotRegex(sql, r"(?i)\b(DELETE|UPDATE|INSERT|MERGE|record_json)\b|;")
            self.assertEqual(set(re.findall(r":(\w+)", sql)), set(args))
            if "source_coverage" in sql:
                self.assertEqual(args, dict(scope=SCOPE, sid=SID, bronze="b", silver="s"))

    def test_missing_or_unreadable_for_every_check(self):
        sources = ["pipeline_executions", "orchestration_guard", "gold_writer_guard",
                   "pipeline_runs", "data_quality_results", "checkpoints", "source_coverage",
                   "publication_registry", "publisher_guard", "pipeline_executions"]
        for i, table in enumerate(sources, 1):
            with self.subTest(table=table):
                original = self.t[table]
                self.t[table] = PermissionError("private")
                self.check(f"H{i:02}", "UNKNOWN")
                if table not in ("pipeline_runs", "publication_registry"):
                    self.t[table] = []
                    self.check(f"H{i:02}", "UNKNOWN")
                self.t[table] = original

    def test_not_provisioned_and_sanitization(self):
        for table in ("publisher_guard", "publication_registry"):
            self.t[table] = RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] private")
        self.change("orchestration_guard", reviews_json='{"note":"private"}')
        report = self.report()
        self.assertEqual(report["status"], "UNKNOWN")
        self.assertEqual([r["reason"] for r in report["checks"][7:9]], ["not provisioned"] * 2)
        self.assertNotIn("private", json.dumps(report))

    def test_outcome_failure_interruption_and_detail(self):
        for status, code, expected in [("FAILED", "gold_not_ready", "EVIDENCE"),
                                       ("INTERRUPTED", "gold_unfinished", "INTERRUPTED"),
                                       ("FAILED", "private", "UNCLASSIFIED")]:
            self.change("pipeline_executions", status=status, error_code=code)
            self.assertEqual(self.check("H01", "CRITICAL")["observed"]["failure_class"], expected)
            self.assertNotIn("private", json.dumps(self.report()))
        self.change("pipeline_executions", error_code="gold_failed")
        self.change("pipeline_runs", status="FAILED", error_code="GOLD_CRITICAL_DQ")
        self.assertEqual(self.check("H01", "CRITICAL")["observed"]["failure_class"], "QUALITY")
        self.change("pipeline_executions", job_run_id="51")
        self.check("H01", "UNKNOWN")

    def test_guard_owner_and_age(self):
        self.change("orchestration_guard", execution_id=EXEC, job_run_id="42", acquired_us=us(-6))
        self.check("H02", "OK")
        self.change("orchestration_guard", acquired_us=us(-6.01))
        self.check("H02", "CRITICAL")
        self.change("orchestration_guard", job_run_id="43", acquired_us=us(-1))
        self.check("H02", "CRITICAL")

    def test_gold_ownership(self):
        self.change("gold_writer_guard", held=True, run_id=GOLD, acquired_us=us(-1))
        self.check("H03", "CRITICAL")
        self.change("pipeline_executions", status="OPEN")
        self.check("H03", "CRITICAL")
        self.change("pipeline_runs", status="RUNNING")
        self.check("H03", "OK")
        self.t["pipeline_runs"] = []
        self.check("H03", "UNKNOWN")

    def test_stale_runs(self):
        for status in ("CREATED", "RUNNING"):
            self.change("pipeline_runs", status=status, start_us=us(-6))
            self.check("H04", "OK")
            self.change("pipeline_runs", start_us=us(-7))
            self.check("H04", "CRITICAL")
            self.change("pipeline_runs", start_us=None)
            self.check("H04", "UNKNOWN")

    def test_quality(self):
        self.change("data_quality_results", result_status="FAIL")
        self.check("H05", "CRITICAL")
        self.change("data_quality_results", severity="WARNING")
        self.check("H05", "WARN")
        self.t["data_quality_results"].pop()
        self.change("data_quality_results", result_status="PASS")
        self.check("H05", "UNKNOWN")

    def test_bronze_review(self):
        self.change("pipeline_runs", run_id="old", status="FAILED", role_id="silver",
                    error_code="critical_dq_failure")
        self.check("H05", "OK")
        self.change("pipeline_runs", role_id="data_engineer")
        self.check("H05", "CRITICAL")
        self.change("orchestration_guard", reviews_json='{"old":{"note":"private","at_us":123}}')
        self.check("H05", "OK")
        self.assertNotIn("private", json.dumps(self.report()))

    def test_freshness_and_duration(self):
        for age, expected in [(26, "OK"), (26.01, "WARN"), (50, "WARN"), (50.01, "CRITICAL")]:
            self.change("checkpoints", end_us=us(-age))
            self.check("H06", expected)
        self.change("pipeline_executions", created_us=us(-.51))
        self.check("H10", "WARN")
        self.change("pipeline_executions", created_us=us(1))
        self.check("H10", "UNKNOWN")

    def test_coverage(self):
        self.change("source_coverage", coverage_complete=False, coverage_status="PARTIAL")
        self.check("H07", "CRITICAL")
        self.change("pipeline_executions", gold_run_id=None)
        self.check("H07", "UNKNOWN")

    def test_snapshot(self):
        for remaining, level in [(6, "OK"), (5, "WARN"), (0, "CRITICAL"), (-1, "CRITICAL")]:
            self.change("publication_registry", expiry_us=us(remaining), record_json="private")
            self.check("H08", level)
            self.assertNotIn("private", json.dumps(self.report()))
        self.t["publication_registry"] = []
        self.check("H08", "CRITICAL")

    def test_publisher(self):
        self.change("publisher_guard", held=True, owner="private", holder="publish:" + SID, acquired_us=us(-1))
        self.check("H09", "CRITICAL")
        self.change("pipeline_executions", status="OPEN")
        self.change("publication_registry", status="VALIDATING")
        self.check("H09", "OK")
        self.change("publisher_guard", holder="private")
        self.assertNotIn("private", json.dumps(self.report()))

    def test_worst(self):
        self.assertEqual(worst(["UNKNOWN", "OK"]), "UNKNOWN")
        self.assertEqual(worst(["UNKNOWN", "WARN"]), "WARN")
        self.assertEqual(worst(["CRITICAL", "WARN"]), "CRITICAL")

    def test_record_only_health_assets(self):
        report = self.report()
        self.inputs.events.clear()
        self.spark.calls.clear()
        with patch("builtins.open", mock_open()) as files:
            h.record(self.spark, report)
        self.assertEqual(self.inputs.events, ["isolated", "operational_health"])
        [(sql, args)] = self.spark.calls
        self.assertTrue(sql.startswith("INSERT INTO joblens.test.metadata_operational_health ("))
        self.assertEqual(sql.count("joblens."), 1)
        self.assertEqual(json.loads(args["payload"]), report)
        first, latest = files.call_args_list
        self.assertRegex(first.args[0], "^" + VOLUME + r"/[0-9a-f]{32}\.json$")
        self.assertEqual(latest.args, (LATEST, "w"))
        self.assertEqual([c.args[0] for c in files().write.call_args_list], [args["payload"]] * 2)

    def test_record_failure_propagates(self):
        report = self.report()
        with patch("builtins.open", side_effect=PermissionError), self.assertRaises(PermissionError):
            h.record(self.spark, report)

    def test_every_read_denied_is_unknown_without_retries(self):
        for key in self.t:
            self.t[key] = PermissionError("private")
        report = self.report()
        self.assertEqual({c["status"] for c in report["checks"]}, {"UNKNOWN"})
        self.assertNotIn("private", json.dumps(report))
        reads = self.inputs.events[1:]
        self.assertEqual(len(reads), len(set(reads)))

    def test_isolation_failure_precedes_access(self):
        with patch.object(self.inputs, "isolated", side_effect=ValueError):
            with self.assertRaises(ValueError):
                self.report()
            with self.assertRaises(ValueError):
                h.record(self.spark, {})
        self.assertEqual(self.spark.calls, [])

    def test_review_without_note_is_not_evidence(self):
        self.change("pipeline_runs", status="FAILED", role_id="data_engineer",
                    error_code="critical_dq_failure", run_id="old")
        self.change("orchestration_guard", reviews_json='{"old":null}')
        self.check("H05", "UNKNOWN")

    def test_report_to_checker_round_trip(self):
        from io import BytesIO
        from types import SimpleNamespace
        from tools.ops_status import health_checks
        self.change("publication_registry", expiry_us=us(1))
        raw = json.dumps(self.report()).encode()
        files = SimpleNamespace(download=lambda path: SimpleNamespace(contents=BytesIO(raw)))
        findings = []
        health_checks(files, NOW, lambda level, text: findings.append((level, text)))
        self.assertEqual([level for level, _ in findings], ["WARN", "WARN"])
        self.assertIn("H08 WARN", findings[0][1])
