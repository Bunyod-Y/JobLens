from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools import run_profile


def query(task, start, end):
    return {"query_source": {"job_info": {"job_task_run_id": str(task)}},
            "query_start_time_ms": start, "query_end_time_ms": end, "duration": end - start,
            "metrics": {"read_bytes": 15, "task_total_time_ms": 2},
            "query_text": "sensitive statement", "user_name": "private", "address": "private"}


class Profile(unittest.TestCase):
    def setUp(self):
        self.run = {"tasks": [
            {"task_key": "build_gold", "attempt_number": 1, "run_id": 2, "start_time": 40},
            {"task_key": "build_gold", "run_id": 1, "start_time": 1,
             "setup_duration": 3, "execution_duration": 26}], "creator_user_name": "private"}
        self.history = [query(1, 10, 20), query(1, 8, 15), query(1, 12, 14),
                        query(1, 22, 26), query(3, 99, 100), {}]

    def test_overlaps_attempts_and_unattributed(self):
        result = run_profile.profile(self.run, self.history)
        self.assertEqual(result["unattributed_statements"], 2)
        first, second = result["tasks"]
        self.assertEqual(first, dict(task="build_gold", attempt=0, startup_ms=3, run_ms=26,
                                     statements=4, waiting_ms=16, statement_ms=23,
                                     processing_ms=8, bytes_read=60))
        self.assertEqual((second["attempt"], second["statements"]), (1, 0))

    def test_missing_metrics_and_fallback_interval(self):
        q = query(1, 1, 6)
        del q["metrics"], q["query_end_time_ms"]
        row = run_profile.profile(self.run, {"res": [q]})["tasks"][0]
        self.assertEqual(row["waiting_ms"], 5)
        self.assertIsNone(row["processing_ms"])
        self.assertIsNone(row["bytes_read"])

    def test_offline_cli_excludes_raw_fields_even_on_error(self):
        with TemporaryDirectory() as folder:
            run = Path(folder) / "run.json"
            history = Path(folder) / "history.json"
            run.write_text(json.dumps(self.run), encoding="utf-8")
            history.write_text(json.dumps(self.history), encoding="utf-8")
            out = StringIO()
            with redirect_stdout(out):
                run_profile.main([str(run), str(history)])
            self.assertEqual(json.loads(out.getvalue()), run_profile.profile(self.run, self.history))
            self.assertNotIn("private", out.getvalue())
            self.assertNotIn("sensitive", out.getvalue())
            history.write_text("private", encoding="utf-8")
            err = StringIO()
            with redirect_stderr(err), self.assertRaises(SystemExit):
                run_profile.main([str(run), str(history)])
            self.assertNotIn("private", err.getvalue())
