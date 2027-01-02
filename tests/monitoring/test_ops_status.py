from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime, timedelta, timezone
from io import BytesIO, StringIO
import json
from types import SimpleNamespace as Row
import unittest
from unittest.mock import patch

from tools import ops_status as ops
from data_platform.monitoring import LATEST, iso

NOW = datetime(2026, 12, 31, tzinfo=timezone.utc)


def run(age, trigger='PERIODIC'):
    return Row(trigger=trigger, start_time=int((NOW - timedelta(hours=age)).timestamp() * 1000))


class Restricted:
    def __getattr__(self, name):
        # A forbidden access cannot be swallowed by ordinary SDK error handling.
        raise Forbidden(name)


class Forbidden(BaseException):
    pass


class Jobs(Restricted):
    def __init__(self):
        self.matches = [Row(job_id=17)]
        self.settings = Row(schedule=Row(pause_status="UNPAUSED", timezone_id="Asia/Tashkent",
                                        quartz_cron_expression="0 0 4 * * ?"),
                            email_notifications=Row(on_failure=["private"]))
        self.last = [Row(state=Row(result_state="SUCCESS"))]
        self.latest = [run(1)]
        self.active = []

    def list(self, *, name):
        assert name == "joblens-nightly-snapshot"
        return iter(self.matches)

    def get(self, *, job_id):
        assert job_id == 17
        return Row(settings=self.settings)

    def list_runs(self, *, job_id, limit=None, active_only=False, completed_only=False, start_time_from=None):
        assert limit is None or limit <= 25
        if start_time_from is not None:
            assert job_id == 17
            return (item for item in self.latest if item.start_time >= start_time_from)
        assert job_id == 17
        return iter(self.active if active_only else self.last if completed_only else self.latest)


class Files(Restricted):
    def __init__(self):
        self.error = None
        self.report = dict(schema_version=1, status="OK", evaluated_at=iso(NOW),
                           checks=[dict(id=f"H{i:02}", status="OK") for i in range(1, 11)])
        self.snapshot = self.report["checks"][7]
        self.snapshot["observed"] = dict(live=True, expires_at=iso(NOW + timedelta(hours=7)))

    def download(self, path):
        assert path == LATEST
        if self.error:
            raise self.error
        return Row(contents=BytesIO(json.dumps(self.report).encode()))


class Client(Restricted):
    def __init__(self):
        self.jobs = Jobs()
        self.files = Files()


class Checker(unittest.TestCase):
    def setUp(self):
        self.client = Client()
        self.jobs = self.client.jobs
        self.files = self.client.files

    def check(self, level, paused=False):
        result, text = ops.inspect_status(self.client, NOW, paused)
        self.assertEqual(result, level, text)
        self.assertNotIn("private", text)
        return text

    def test_only_jobs_and_files(self):
        text = self.check("OK")
        self.assertIn("last SUCCESS", text)
        self.assertIn("snapshot expires", text)
        self.assertIn("schedule UNPAUSED", text)

    def test_schedule_and_alerts(self):
        self.check("CRITICAL", True)
        self.jobs.settings.schedule.pause_status = "PAUSED"
        self.jobs.latest = [run(30)]
        self.check("CRITICAL")
        self.check("OK", True)
        self.jobs.settings.email_notifications = None
        self.check("WARN", True)

    def test_blank_and_missing_alert_addresses_are_no_alert(self):
        """The campaign preflight reads the same job through the same function."""
        from tests.runtime_campaign.platform import DatabricksPlatform
        self.jobs.settings.schedule.pause_status = "PAUSED"
        self.jobs.settings.tasks = []
        secret = "someone.private"
        for addresses, usable in ((None, 0), ([], 0), ([""], 0), (["  "], 0), (["\t\n"], 0), (["\u00a0"], 0), (["\u200b\ufeff"], 0), ([None], 0),
                                  ([7], 0), (secret, 0), ([secret, " "], 0), ([secret], 1), ((secret, "b"), 2)):
            with self.subTest(addresses=addresses):
                self.jobs.settings.email_notifications = Row(on_failure=addresses)
                text = self.check("OK" if usable else "WARN", True)
                self.assertEqual("no failure alert address" in text, not usable)
                found = DatabricksPlatform("chosen", Row(jobs=self.jobs))
                found._job_id = 17
                self.assertEqual(found.job()["alerts"], usable)
                self.assertNotIn(secret, text + repr(found.job()))
        self.jobs.settings.email_notifications = None
        self.assertEqual(ops.alert_count(self.jobs.settings), 0)

    def test_late_or_missing_night(self):
        self.jobs.latest = [run(1 + 1/60)]
        self.check("OK")
        self.jobs.latest = [run(27)]
        self.check("CRITICAL")
        self.jobs.latest = []
        self.check("CRITICAL")
        self.jobs.matches = []
        self.check("UNKNOWN")
        self.jobs.matches = [Row(job_id=1), Row(job_id=2)]
        self.check("UNKNOWN")

    def test_planned_boundary_and_manual_runs(self):
        schedule = self.jobs.settings.schedule
        self.jobs.latest = [run(24, Row(value="PERIODIC"))]
        for cron, expected in [("0 31 4", "OK"), ("0 1 5", "OK"), ("0 30 4", "CRITICAL"),
                               ("1 30 4", "OK"), ("0 0 4", "CRITICAL")]:
            schedule.quartz_cron_expression = cron + " * * ?"
            self.check(expected)
        for items in ([], [run(0, "ONE_TIME")], [run(24, "ONE_TIME")], [run(1.02)]):
            self.jobs.latest = items
            self.assertIn("scheduled start missing", self.check("CRITICAL"))
        self.jobs.latest = [run(0, "ONE_TIME"), run(1)]
        self.check("OK")
        schedule.quartz_cron_expression = "0 20 4 * * ?"
        self.check("CRITICAL")

    def test_unreadable_and_paused(self):
        schedule = self.jobs.settings.schedule
        for cron in (None, "bad", "0 0 24 * * ?", "0 0 4,5 * * ?", "0 60 4 * * ?"):
            schedule.quartz_cron_expression = cron
            self.assertIn("schedule not understood", self.check("UNKNOWN"))
        schedule.quartz_cron_expression = "0 0 4 * * ?"
        schedule.timezone_id = "UTC"
        self.check("UNKNOWN")
        schedule.pause_status = "PAUSED"
        self.check("OK", True)

    def test_search_bound_and_outage(self):
        self.jobs.latest = [run(0, "ONE_TIME")] * 100
        self.check("CRITICAL")
        self.jobs.latest += [run(0, None), run(1)]
        self.assertIn("100 runs", self.check("UNKNOWN"))
        self.jobs.latest.pop(100)
        self.check("OK")
        with patch.object(Jobs, "list_runs", side_effect=TimeoutError):
            self.assertIn("Jobs unavailable", self.check("UNKNOWN"))

    def test_active_even_behind_queue_and_last_result(self):
        self.jobs.active = [run(1), run(6)]
        self.check("OK")
        self.jobs.active.append(run(6.1))
        self.check("CRITICAL")
        self.jobs.active = []
        self.jobs.last[0].state.result_state = "FAILED"
        self.assertIn("last FAILED", self.check("CRITICAL"))
        self.jobs.last = []
        self.check("UNKNOWN")

    def test_invalid_start_does_not_hide_failed_completion(self):
        self.jobs.last[0].state.result_state = "FAILED"
        invalid = [Row(), Row(start_time=None), Row(start_time=0), Row(start_time=-1),
                   Row(start_time="bad"), Row(start_time=True), run(-1),
                   Row(start_time=run(0).start_time + 1)]
        for state in ("RUNNING", "QUEUED"):
            for bad in invalid:
                with self.subTest(state=state, start=vars(bad)):
                    bad.state = Row(life_cycle_state=state)
                    self.jobs.latest = [bad] if state == "QUEUED" else [run(1)]
                    self.jobs.active = [bad]
                    with redirect_stdout(StringIO()) as output, patch.object(ops, "datetime") as clock:
                        clock.now.return_value = NOW
                        code = ops.main(["--profile", "chosen"], lambda **kw: self.client)
                    self.assertEqual(code, 2)
                    self.assertIn("CRITICAL last FAILED", output.getvalue())
                    self.assertIn("UNKNOWN", output.getvalue())

    def test_invalid_age_is_local_to_one_run(self):
        self.jobs.latest = [Row()]
        self.assertIn("last SUCCESS", self.check("UNKNOWN"))
        self.jobs.latest = [run(1)]
        self.jobs.active = [run(-1), run(7)]
        self.assertIn("active over limit", self.check("CRITICAL"))

    def test_valid_start_controls(self):
        self.jobs.latest = [run(0)]
        self.jobs.active = [run(0), run(6)]
        self.assertIn("last SUCCESS", self.check("OK"))
        self.jobs.last[0].state.result_state = "FAILED"
        self.assertIn("last FAILED", self.check("CRITICAL"))

    def test_recheck_expiry_without_compute(self):
        for remaining, level in [(6, "OK"), (5, "WARN"), (0, "CRITICAL"), (-1, "CRITICAL")]:
            self.files.snapshot["observed"]["expires_at"] = iso(NOW + timedelta(hours=remaining))
            self.check(level)
        self.files.snapshot["observed"] = dict(live=False)
        self.check("CRITICAL")

    def test_an_expired_snapshot_shows_no_negative_hours(self):
        for remaining, text in ((0, "snapshot expired 0.0h ago"), (-0.01, "snapshot expired 0.0h ago"),
                                (-1.5, "snapshot expired 1.5h ago"), (7, "snapshot expires in 7.0h")):
            with self.subTest(remaining=remaining):
                self.files.snapshot["observed"]["expires_at"] = iso(NOW + timedelta(hours=remaining))
                self.assertIn(text, self.check("CRITICAL" if remaining <= 0 else "OK"))

    def test_health_freshness_and_integrity(self):
        self.files.report["evaluated_at"] = iso(NOW - timedelta(hours=26))
        self.check("OK")
        self.files.report["evaluated_at"] = iso(NOW - timedelta(hours=27))
        self.check("WARN")
        self.files.report["evaluated_at"] = iso(NOW)
        self.files.report["status"] = self.files.report["checks"][0]["status"] = "CRITICAL"
        self.check("CRITICAL")
        self.files.report["checks"].pop()
        self.check("UNKNOWN")
        self.files.report = "private"
        self.check("UNKNOWN")

    def test_unavailable_does_not_hide_other_evidence(self):
        for error in (TimeoutError, PermissionError, FileNotFoundError):
            self.files.error = error("private")
            self.check("UNKNOWN")
            self.files.error = None
            with patch.object(Jobs, "list", side_effect=error("private")):
                self.check("UNKNOWN")
        self.files.error = TimeoutError()
        self.jobs.latest = [run(27)]
        self.check("CRITICAL")

    def test_profile_and_exit_codes(self):
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            ops.main([])
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            ops.main(["--profile", " "])

        def factory(*, profile):
            self.assertEqual(profile, "chosen")
            return self.client

        with redirect_stdout(StringIO()), patch.object(ops, "datetime") as clock:
            clock.now.return_value = NOW
            for result, exit_code in [("SUCCESS", 0), (None, 1), ("FAILED", 2)]:
                self.jobs.last[0].state.result_state = result
                self.assertEqual(ops.main(["--profile", "chosen"], factory), exit_code)
            self.jobs.last[0].state.result_state = "SUCCESS"
            self.jobs.settings.email_notifications = None
            self.assertEqual(ops.main(["--profile", "chosen"], factory), 1)
