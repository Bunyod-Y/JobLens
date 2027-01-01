"""Tests for the reproducible Phase 9 runtime campaign driver."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from data_platform.config import settings
from data_platform.publishing.errors import StorageError, UnsettledWrite
from data_platform.shared import metadata_reader
from tests.publishing_runtime import probes
from tests.runtime_campaign import driver


def _init_clean_repo(root: Path) -> str:
    subprocess.check_call(["git", "-C", str(root), "init", "-q"])
    subprocess.check_call(["git", "-C", str(root), "config", "user.name", "Test User"])
    subprocess.check_call(["git", "-C", str(root), "config", "user.email", "test@example.invalid"])
    (root / "README.md").write_text("clean\n", encoding="utf-8")
    subprocess.check_call(["git", "-C", str(root), "add", "README.md"])
    subprocess.check_call(["git", "-C", str(root), "commit", "-q", "-m", "init"])
    return subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()


class FakeClock:
    def __init__(self):
        self.t = datetime(2026, 12, 31, 18, 0, 0, tzinfo=timezone.utc)
        self.mono = 100.0

    def now(self):
        self.t += timedelta(seconds=1)
        return self.t

    def monotonic(self):
        self.mono += 1.0
        return self.mono


class DriverCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name) / "repo"
        self.root.mkdir()
        self.receipts = Path(self.tmp.name) / "receipts"
        self.commit = _init_clean_repo(self.root)
        self.campaign_id = probes.allocate()
        self.config = driver.CampaignConfig(
            campaign_id=self.campaign_id,
            receipts_dir=self.receipts,
            target_schema="joblens.test",
            profile="DEFAULT",
            approval_text=driver.approval_phrase(self.campaign_id),
            repo_root=self.root,
        )
        self.clock = FakeClock()

    def _ok_handlers(self, calls=None):
        def make(name):
            def run(spec):
                if calls is not None:
                    calls.append(name)
                return {"summary": {"step": name, "ok": True}, "not_checked": []}
            return run
        return {spec.name: make(spec.name) for spec in driver.STEPS}


class FullCampaignAndResume(DriverCase):
    def test_all_steps_pass_and_write_immutable_receipts(self):
        calls = []
        report = driver.run_campaign(
            self.config, self._ok_handlers(calls), clock=self.clock.now, timer=self.clock.monotonic
        )
        self.assertEqual(report.status, "PASS")
        self.assertEqual(report.commit, self.commit)
        self.assertEqual(len(report.executed_steps), 16)
        self.assertEqual(report.skipped_steps, ())
        self.assertIsNone(report.stopped_at)
        self.assertEqual(len(calls), 16)
        for path in report.receipt_paths:
            data = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(data["campaign_id"], self.campaign_id)
            self.assertEqual(data["commit"], self.commit)
            self.assertEqual(data["result"], "PASS")
            self.assertEqual(set(data["script_digests"]), {*probes.REVIEWED, *probes.OPTIONAL_REVIEWED})
            self.assertTrue(data["started_at_utc"].endswith("Z"))
            self.assertTrue(data["ended_at_utc"].endswith("Z"))
            self.assertGreater(data["max_duration_seconds"], 0)
            self.assertTrue(data["leaves_behind"])

    def test_failed_step_writes_safe_receipt_and_stops(self):
        calls = []
        handlers = self._ok_handlers(calls)

        def boom(spec):
            calls.append(spec.name)
            raise RuntimeError("secret-parameter-value@example.com dapi1234567890abcdef")

        handlers["probes_compatibility"] = boom
        report = driver.run_campaign(
            self.config, handlers, clock=self.clock.now, timer=self.clock.monotonic
        )
        self.assertEqual(report.status, "FAIL")
        self.assertEqual(report.stopped_at, "probes_compatibility")
        self.assertEqual(calls, ["preflight", "apply_scripts", "probes_provision", "probes_compatibility"])
        failed_receipt = driver.receipt_path(self.receipts, self.campaign_id, driver.STEPS[3])
        text = failed_receipt.read_text(encoding="utf-8")
        data = json.loads(text)
        self.assertEqual(data["result"], "FAIL")
        self.assertEqual(data["error_code"], "RuntimeError")
        self.assertNotIn("secret-parameter-value", text)
        self.assertNotIn("dapi", text)

        # Resume must refuse to continue or overwrite the failed receipt.
        with self.assertRaises(driver.CampaignHalted):
            driver.run_campaign(self.config, self._ok_handlers(), clock=self.clock.now, timer=self.clock.monotonic)
        self.assertEqual(failed_receipt.read_text(encoding="utf-8"), text)

    def test_unlisted_delta_conflict_blocks_campaign(self):
        handlers = self._ok_handlers()
        handlers["probes_contention"] = lambda spec: {
            "summary": {"races_run": 1},
            "unlisted_conflicts": ["DELTA_UNEXPECTED_CONDITION"],
        }
        report = driver.run_campaign(
            self.config, handlers, clock=self.clock.now, timer=self.clock.monotonic
        )
        self.assertEqual(report.status, "BLOCKED")
        self.assertEqual(report.stopped_at, "probes_contention")
        data = json.loads(driver.receipt_path(self.receipts, self.campaign_id, driver.STEPS[4]).read_text())
        self.assertEqual(data["error_code"], "UNLISTED_DELTA_CONFLICT")
        self.assertEqual(data["unlisted_conflicts"], ["DELTA_UNEXPECTED_CONDITION"])

    def test_resumed_campaign_skips_completed_pass_prefix_without_overwriting(self):
        first_calls = []
        # Stop after step 3 via KeyboardInterrupt? Instead run a subset first using custom steps=driver.STEPS[:3].
        first = driver.run_campaign(
            self.config, self._ok_handlers(first_calls),
            clock=self.clock.now, timer=self.clock.monotonic, steps=driver.STEPS[:3],
        )
        self.assertEqual(first.status, "PASS")
        self.assertEqual(first_calls, ["preflight", "apply_scripts", "probes_provision"])
        snapshot_before = {p: p.read_text(encoding="utf-8") for p in first.receipt_paths}

        second_calls = []
        resumed = driver.run_campaign(
            self.config, self._ok_handlers(second_calls),
            clock=self.clock.now, timer=self.clock.monotonic,
        )
        self.assertEqual(resumed.status, "PASS")
        self.assertEqual(resumed.skipped_steps, ("preflight", "apply_scripts", "probes_provision"))
        self.assertEqual(len(second_calls), 13)
        self.assertNotIn("preflight", second_calls)
        for p, old_text in snapshot_before.items():
            self.assertEqual(p.read_text(encoding="utf-8"), old_text)

    def test_receipt_gap_is_refused(self):
        driver.run_campaign(
            self.config, self._ok_handlers(),
            clock=self.clock.now, timer=self.clock.monotonic, steps=(driver.STEPS[0],),
        )
        # Drop a step-3 receipt leaving a gap at step 2
        gap_path = driver.receipt_path(self.receipts, self.campaign_id, driver.STEPS[2])
        gap_path.write_text(json.dumps({
            "campaign_id": self.campaign_id, "step_name": driver.STEPS[2].name,
            "commit": self.commit, "result": "PASS",
        }), encoding="utf-8")
        with self.assertRaisesRegex(driver.CampaignHalted, "gap"):
            driver.run_campaign(self.config, self._ok_handlers(), clock=self.clock.now, timer=self.clock.monotonic)

    def test_step_exceeding_max_duration_fails(self):
        class SlowClock(FakeClock):
            def __init__(self):
                super().__init__()
                self.n = 0

            def monotonic(self):
                self.n += 1
                return 0.0 if self.n == 1 else 99999.0

        report = driver.run_campaign(
            self.config, self._ok_handlers(), clock=self.clock.now, timer=SlowClock().monotonic
        )
        self.assertEqual(report.status, "FAIL")
        self.assertEqual(report.stopped_at, "preflight")
        data = json.loads(report.receipt_paths[0].read_text())
        self.assertEqual(data["error_code"], "STEP_TIMEOUT_EXCEEDED")


class RefusedStartsAndPrivacy(DriverCase):
    def test_uncommitted_files_refused(self):
        (self.root / "dirty.txt").write_text("x", encoding="utf-8")
        with self.assertRaisesRegex(driver.CampaignRefused, "uncommitted"):
            driver.run_campaign(self.config, self._ok_handlers())

    def test_wrong_schema_refused(self):
        for schema in ("joblens.gold", "joblens.metadata", "joblens.prod", ""):
            cfg = driver.CampaignConfig(**{**self.config.__dict__, "target_schema": schema})
            with self.subTest(schema=schema), self.assertRaisesRegex(driver.CampaignRefused, "joblens.test"):
                driver.validate_start(cfg)

    def test_open_safety_switches_refused(self):
        for copy in (settings, metadata_reader._settings):
            for name, bad_value in (
                ("ENVIRONMENT", "production"),
                ("ALLOW_PUBLICATION", True),
                ("ALLOW_EXTERNAL_CALLS", True),
                ("ALLOW_PUBLIC_METRICS", True),
                ("APPROVED_TEST_CALLS_REMAINING", 1),
            ):
                with self.subTest(name=name, bad_value=bad_value), mock.patch.object(copy, name, bad_value):
                    with self.assertRaises(driver.CampaignRefused):
                        driver.validate_start(self.config)

    def test_missing_approval_or_profile_refused(self):
        for field, bad_val in (
            ("approval_text", ""),
            ("approval_text", "APPROVE_PHASE_9_TEST_ONLY:wrong"),
            ("profile", ""),
            ("profile", "bad profile"),
            ("campaign_id", "not-a-hex-id"),
        ):
            cfg = driver.CampaignConfig(**{**self.config.__dict__, field: bad_val})
            with self.subTest(field=field, bad_val=bad_val), self.assertRaises(driver.CampaignRefused):
                driver.validate_start(cfg)

    def test_tampered_script_digest_refused(self):
        with mock.patch.dict(probes.REVIEWED, {"19_publication_test.sql": "f" * 64}):
            with self.assertRaises(ValueError):
                driver.validate_start(self.config)

    def test_forbidden_receipt_fields_and_values_rejected(self):
        for bad_summary in (
            {"evidence_reference": "ev-1"},
            {"token": "abc"},
            {"alert_email": "ops"},
            {"note": "contact ops@example.com"},
            {"url": "https://example.invalid/data"},
            {"pat": "dapi0123456789abcdef0123"},
            {"description": "raw job text"},
        ):
            handlers = self._ok_handlers()
            handlers["preflight"] = mock.Mock(return_value={"summary": bad_summary})
            config = replace(self.config, receipts_dir=self.receipts / next(iter(bad_summary)))
            with self.subTest(bad_summary=bad_summary):
                with self.assertRaises(driver.CampaignRefused):
                    driver.check_receipt_safe(bad_summary)
                report = driver.run_campaign(config, handlers, clock=self.clock.now, timer=self.clock.monotonic)
                self.assertEqual((report.status, report.stopped_at), ("FAIL", "preflight"))
                text = report.receipt_paths[0].read_text(encoding="utf-8")
                self.assertEqual((json.loads(text)["error_code"], json.loads(text)["summary"]), ("RECEIPT_REFUSED", {}))
                self.assertNotIn(str(next(iter(bad_summary.values()))), text)
                with self.assertRaises(driver.CampaignHalted):  # it is not run a second time
                    driver.run_campaign(config, handlers, clock=self.clock.now, timer=self.clock.monotonic)
                handlers["preflight"].assert_called_once()

    def test_a_failed_receipt_names_class_and_place_but_no_message(self):
        def direct(spec):
            probes.require(False, "private@example.com is wrong")

        def wrapped(spec):
            cause = StorageError("secret")
            cause.detail = "delta.connect.exceptions.ConcurrentAppendException"
            failure = UnsettledWrite("secret")
            failure.summary = {"races": 4}
            raise failure from cause

        def strange(spec):
            failure = RuntimeError("secret")
            failure.detail = "private@example.com"
            raise failure
        for step, kind, summary in ((direct, "builtins.ValueError", {}), (strange, "builtins.RuntimeError", {}),
                                    (wrapped, "delta.connect.exceptions.ConcurrentAppendException", {"races": 4})):
            config = replace(self.config, receipts_dir=self.receipts / step.__name__)
            report = driver.run_campaign(config, {**self._ok_handlers(), "preflight": step},
                                         clock=self.clock.now, timer=self.clock.monotonic)
            text = report.receipt_paths[0].read_text(encoding="utf-8")
            data = json.loads(text)
            self.assertEqual((report.status, data["failure"]["type"], data["summary"]), ("FAIL", kind, summary))
            self.assertRegex(data["failure"]["place"], r"^tests/runtime_campaign/test_driver\.py:\d+$")
            self.assertNotIn("secret", text)
            self.assertNotIn("private", text)

    def test_a_pause_writes_no_receipt_and_the_step_is_repeated(self):
        handlers, ready = self._ok_handlers(), []

        def step(spec):
            if not ready:
                raise driver.StepPaused("not yet")
            return {"summary": {}}
        handlers["apply_scripts"] = step
        report = driver.run_campaign(self.config, handlers, clock=self.clock.now, timer=self.clock.monotonic)
        self.assertEqual((report.status, report.stopped_at, report.executed_steps),
                         ("PAUSED", "apply_scripts", ("preflight",)))
        ready.append(True)
        report = driver.run_campaign(self.config, handlers, clock=self.clock.now, timer=self.clock.monotonic)
        self.assertEqual((report.status, report.skipped_steps), ("PASS", ("preflight",)))

    def test_stored_state_is_made_once_and_belongs_to_one_commit(self):
        make = mock.Mock(side_effect=[{"job_run": "5"}, {"job_run": "6"}])
        for _ in range(2):
            self.assertEqual(driver.remember(self.config, "a" * 40, "one_run", make), {"job_run": "5"})
        make.assert_called_once()
        with self.assertRaises(driver.CampaignHalted):
            driver.remember(self.config, "b" * 40, "one_run", make)
        path = next(self.receipts.glob("*_state_one_run.json"))
        path.write_text(path.read_text()[:-9])
        with self.assertRaises(driver.CampaignHalted):
            driver.remember(self.config, "a" * 40, "one_run", make)
        with self.assertRaises(driver.CampaignRefused):
            driver.remember(self.config, "a" * 40, "bad", lambda: {"token": "x"})

    def test_exclusive_write_never_overwrites(self):
        path = self.receipts / "existing.json"
        driver._write_receipt_exclusive(path, {"ok": True})
        with self.assertRaisesRegex(driver.CampaignRefused, "overwrite"):
            driver._write_receipt_exclusive(path, {"ok": False})
        self.assertEqual(json.loads(path.read_text()), {"ok": True})


if __name__ == "__main__":
    unittest.main()
