"""The sign-in must outlast its first token, and an unanswered question must not end a campaign."""
import base64
from datetime import datetime, timedelta, timezone
import json
import sys
import types
from types import SimpleNamespace as NS
import unittest
from unittest import mock

from tests.runtime_campaign import driver, platform as real, signin, steps
from tests.runtime_campaign.test_steps import CampaignCase

NOW = 1_798_750_000


def token(exp=NOW + 3600, expiry=None):
    return NS(expiry=expiry or datetime.fromtimestamp(NOW + 3600, timezone.utc), jwt_claims=lambda: {"exp": exp})


def config(value, kind="databricks-cli"):
    return NS(auth_type=kind, oauth_token=lambda: value)


def sdk(**attributes):
    """The few names of the Databricks SDK that are needed here."""
    provider = types.ModuleType("databricks.sdk.credentials_provider")
    for name, value in attributes.items():
        setattr(provider, name, value)
    package = types.ModuleType("databricks.sdk")
    package.credentials_provider = provider
    return {"databricks": types.ModuleType("databricks"), "databricks.sdk": package,
            "databricks.sdk.credentials_provider": provider}


class Expiry(unittest.TestCase):
    def test_the_offset_is_kept_in_every_form(self):
        instant = datetime(2026, 12, 31, 22, 44, 39, tzinfo=timezone.utc)
        for value in ("2027-01-01T03:44:39.7481968+05:00", "2027-01-01T03:44:39+05:00", "2026-12-31T22:44:39Z",
                      "2026-12-31T22:44:39.7481968Z", " 2026-12-31T17:14:39-05:30\n"):
            with self.subTest(value=value):
                self.assertEqual(signin.parse_expiry(value).replace(microsecond=0), instant)
        self.assertEqual(signin.parse_expiry("2027-01-01 03:44:39"), datetime(2027, 1, 1, 3, 44, 39))  # local, as before
        with self.assertRaises(ValueError):
            signin.parse_expiry("soon")

    def test_the_sdk_function_is_replaced_or_the_start_is_refused(self):
        class CliTokenSource:
            @staticmethod
            def _parse_expiry(expiry):
                return datetime.strptime(expiry[:19], "%Y-%m-%dT%H:%M:%S")

        class Azure(CliTokenSource):
            pass
        with mock.patch.dict(sys.modules, sdk(CliTokenSource=CliTokenSource)):
            signin.keep_offsets()
            self.assertEqual(Azure()._parse_expiry("2027-01-01T03:44:39.7+05:00").utcoffset(), timedelta(hours=5))
        for attributes in ({}, {"CliTokenSource": type("Other", (), {})}):
            with mock.patch.dict(sys.modules, sdk(**attributes)), self.assertRaises(driver.CampaignRefused):
                signin.keep_offsets()

    def test_a_start_with_a_misread_or_unknown_expiry_is_refused(self):
        for minutes in (0, 1, -1, 9, -9):  # a wrong clock of this computer is no wrong time zone
            signin.check(config(token(expiry=datetime.fromtimestamp(NOW + 3600 + minutes * 60, timezone.utc))))
        for minutes in (300, -300, 30, 15, -15):
            with self.subTest(minutes=minutes), self.assertRaisesRegex(driver.CampaignRefused, f"by {minutes} minutes"):
                signin.check(config(token(expiry=datetime.fromtimestamp(NOW + 3600 + minutes * 60, timezone.utc))))
        for broken in (NS(expiry=None, jwt_claims=lambda: {"exp": NOW}), NS(expiry=datetime.now(), jwt_claims=dict),
                       token(exp="soon")):
            with self.assertRaisesRegex(driver.CampaignRefused, "cannot be checked"):
                signin.check(config(broken))
        self.assertIsNone(signin.check(config(None, "pat")))

    def test_the_platform_checks_the_sign_in_before_anything_else(self):
        order, client = [], NS(config="settings")
        modules = sdk()
        modules["databricks.sdk"].WorkspaceClient = lambda profile: order.append(profile) or client
        with mock.patch.dict(sys.modules, modules), mock.patch.object(signin, "keep_offsets", lambda: order.append("offsets")), \
                mock.patch.object(signin, "check", lambda settings: order.append(settings)):
            self.assertIs(real.DatabricksPlatform("chosen")._client, client)
        self.assertEqual(order, ["offsets", "chosen", "settings"])


class LongCampaign(unittest.TestCase):
    """Six hours with the real SDK and the real sign-in of Databricks Connect, without a connection."""

    def hours(self, corrected):
        try:
            from databricks.connect.auth import UnifiedAuthMetadata
            from databricks.sdk import credentials_provider as provider, oauth
        except ImportError:
            self.skipTest("databricks-connect is not installed in this environment")
        clock = [float(NOW)]

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls.fromtimestamp(clock[0], tz)

        def part(body):
            return base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=")

        def cli(command, **_):  # tokens of 60 minutes, expiry written in a zone that is not ours
            end = clock[0] + 3600
            text = datetime.fromtimestamp(end, timezone(timedelta(hours=5))).strftime("%Y-%m-%dT%H:%M:%S.7481968+05:00")
            return NS(stdout=json.dumps({"access_token": f"{part({})}.{part({'exp': int(end)})}.x", "token_type": "Bearer",
                                         "expiry": text}).encode(), stderr=b"")

        def local_is_utc(expiry):  # what the SDK does in a process with TZ=UTC0
            return datetime.strptime(expiry[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        original = provider.CliTokenSource.__dict__["_parse_expiry"]
        self.addCleanup(setattr, provider.CliTokenSource, "_parse_expiry", original)
        provider.CliTokenSource._parse_expiry = staticmethod(local_is_utc)
        if corrected:
            signin.keep_offsets()
        with mock.patch.object(oauth, "datetime", Clock), mock.patch.object(provider, "_run_subprocess", cli):
            source = provider.CliTokenSource(cmd=["x"], token_type_field="token_type", access_token_field="access_token",
                                             expiry_field="expiry", disable_async=True)
            connect = UnifiedAuthMetadata(NS(authenticate=lambda: {"Authorization": source.token().access_token}))
            refused = []
            while clock[0] < NOW + 6 * 3600:
                answer = []
                connect(None, lambda metadata, failure: answer.append(metadata))
                body = dict(answer[0])["authorization"].split(".")[1]
                if json.loads(base64.urlsafe_b64decode(body + "=="))["exp"] <= clock[0]:
                    refused.append((clock[0] - NOW) / 60)
                clock[0] += 60
        return refused

    def test_no_call_uses_an_expired_token(self):
        self.assertEqual(self.hours(corrected=True), [])

    def test_without_the_correction_the_first_refusal_comes_after_an_hour(self):
        self.assertEqual(self.hours(corrected=False)[0], 60)


class NoAnswer(CampaignCase):
    def failure(self, name):
        base = type("DatabricksError", (IOError,), {})
        return base("a private message") if name == "DatabricksError" else type(name, (base,), {})("a private message")

    def databricks(self, **jobs):
        found = real.DatabricksPlatform("TEST", NS(jobs=NS(list=lambda name: [NS(job_id=5)], **jobs)))
        self.pauses = []
        found.pause = self.pauses.append
        return found

    def job_run(self, state="TERMINATED", result="SUCCESS", repairs=()):
        return NS(job_id=5, tasks=[], start_time=1, end_time=2, repair_history=list(repairs),
                  state=NS(life_cycle_state=state, result_state=result))

    def test_no_answer_classes(self):
        self.assertEqual(real.NO_ANSWER, {
            "PermissionDenied", "Unauthenticated", "TooManyRequests",
            "InternalError", "TemporarilyUnavailable", "DeadlineExceeded",
        })
        ask = self.databricks()._ask
        with self.assertRaises(driver.StepPaused):
            ask(mock.Mock(side_effect=self.failure("DatabricksError")))
        missing = self.failure("NotFound")
        with self.assertRaises(type(missing)) as caught:
            ask(mock.Mock(side_effect=missing))
        self.assertIs(caught.exception, missing)

    def test_unanswered_reads_pause(self):
        def pages(**kwargs):
            # The SDK sends the request only when the iterator is consumed.
            yield from request(**kwargs)

        request = mock.Mock(side_effect=self.failure("TemporarilyUnavailable"))
        found = self.databricks()
        found._client.jobs.list = pages
        with self.subTest(call="list"), self.assertRaises(driver.StepPaused):
            found._id()

        found = self.databricks(get=lambda job_id: NS(settings=NS()), list_runs=pages,
                                get_run=lambda **kwargs: self.job_run())
        with self.subTest(call="list_runs"), self.assertRaises(driver.StepPaused):
            found.job()

        found._client.files = NS(download=lambda path: NS(contents=NS(read=request)))
        with self.subTest(call="read"), self.assertRaises(driver.StepPaused):
            found.latest_health()

        found._client.query_history = NS(list=request)
        sql = NS(QueryFilter=NS, TimeRange=NS)
        with mock.patch.dict(sys.modules, {"databricks.sdk.service.sql": sql}), \
                self.subTest(call="query_history"), self.assertRaises(driver.StepPaused):
            found.statements("3")

    def test_only_missing_answers_pause(self):
        ask = self.databricks()._ask
        silent = [self.failure(name) for name in (*real.NO_ANSWER, "DatabricksError")]  # the bare class: for example 502
        silent += [TimeoutError(), ConnectionResetError(), OSError()]
        silent.append(type("ResourceExhausted", (type(self.failure("TooManyRequests")),), {})())
        for failure in silent:
            with self.subTest(failure=type(failure).__name__), self.assertRaises(driver.StepPaused) as caught:
                ask(mock.Mock(side_effect=failure))
            self.assertNotIn("private", str(caught.exception))
        for failure in (self.failure("NotFound"), self.failure("BadRequest"), self.failure("ResourceConflict"), ValueError("x"),
                        RuntimeError("x")):
            with self.subTest(failure=type(failure).__name__), self.assertRaises(type(failure)):
                ask(mock.Mock(side_effect=failure), 5)
        self.assertEqual(self.pauses, [])

    def test_a_job_run_is_asked_about_again_for_ten_minutes(self):
        answers = [self.failure("InternalError"), self.failure("DatabricksError"), TimeoutError(), self.job_run()]
        found = self.databricks(get_run=mock.Mock(side_effect=answers))
        self.assertEqual(found.wait("3")["result"], "SUCCESS")
        self.assertEqual(self.pauses, [real.POLL_SECONDS] * 3)
        found = self.databricks(get_run=mock.Mock(side_effect=self.failure("PermissionDenied")))
        with self.assertRaises(driver.StepPaused):
            found.wait_for_task("3", "transform_silver")
        self.assertEqual(sum(self.pauses), 600)

    def test_a_repair_with_a_lost_answer_is_not_a_failure(self):
        repair = NS(id=1, type="REPAIR")
        for after, accepted in (([repair], True), ([], False)):
            refused = self.failure("InvalidParameterValue")
            found = self.databricks(get_run=mock.Mock(side_effect=[self.job_run(), self.job_run(repairs=after)]),
                                    repair_run=mock.Mock(side_effect=refused))
            with self.subTest(accepted=accepted):
                if accepted:
                    found.repair("3")
                else:
                    with self.assertRaises(type(refused)):
                        found.repair("3")
                found._client.jobs.repair_run.assert_called_once()

    def test_a_session_that_cannot_be_opened_pauses(self):
        class Builder:
            def __getattr__(self, name):
                return lambda *_: self

            def create(self):
                raise ValueError("cannot get access token: private")
        found = self.databricks()
        with mock.patch.dict(sys.modules, {"databricks": types.ModuleType("databricks"),
                                           "databricks.connect": NS(DatabricksSession=NS(builder=Builder()))}):
            with self.assertRaises(driver.StepPaused) as caught:
                found.spark()
            self.assertFalse(found.reachable())
        self.assertNotIn("private", str(caught.exception))
        stop = mock.Mock()
        found._sessions = [NS(sql=mock.Mock(side_effect=RuntimeError("SESSION_CLOSED")), stop=stop)]
        self.assertFalse(found.reachable())
        self.assertEqual((found._sessions, stop.call_count), ([], 1))
        found._sessions = [NS(sql=lambda text: NS(collect=list))]
        self.assertTrue(found.reachable())

    def test_the_status_checker_does_not_judge_without_an_answer(self):
        found = self.databricks(get=mock.Mock(side_effect=self.failure("TemporarilyUnavailable")))
        with self.assertRaises(driver.StepPaused):
            found.status()

    def test_status_pauses_without_health(self):
        settings = NS(tasks=[], schedule=NS(pause_status="PAUSED"))
        found = self.databricks(get=lambda job_id: NS(settings=settings), list_runs=lambda **kwargs: [])
        download = mock.Mock(side_effect=self.failure("TemporarilyUnavailable"))
        found._client.files = NS(download=download)
        with mock.patch.object(real.ops_status, "inspect_status"), self.assertRaises(driver.StepPaused):
            found.status()
        download.assert_called_once()

    def test_non_repeatable_steps(self):
        self.assertCountEqual(steps.NOT_REPEATABLE, [
            "probes_provision", "probes_compatibility", "probes_contention",
        ])

    def test_a_lost_spark_session_pauses_every_step_that_can_be_repeated(self):
        for name in [spec.name for spec in driver.STEPS]:
            for reachable, failure, paused in ((False, ValueError("x"), True), (True, ValueError("x"), False),
                                               (False, driver.StepBlocked("PRODUCTION_CHANGED"), False),
                                               (False, driver.StepBlocked("INTEGRATION_SCRIPT_FAILED"), True),
                                               (True, driver.StepBlocked("INTEGRATION_SCRIPT_FAILED"), False)):
                paused = paused and name not in steps.NOT_REPEATABLE
                campaign = steps.Steps(self.platform, self.config, "a" * 40)
                self.platform.answers = reachable
                setattr(campaign, name, mock.Mock(side_effect=failure))
                with self.subTest(step=name, reachable=reachable, failure=str(failure)), \
                        self.assertRaises(driver.StepPaused if paused else type(failure)):
                    campaign.handlers()[name](None)

    def test_an_outage_in_the_last_step_can_be_repeated(self):
        self.replace(steps, "production_state", mock.Mock(side_effect=[
            [{"target": name} for name in steps.PRODUCTION], ValueError("cannot be inspected"),
            [{"target": name} for name in steps.PRODUCTION]]))
        self.assertEqual(self.run_campaign(stop_after="status_checker").status, "PASS")
        self.platform.answers = False
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at), ("PAUSED", "compare_phase_8"))
        self.assertEqual(self.run_campaign().status, "PASS")

    def test_every_call_of_the_platform_goes_through_it(self):
        source = open(real.__file__, encoding="utf-8").read()
        for line in source.splitlines():
            if "self._client." in line and "filter_by" not in line:
                self.assertIn("_ask(lambda", line)
        self.assertEqual(source.count("inspect_status(self._client"), 1)  # it reports a missing answer itself

    def test_a_refused_status_request_does_not_end_the_campaign(self):
        """Campaign 996c5c24: the takeover ran on and succeeded, only its observer was refused."""
        wait, calls = self.platform.wait, []

        def refused_once(run_id):
            calls.append(run_id)
            if len(calls) == 3:
                self.platform.finish(run_id)
                self.databricks()._ask(mock.Mock(side_effect=self.failure("PermissionDenied")))
            return wait(run_id)
        self.platform.wait = refused_once
        report = self.run_campaign()
        self.assertEqual((report.status, report.stopped_at), ("PAUSED", "cancelled_takeover"))
        self.assertFalse(list(self.receipts.glob("*_09_*")))
        self.assertEqual(self.run_campaign().status, "PASS")
        self.assertEqual(self.platform.started, ["one", "conflict", "cancelled", "takeover"])


if __name__ == "__main__":
    unittest.main()
