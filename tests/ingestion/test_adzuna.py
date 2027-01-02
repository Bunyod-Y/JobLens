"""The live search of Adzuna without a network: budget, ledger, answers and replay."""
from datetime import date, datetime, timedelta, timezone
import io
import json
import sqlite3
import unittest
from types import SimpleNamespace
from unittest import mock
from urllib.error import HTTPError, URLError

from data_platform.bronze.payload_hash import payload_hash
from data_platform.ingestion import adzuna as az
from data_platform.ingestion.base_adapter import SourceRequest

NOW = datetime(2027, 1, 10, 1, 40, tzinfo=timezone.utc)
DAY = date(2027, 1, 10)
KEYS = ("fixture-id", "fixture-key")
SCOPE = SimpleNamespace(scope_id="adzuna:GB:data_engineer", role_alias="Data Engineer", lookback_days=30)


def posting(number):
    return {"id": str(number), "title": "Senior Data Engineer", "adref": "a" + str(number),
            "redirect_url": f"https://www.adzuna.co.uk/jobs/land/ad/{number}?se=x{number}&utm_medium=api"}


class Spark:
    """SQLite behind the real statement texts."""

    def __init__(self, limits=(("DAILY", 100),), enabled=True):
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        for name in ("timestamp_micros", "unix_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.db.executescript("""
            CREATE TABLE source_requests (request_id, fetch_id, source_id, scope_id, logical_date, page,
              outcome, sent_at, answered_at, http_status, reported_total, body);
            CREATE TABLE api_request_budget (source_id, budget_window, request_limit, is_enabled);
            CREATE TABLE source_config (source_id, is_enabled);
            CREATE TABLE country_config (source_id, country_code, is_enabled);
            INSERT INTO source_config VALUES ('adzuna', 1);
            INSERT INTO country_config VALUES ('adzuna', 'GB', 1);""")
        self.db.executemany("INSERT INTO api_request_budget VALUES ('adzuna', ?, ?, ?)",
                            [(*row, enabled) for row in limits])

    def sql(self, text, args=None):
        rows = [dict(row) for row in self.db.execute(text.replace("joblens.metadata.", ""), args or {})]
        for row in rows:
            if "is_enabled" in row:
                row["is_enabled"] = bool(row["is_enabled"])
        return SimpleNamespace(collect=lambda: rows)

    def rows(self):
        return [dict(row) for row in self.db.execute("SELECT * FROM source_requests ORDER BY rowid")]


class Source:
    """Scripted answers. ``faults`` maps the number of a request to a status."""

    def __init__(self, total=120, faults=(), missing=0):
        self.items = [posting(number) for number in range(total - missing)]
        self.total, self.faults, self.calls = total, dict(faults), []

    def __call__(self, page, role, days, keys):
        self.calls.append(page)
        status = self.faults.get(len(self.calls), 200)
        body = {"count": self.total, "results": self.items[(page - 1) * 50:page * 50]}
        return status, json.dumps(body).encode() if status == 200 else b""


class Case(unittest.TestCase):
    def setUp(self):
        self.denied, self.slept, self.now = set(), [], NOW
        for target, name, value in (
                (az.settings, "ENVIRONMENT", "production"), (az.settings, "ALLOW_EXTERNAL_CALLS", True),
                (az.md, "table", lambda layer, name: f"joblens.{layer}.{name}"),
                (az.permissions, "evaluate_source_permission", lambda source, right: {
                    "decision": "DENIED" if right in self.denied else "GRANTED"})):
            patch = mock.patch.object(target, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def open(self, spark, source, day=DAY, today=DAY):
        return az.adapter(spark, SCOPE, day, today, ledger=az.Ledger(spark, lambda: self.now),
                          credentials=lambda: KEYS, sender=source, sleep=self.slept.append)


class Search(Case):
    def test_every_page_is_requested_once_and_replayed_without_the_network(self):
        spark, source = Spark(), Source()
        first = self.open(spark, source)
        self.assertEqual(source.calls, [1, 2, 3])
        self.assertEqual([row["outcome"] for row in spark.rows()], ["OK"] * 3)
        again = self.open(spark, source, today=DAY + timedelta(days=9))  # a late recovery
        self.assertEqual(source.calls, [1, 2, 3])
        for adapter in (first, again):
            plan = adapter.plan_pages("GB", "Data Engineer", 30, 50)
            self.assertEqual((plan.pages, plan.total_available), (3, 120))
            found = [record for page in (1, 2, 3) for record in adapter.fetch_page(
                SourceRequest(f"r{page}", page, page, 50, 30), "GB", "Data Engineer").records]
            self.assertEqual(found, source.items)
        self.assertEqual((first.external, first.replays_stored_answers), (False, True))

    def test_nothing_is_sent_while_a_condition_is_missing(self):
        cases = {"switch": lambda: mock.patch.object(az.settings, "ALLOW_EXTERNAL_CALLS", False),
                 "environment": lambda: mock.patch.object(az.settings, "ENVIRONMENT", "test")}
        for right in az.RIGHTS:
            cases[right] = lambda right=right: mock.patch.object(self, "denied", {right})
        for name, condition in cases.items():
            source = Source()
            with self.subTest(name), condition(), self.assertRaises(az.FetchRefused):
                self.open(Spark(), source)
            self.assertEqual(source.calls, [])
        for name, spark in {"no limit": Spark(limits=()), "unknown limit": Spark((("DAILY", None),)),
                            "no daily limit": Spark((("MONTHLY", 9),)), "disabled": Spark(enabled=False),
                            "unknown window": Spark((("DAILY", 9), ("YEARLY", 9)))}.items():
            source = Source()
            with self.subTest(name), self.assertRaises(az.FetchRefused):
                self.open(spark, source)
            self.assertEqual(source.calls, [])

    def test_the_repository_keeps_production_closed(self):
        import os
        import subprocess
        import sys
        code = ("from data_platform.config import settings as s; "
                "print(s.ENVIRONMENT, s.ALLOW_EXTERNAL_CALLS, s.ALLOW_PUBLICATION, s.ALLOW_PUBLIC_METRICS)")
        found = subprocess.run([sys.executable, "-B", "-c", code], capture_output=True, text=True, check=True,
                               env={**os.environ, "JOBLENS_ENVIRONMENT": "production"}).stdout.split()
        self.assertEqual(found, ["production", "False", "False", "False"])

    def test_a_limit_is_never_exceeded(self):
        for limits, sent in (((("DAILY", 2),), 1), ((("DAILY", 50), ("MONTHLY", 2)), 1), ((("DAILY", 3),), 3)):
            source, spark = Source(), Spark(limits)
            with self.subTest(limits=limits):
                if sent == 3:
                    self.open(spark, source)
                else:  # page 1 tells the size; the rest does not fit, so it is not started
                    with self.assertRaises(az.FetchRefused):
                        self.open(spark, source)
                self.assertEqual(len(source.calls), sent)

    def test_a_request_without_a_known_outcome_counts(self):
        spark = Spark((("DAILY", 3),))

        def killed(*args):
            raise KeyboardInterrupt
        with self.assertRaises(KeyboardInterrupt):
            self.open(spark, killed)
        self.assertEqual([row["outcome"] for row in spark.rows()], ["SENT"])
        source = Source()
        with self.assertRaises(az.FetchRefused):
            self.open(spark, source)
        self.assertEqual(source.calls, [1])
        self.now += timedelta(days=1, seconds=1)  # the window moved on
        self.open(spark, Source(), day=DAY + timedelta(days=1), today=DAY + timedelta(days=1))

    def test_one_repeat_after_a_server_fault_and_none_after_a_refusal(self):
        source, spark = Source(faults={2: 503}), Spark()
        self.open(spark, source)
        self.assertEqual(source.calls, [1, 2, 2, 3])
        for status in az.REFUSED_BY_SOURCE:
            source, spark = Source(faults={1: status}), Spark()
            with self.subTest(status=status):
                with self.assertRaisesRegex(az.FetchFailed, f"^page 1: HTTP_{status}$"):
                    self.open(spark, source)
                with self.assertRaises(az.FetchRefused):  # an automatic retry of the task
                    self.open(spark, source)
                self.assertEqual(source.calls, [1])

    def test_an_incomplete_search_is_never_used(self):
        for name, source in {"empty": Source(total=0), "missing": Source(missing=10), "huge": Source(total=2001),
                             "fault": Source(faults={2: 500, 3: 0})}.items():
            spark = Spark()
            with self.subTest(name), self.assertRaises(az.FetchFailed):
                self.open(spark, source)
            self.assertIsNone(az.Ledger(spark).stored(SCOPE.scope_id, DAY.isoformat()))
        self.open(Spark(), Source(missing=2))  # the total may move a little during the search

    def test_an_old_night_is_never_searched_again(self):
        source = Source()
        with self.assertRaises(az.FetchRefused):
            self.open(Spark(), source, today=DAY + timedelta(days=2))
        self.assertEqual(source.calls, [])

    def test_the_pause_respects_the_limit_per_minute(self):
        self.open(Spark((("DAILY", 50), ("PER_MINUTE", 10))), Source())
        self.assertEqual(self.slept, [6, 6])


class Request(unittest.TestCase):
    def send(self, result):
        opener = mock.Mock()
        opener.open.side_effect = result if isinstance(result, Exception) else None
        opener.open.return_value = result
        with mock.patch.object(az, "build_opener", return_value=opener) as build:
            answer = az.send(2, "Data Engineer", 30, KEYS)
        self.assertEqual(build.call_args.args, (az._NoRedirect,))
        return answer, opener.open.call_args.args[0].full_url

    def test_the_search_names_the_uk_and_the_title(self):
        reply = mock.MagicMock(status=200)
        reply.__enter__.return_value = reply
        reply.read.return_value = b"{}"
        answer, url = self.send(reply)
        self.assertEqual(answer, (200, b"{}"))
        self.assertTrue(url.startswith("https://api.adzuna.com/v1/api/jobs/gb/search/2?"))
        self.assertIn("title_only=data+engineer&max_days_old=30&results_per_page=50", url)

    def test_failures_carry_no_address(self):
        self.assertEqual(self.send(HTTPError("https://x/?app_key=k", 429, "m", {}, io.BytesIO()))[0], (429, b""))
        self.assertEqual(self.send(URLError("https://x/?app_key=k"))[0], (0, b""))
        self.assertIsNone(az._NoRedirect().redirect_request(None, None, 302, "", {}, "https://elsewhere"))

    def test_unusable_answers(self):
        good = {"count": 1, "results": [posting(1)]}
        self.assertEqual(az.parse(200, json.dumps(good).encode(), "key-1"), (1, good["results"]))
        for body in (b"", b"<html>", b"[]", b'{"count": "1", "results": []}', b'{"count": 1, "results": [1]}',
                     json.dumps(dict(good, results=[posting(1)] * 51)).encode(),
                     json.dumps(dict(good, echo="key-1")).encode()):
            with self.subTest(body=body[:30]), self.assertRaises(az.FetchFailed):
                az.parse(200, body, "key-1")


class Hash(unittest.TestCase):
    def test_values_of_one_request_do_not_change_a_posting(self):
        before = posting(7)
        after = dict(before, adref="other", redirect_url=before["redirect_url"].replace("se=x7", "se=y"))
        self.assertEqual(payload_hash(before), payload_hash(after))
        self.assertNotEqual(payload_hash(before), payload_hash(dict(before, title="Data Engineer")))
        self.assertNotEqual(payload_hash(before), payload_hash(dict(
            before, redirect_url="https://www.adzuna.co.uk/jobs/land/ad/8")))
        other = dict(before, redirect_url="https://example.invalid/job/7?a=1")  # other sources: every byte counts
        self.assertNotEqual(payload_hash(other), payload_hash(dict(other, adref="other")))


class Accounting(unittest.TestCase):
    def test_replayed_answers_are_not_charged_a_second_time(self):
        from data_platform.ingestion import ingestion_service as service
        counted = service._AlreadyCounted
        key = counted.attempt_key("run", "run-p1", 1)
        self.assertEqual(key, service.request_budget.attempt_key("run", "run-p1", 1))
        for action in (counted.reserve, counted.consume, counted.release):
            self.assertIsNone(action("adzuna", "account", reservation_id=key))
        self.assertIsNone(counted.budget_state("adzuna", "account"))
        with mock.patch.object(service.audit, "skip_pending_attempts", return_value=2) as skip:
            self.assertEqual(counted.reconcile_run("run", "adzuna", "account"), {"skipped": 2})
        skip.assert_called_once_with("run")
        with (mock.patch.object(service.md, "get_source_config", return_value={"is_enabled": True}),
              mock.patch.object(service, "evaluate_source_permission", return_value={"decision": "GRANTED"}),
              mock.patch.object(service, "evaluate_request_budget", return_value={
                  "allowed": False, "reason": "unknown"})):
            self.assertTrue(service.check_mock_eligibility("adzuna", needs_budget=False)["allowed"])
            self.assertFalse(service.check_mock_eligibility("mock")["allowed"])


class ThroughBronze(Case):
    def test_every_other_source_is_charged_before_its_request(self):
        """The same service, both kinds of adapter: only stored answers go without a charge."""
        from data_platform.ingestion import ingestion_service as service
        from data_platform.ingestion.mock_adapter import MockAdapter
        order = []
        budget = SimpleNamespace(
            BudgetBlockedError=service.request_budget.BudgetBlockedError, attempt_key=lambda *parts: parts,
            reserve=lambda *args, reservation_id: order.append(("reserve", reservation_id)),
            consume=lambda *args, reservation_id: order.append(("consume", reservation_id)))

        class Stop(Exception):
            pass

        class Adapter(MockAdapter):
            def fetch_page(self, request, *args):
                order.append(("fetch", request.page))
                raise Stop
        audit, runs = mock.Mock(), mock.Mock()
        audit.sanitize_params.side_effect = service.audit.sanitize_params
        audit.latest_attempt_status.return_value = None
        audit.record_pending_attempt.side_effect = lambda *args, **kwargs: order.append(("pending", args[0]))
        runs.initialize_run.return_value = {"run_id": "run-1", "status": "CREATED"}
        with mock.patch.multiple(service, rm=runs, audit=audit, request_budget=budget,
                                 _next_attempt_number=lambda *_: 1,
                                 check_mock_eligibility=lambda _: {"allowed": True}), \
             mock.patch.object(service.md, "get_pipeline_run", return_value={"started_at": NOW}), \
             self.assertRaises(Stop):
            service.run_ingestion(Adapter("mock", {"postings": [{"id": "1"}]}), dict(
                pipeline_name="nightly_bronze", country_code="GB", role_id="data_engineer", page_size=20,
                role_alias="Data Engineer", lookback_days=8, budget_identity="nightly"), run_id="run-1")
        self.assertEqual([step for step, _ in order], ["reserve", "pending", "consume", "fetch"])
        self.assertEqual(order[0][1], order[2][1])

    def test_stored_answers_run_through_the_real_ingestion_without_a_charge(self):
        from data_platform.ingestion import ingestion_service as service
        adapter = self.open(Spark(), Source())
        rows, found = [], mock.Mock()
        audit, budget, runs, writer = mock.Mock(), mock.Mock(), mock.Mock(), mock.Mock()
        audit.sanitize_params.side_effect = service.audit.sanitize_params
        audit.latest_attempt_status.return_value = None
        runs.initialize_run.return_value = {"run_id": "run-1", "status": "CREATED"}
        writer.persist_bronze_versions.return_value = {}
        writer.record_observations.return_value = {"observed": 120, "recorded": 120}
        found.count.return_value = 0
        counts = SimpleNamespace(sql=lambda text: SimpleNamespace(
            collect=lambda: [{"observation_status": "NEW", "c": 120}]))
        with mock.patch.multiple(
                service, rm=runs, audit=audit, request_budget=budget, bw=writer, _spark=lambda: counts,
                _next_attempt_number=lambda *_: 1, build_incoming_df=rows.extend, classify=mock.Mock(),
                resolve_conflicts=lambda incoming: (mock.Mock(), found),
                evaluate_source_permission=lambda *_: {"decision": "GRANTED"}), \
             mock.patch.multiple(service.md, get_source_config=lambda _: {"is_enabled": True},
                                 get_pipeline_run=lambda _: {"started_at": NOW.replace(tzinfo=None)}), \
             mock.patch.object(service.bronze_checks, "run_bronze_checks", return_value={"critical_failures": []}), \
             mock.patch.object(service.cm, "advance_checkpoint", return_value={"advanced": True}) as advance:
            result = service.run_ingestion(adapter, dict(
                pipeline_name="nightly_bronze", country_code="GB", role_id="data_engineer", page_size=50,
                role_alias="Data Engineer", lookback_days=30, budget_identity="account"), run_id="run-1")
        self.assertEqual((result["status"], result["coverage"]["coverage"]), ("SUCCESS", "COMPLETE"))
        self.assertEqual(len(rows), 120)
        self.assertEqual({row["posting_key"][:10] for row in rows}, {"adzuna:GB:"})
        self.assertEqual([call.kwargs["request_status"] for call in audit.complete_attempt.call_args_list], ["SUCCESS"] * 3)
        self.assertIs(audit.record_pending_attempt.call_args.kwargs["request_params"]["simulated"], False)
        self.assertEqual(budget.method_calls, [])
        advance.assert_called_once()


if __name__ == "__main__":
    unittest.main()
