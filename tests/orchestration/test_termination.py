"""Termination evidence: everything except complete proof must be a refusal."""
import sys
import types
import unittest
from types import SimpleNamespace as NS
from unittest import mock

from data_platform.orchestration import termination as tm

NOW_S = 1_798_700_000
START, END = (NOW_S - 7200) * 1000, (NOW_S - 3600) * 1000


class NotFound(Exception):
    pass


class PermissionDenied(Exception):
    pass


class InternalError(Exception):
    pass


def sdk():
    """The few names the module imports from the Databricks SDK, which is not installed here."""
    root, errors = types.ModuleType("databricks"), types.ModuleType("databricks.sdk.errors")
    package, service = types.ModuleType("databricks.sdk"), types.ModuleType("databricks.sdk.service")
    sql = types.ModuleType("databricks.sdk.service.sql")
    errors.NotFound = NotFound
    package.WorkspaceClient = mock.Mock(side_effect=PermissionDenied("no credentials"))
    sql.QueryFilter, sql.TimeRange = (lambda **kw: NS(**kw)), (lambda **kw: NS(**kw))
    return {"databricks": root, "databricks.sdk": package, "databricks.sdk.errors": errors,
            "databricks.sdk.service": service, "databricks.sdk.service.sql": sql}


def enum(value):
    return NS(value=value)


def part(run_id=None, current="TERMINATED", legacy=None, end=END, result=None, code=None):
    return NS(run_id=run_id, end_time=end,
              status=None if current is None else NS(state=enum(current), termination_details=NS(code=enum(code)) if code else None),
              state=None if legacy is None and result is None else NS(
                  life_cycle_state=enum(legacy) if legacy else None, result_state=enum(result) if result else None))


def job_run(tasks=None, repairs=(), run_id=7, start=START, token=None, **state):
    run = part(run_id, **state)
    run.tasks = [part(71), part(72)] if tasks is None else tasks
    run.repair_history, run.start_time, run.next_page_token, run.job_id = list(repairs), start, token, 5
    return run


def statement(status="FINISHED", run=None, task=None, job=5, final=True, notebook=None, source=True):
    info = None if (run, task, job) == (None, None, None) else NS(job_id=job, job_run_id=run, job_task_run_id=task)
    return NS(status=enum(status), is_final=final,
              query_source=NS(job_info=info, notebook_id=notebook) if source else None)


BOTH = [statement(run="7", task="71"), statement("FAILED", run="7", task="72")]


class Client:
    def __init__(self, run=None, pages=None):
        self.run, self.pages, self.asked = run, [BOTH] if pages is None else pages, []
        self.jobs, self.query_history = NS(get_run=self._run), NS(list=self._list)

    def _run(self, run_id, include_history):
        assert include_history is True
        if isinstance(self.run, Exception):
            raise self.run
        return self.run

    def _list(self, filter_by, max_results, page_token):
        self.asked.append((filter_by.query_start_time_range, page_token))
        index = int(page_token or 0)
        if isinstance(self.pages, Exception):
            raise self.pages
        return NS(res=self.pages[index], next_page_token=str(index + 1) if index + 1 < len(self.pages) else None)


class TerminationCase(unittest.TestCase):
    def setUp(self):
        patch = mock.patch.dict(sys.modules, sdk())
        patch.start()
        self.addCleanup(patch.stop)

    def verify(self, client, job_run_id="7"):
        return tm.verify(job_run_id, client=client, clock=lambda: NOW_S)

    def check(self, client, job, statements=tm.UNVERIFIED):
        evidence = self.verify(client)
        self.assertEqual((evidence.job, evidence.statements), (job, statements), evidence.detail)
        self.assertEqual(evidence.proven, (job, statements) == (tm.TERMINATED, tm.SETTLED))
        return evidence


class JobState(TerminationCase):
    def test_complete_proof(self):
        evidence = self.check(Client(job_run()), tm.TERMINATED, tm.SETTLED)
        self.assertEqual(evidence.ended_at_us, END * 1000)

    def test_a_missing_run_is_not_an_ended_run(self):
        self.check(Client(NotFound("404")), tm.NOT_FOUND)

    def test_failures_of_the_service_prove_nothing(self):
        for error in (TimeoutError("timed out"), PermissionDenied("403"), InternalError("503"), ConnectionError(),
                      ValueError("malformed")):
            with self.subTest(type(error).__name__):
                self.check(Client(error), tm.UNVERIFIED)

    def test_missing_credentials_prove_nothing(self):
        self.assertEqual(tm.verify("7").job, tm.UNVERIFIED)

    def test_every_active_state_is_active(self):
        for state in ("QUEUED", "PENDING", "RUNNING", "TERMINATING", "BLOCKED", "WAITING"):
            with self.subTest(state):
                self.check(Client(job_run(current=state)), tm.ACTIVE)
        for state in ("QUEUED", "PENDING", "RUNNING", "TERMINATING", "BLOCKED", "WAITING_FOR_RETRY"):
            with self.subTest(legacy=state):
                self.check(Client(job_run(current=None, legacy=state)), tm.ACTIVE)

    def test_unknown_missing_and_service_error_states_are_unverified(self):
        for current, legacy in (("NEW_STATE", None), (None, "NEW_STATE"), (None, None), (None, "INTERNAL_ERROR"),
                                ("TERMINATED", "INTERNAL_ERROR"), ("TERMINATED", "NEW_STATE"), (7, None)):
            with self.subTest(current=current, legacy=legacy):
                self.check(Client(job_run(current=current, legacy=legacy)), tm.UNVERIFIED)

    def test_both_state_models_must_agree(self):
        self.check(Client(job_run(legacy="TERMINATED")), tm.TERMINATED, tm.SETTLED)
        self.check(Client(job_run(legacy="RUNNING")), tm.ACTIVE)

    def test_every_task_and_repair_must_have_ended(self):
        for tasks, repairs, expected in (
                ([part(71), part(72, "RUNNING")], (), tm.ACTIVE), ([part(71), part(72, "NEW")], (), tm.UNVERIFIED),
                ([part(71), part(72, None, "INTERNAL_ERROR")], (), tm.UNVERIFIED), ([], (), tm.UNVERIFIED),
                (None, [part(current="RUNNING")], tm.ACTIVE), (None, [part(current=None)], tm.UNVERIFIED)):
            with self.subTest(expected=expected, repairs=bool(repairs)):
                self.check(Client(job_run(tasks, repairs)), expected)

    def test_incomplete_or_foreign_answers_are_unverified(self):
        for run in (job_run(token="more"), job_run(run_id=8), job_run(end=None), job_run(end=0), NS()):
            self.check(Client(run), tm.UNVERIFIED)

    def test_the_latest_end_counts(self):
        run = job_run(repairs=[part(end=END + 60_000)])
        self.assertEqual(self.verify(Client(run)).ended_at_us, (END + 60_000) * 1000)

    def test_only_canonical_ids_are_looked_up(self):
        client = Client(AssertionError("must not be asked"))
        for job_run_id in ("0", "07", "\uff17", "7 ", "", None, 7, "9223372036854775808"):
            with self.subTest(repr(job_run_id)):
                self.assertEqual(self.verify(client, job_run_id).detail, "not a canonical job run id")


class Statements(TerminationCase):
    def test_a_statement_that_is_not_final_is_outstanding(self):
        for status in ("RUNNING", "QUEUED", "COMPILING", "COMPILED", "STARTED", "NEW_STATUS"):
            with self.subTest(status):
                self.check(Client(job_run(), [[*BOTH, statement(status, run="7", task="71")]]),
                           tm.TERMINATED, tm.OUTSTANDING)
        self.check(Client(job_run(), [[*BOTH, statement(run="7", task="71", final=False)]]),
                   tm.TERMINATED, tm.OUTSTANDING)
        # Attributed by the task alone, as the documented examples show.
        self.check(Client(job_run(), [[*BOTH, statement("RUNNING", task="72")]]), tm.TERMINATED, tm.OUTSTANDING)

    def test_later_pages_are_read(self):
        client = Client(job_run(), [BOTH, [], [statement("RUNNING", run="7", task="71")]])
        self.check(client, tm.TERMINATED, tm.OUTSTANDING)
        self.assertEqual([token for _, token in client.asked], [None, "1", "2"])
        self.assertEqual((client.asked[0][0].start_time_ms, client.asked[0][0].end_time_ms), (START, NOW_S * 1000))

    def test_an_endless_history_is_unverified(self):
        self.check(Client(job_run(), [BOTH] * (tm._MAX_PAGES + 1)), tm.TERMINATED)

    def test_a_task_without_statements_means_the_history_is_incomplete(self):
        for page in ([], BOTH[:1], [statement(run="7")]):
            self.check(Client(job_run(), [page]), tm.TERMINATED)

    def test_tasks_that_never_started_need_no_statements(self):
        for idle in (part(72, code="UPSTREAM_FAILED"), part(72, None, "TERMINATED", result="UPSTREAM_CANCELED"),
                     part(72, None, "SKIPPED")):
            self.check(Client(job_run([part(71), idle]), [BOTH[:1]]), tm.TERMINATED, tm.SETTLED)

    def test_a_running_statement_must_be_attributable(self):
        unknown = {"no source": statement("RUNNING", source=False),
                   "no job and no notebook": statement("RUNNING", job=None),
                   "an earlier attempt of the same job": statement("RUNNING", task="70")}
        elsewhere = {"a notebook": statement("RUNNING", job=None, notebook="n"),
                     "another run": statement("RUNNING", run="8", task="81"),
                     "another job": statement("RUNNING", task="91", job=6)}
        for name, query in unknown.items():
            with self.subTest(name):
                self.check(Client(job_run(), [[*BOTH, query]]), tm.TERMINATED)
        for name, query in elsewhere.items():
            with self.subTest(name):
                self.check(Client(job_run(), [[*BOTH, query]]), tm.TERMINATED, tm.SETTLED)

    def test_an_unavailable_history_or_an_old_run_is_unverified(self):
        for error in (TimeoutError(), PermissionDenied(), InternalError()):
            self.check(Client(job_run(), error), tm.TERMINATED)
        for start in (None, 0, (NOW_S - 31 * 24 * 3600) * 1000):
            client = Client(job_run(start=start))
            self.check(client, tm.TERMINATED)
            self.assertEqual(client.asked, [])


if __name__ == "__main__":
    unittest.main()
