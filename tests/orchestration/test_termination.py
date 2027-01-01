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


def part(run_id=None, current="TERMINATED", legacy=None, end=END, result=None, code=None, kind=None):
    return NS(run_id=run_id, end_time=end,
              status=None if current is None else NS(state=enum(current), termination_details=NS(code=enum(code), type=enum(kind)) if code else None),
              state=None if legacy is None and result is None else NS(
                  life_cycle_state=enum(legacy) if legacy else None, result_state=enum(result) if result else None))


def job_run(tasks=None, repairs=(), run_id=7, start=START, token=None, **state):
    run = part(run_id, **state)
    run.tasks = [part(71), part(72)] if tasks is None else tasks
    run.repair_history, run.start_time, run.next_page_token, run.job_id = list(repairs), start, token, 5
    return run


def statement(status="FINISHED", run=None, task=None, job=5, final=True, notebook=None, source=True, name=None):
    info = None if (run, task, job) == (None, None, None) else NS(job_id=job, job_run_id=run, job_task_run_id=task)
    return NS(status=enum(status), is_final=final, query_id=name,
              query_source=NS(job_info=info, notebook_id=notebook) if source else None)


BOTH = [statement(run="7", task="71"), statement("FAILED", run="7", task="72")]


class Client:
    def __init__(self, run=None, pages=None):
        self.run, self.pages, self.asked = run, [BOTH] if pages is None else pages, []
        self.jobs, self.query_history = NS(get_run=self._run), NS(list=self._list)

    def _run(self, run_id, include_history):
        assert include_history is True
        run = self.run.get(run_id, NotFound("404")) if isinstance(self.run, dict) else self.run
        if isinstance(run, Exception):
            raise run
        return run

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

    def verify(self, client, job_run_id="7", **options):
        self.pauses = []
        return tm.verify(job_run_id, client=client, clock=lambda: NOW_S, sleep=self.pauses.append, **options)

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

    # How the Jobs API described every job run of Phase 8 in which a task had failed.
    FAILED = dict(legacy="INTERNAL_ERROR", result="FAILED", code="RUN_EXECUTION_ERROR", kind="CLIENT_ERROR")

    def test_a_run_with_a_failed_task_has_ended_although_the_old_model_says_internal_error(self):
        tasks = [part(71, legacy="TERMINATED", result="FAILED", code="RUN_EXECUTION_ERROR", kind="CLIENT_ERROR"),
                 part(72, legacy="TERMINATED", result="FAILED", code="RUN_EXECUTION_ERROR", kind="CLIENT_ERROR")]
        repairs = [part(**self.FAILED)]
        self.check(Client(job_run(tasks, repairs, **self.FAILED)), tm.TERMINATED, tm.SETTLED)
        # It proves the end of the run only. Tasks and statements are still judged on their own.
        self.check(Client(job_run([part(71), part(72, "RUNNING")], repairs, **self.FAILED)), tm.ACTIVE)
        self.check(Client(job_run(tasks, repairs, **self.FAILED), [[*BOTH, statement("RUNNING", "7", "71", final=False)]]),
                   tm.TERMINATED, tm.OUTSTANDING)

    def test_every_other_internal_error_still_proves_nothing(self):
        for change in (dict(kind="INTERNAL_ERROR"), dict(kind="CLOUD_FAILURE"), dict(code="INTERNAL_ERROR"),
                       dict(code="DRIVER_ERROR"), dict(code=None), dict(result=None), dict(result="CANCELED"),
                       dict(current=None), dict(current="TERMINATING"), dict(current="NEW_STATE")):
            with self.subTest(change=change):
                evidence = self.verify(Client(job_run(**{**self.FAILED, **change})))
                self.assertFalse(evidence.proven)
                self.assertNotEqual(evidence.job, tm.TERMINATED)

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
        self.assertEqual([token for _, token in client.asked], [None, "1", "2"] * tm._ATTEMPTS)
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


class AskingRun(TerminationCase):
    """The task that asks belongs to a run of the same job. Its own last statement is often
    still shown as running. This refused both takeover attempts of Phase 8."""

    def check_own(self, own, queries, expected, checker="9"):
        client = Client({7: job_run(), 9: own}, [[*BOTH, *queries]])
        evidence = self.verify(client, checker=checker)
        self.assertEqual((evidence.job, evidence.statements), (tm.TERMINATED, expected), evidence.detail)
        return evidence

    def own(self, *tasks, **options):
        return job_run([part(task, "RUNNING", end=0) for task in tasks or (91,)], run_id=9, current="RUNNING", **options)

    def test_own_statements_do_not_prevent_the_proof(self):
        for query in (statement("RUNNING", task="91"), statement("FINISHED", task="91", final=False),
                      statement("RUNNING", run="9", task="91"), statement("COMPILING", task="92")):
            self.check_own(self.own(91, 92), [query], tm.SETTLED)

    def test_without_the_asking_run_the_answer_is_the_refusal_of_phase_8(self):
        evidence = self.check_own(self.own(), [statement("RUNNING", task="91")], tm.UNVERIFIED, checker=None)
        self.assertEqual(evidence.detail, "a running statement cannot be attributed")

    def test_everything_else_of_the_same_job_still_prevents_it(self):
        for query in (statement("RUNNING", task="70"), statement("RUNNING", task="93"), statement("RUNNING"),
                      statement("RUNNING", job=None), statement("RUNNING", source=False)):
            self.check_own(self.own(), [statement("RUNNING", task="91"), query], tm.UNVERIFIED)

    def test_a_running_statement_of_the_other_run_always_wins(self):
        for query in (statement("RUNNING", task="71"), statement("RUNNING", run="7", task="91")):
            self.check_own(self.own(), [query], tm.OUTSTANDING)

    def test_an_asking_run_that_cannot_be_identified_excuses_nothing(self):
        query = [statement("RUNNING", task="91")]
        for own in (NotFound("404"), TimeoutError(), NS(), job_run([part(91)], run_id=8), self.own(91, 71),
                    NS(run_id=9, tasks=None), NS(run_id=9, tasks=[NS(run_id=None), NS()])):
            self.check_own(own, query, tm.UNVERIFIED)
        for checker in ("7", "09", "", 9, "x"):
            self.check_own(self.own(), query, tm.UNVERIFIED, checker=checker)


class HistoryDelay(TerminationCase):
    def client(self, *answers):
        client, asked = Client(job_run()), []

        def answer(**options):
            asked.append(True)
            page = answers[min(len(asked), len(answers)) - 1]
            page = page[1] if isinstance(page, tuple) else page
            if isinstance(page, Exception):
                raise page
            if page and isinstance(page[0], list):  # one attempt that reads several pages
                index = int(options.get("page_token") or 0)
                asked.pop() if index + 1 < len(page) else None
                return NS(res=page[index], next_page_token=str(index + 1) if index + 1 < len(page) else None)
            return NS(res=page, next_page_token=None)

        def run(**_):  # (run, history) describes one attempt completely
            found = answers[min(len(self.pauses) + 1, len(answers)) - 1]
            if isinstance(found, tuple) and isinstance(found[0], Exception):
                asked.append(True)
                raise found[0]
            return found[0] if isinstance(found, tuple) else job_run()
        client.query_history, client.jobs = NS(list=answer), NS(get_run=run)
        return client

    def test_a_late_history_is_asked_again(self):
        late = [*BOTH, statement("RUNNING", run="7", task="71")]
        for first in (late, BOTH[:1], [], TimeoutError()):
            self.assertTrue(self.verify(self.client(first, BOTH)).proven)
            self.assertEqual(self.pauses, [tm._PAUSE_SECONDS])

    def test_it_is_not_asked_forever(self):
        self.assertEqual(self.verify(self.client(BOTH[:1])).statements, tm.UNVERIFIED)
        self.assertEqual(len(self.pauses), tm._ATTEMPTS - 1)

    def test_only_an_ended_run_is_asked_about_again(self):
        for run in (job_run(current="RUNNING"), NotFound("404"), TimeoutError()):
            self.verify(Client(run))
            self.assertEqual(self.pauses, [])

    def test_a_running_statement_stays_outstanding_until_it_is_seen_as_final(self):
        running = statement("RUNNING", "7", "71", final=False, name="q1")
        final = statement(run="7", task="71", name="q1")
        ended = job_run()
        for answers, proven in (
                ([(ended, [running]), (ended, TimeoutError()), (ended, TimeoutError())], False),
                ([(ended, [running]), (NotFound("404"), None)], False),
                ([(ended, [running]), (PermissionDenied(), None)], False),
                ([(ended, [running]), (ended, BOTH), (ended, BOTH)], False),  # absent is not final
                ([(ended, [running]), (ended, TimeoutError()), (ended, [*BOTH, final])], True),
                ([(ended, [running]), (ended, [*BOTH, final])], True)):
            with self.subTest(answers=len(answers), proven=proven):
                evidence = self.verify(self.client(*answers))
                self.assertEqual((evidence.proven, evidence.job), (proven, tm.TERMINATED))
                self.assertEqual(evidence.statements, tm.SETTLED if proven else tm.OUTSTANDING)

    def test_no_running_statement_of_an_answer_is_forgotten(self):
        def one(name, status="RUNNING", **origin):
            return statement(status, final=status != "RUNNING", name=name, **(origin or dict(run="7", task="71")))
        lost = dict(run=None, task=None, job=None)
        q1, q2, unknown = one("q1"), one("q2"), one("q3", **lost)
        first, second = one("q1", "FINISHED"), one("q2", "FINISHED")
        for answers, proven, statements in (
                ([[q1, q2], [*BOTH, first]], False, tm.OUTSTANDING),
                ([[q2, q1], [*BOTH, first]], False, tm.OUTSTANDING),
                ([[[q1], [q2]], [*BOTH, first]], False, tm.OUTSTANDING),
                ([[unknown, q2], [*BOTH, one("q3", "FINISHED", **lost)]], False, tm.OUTSTANDING),
                ([[*BOTH, unknown], BOTH], False, tm.UNVERIFIED),
                ([[q1, q2], [*BOTH, first], [*BOTH, second]], True, tm.SETTLED),
                ([[q1, q2], [*BOTH, first, second]], True, tm.SETTLED),
                ([[*BOTH, unknown], [*BOTH, one("q3", "FINISHED", **lost)]], True, tm.SETTLED),
                ([[*BOTH, unknown], [*BOTH, one("q3", run="99", task="98")]], True, tm.SETTLED),  # another run
                ([[q1], [*BOTH, one("q1", run="99", task="98")]], False, tm.OUTSTANDING)):
            with self.subTest(answers=answers):
                evidence = self.verify(self.client(*answers))
                self.assertEqual((evidence.proven, evidence.statements), (proven, statements))

    def test_an_ended_run_that_disappears_keeps_its_known_end(self):
        evidence = self.verify(self.client((job_run(), TimeoutError()), (NotFound("404"), None)))
        self.assertEqual((evidence.job, evidence.statements), (tm.TERMINATED, tm.UNVERIFIED))
        self.assertIsNotNone(evidence.ended_at_us)

    def test_a_repair_that_starts_in_between_is_seen(self):
        client = self.client(BOTH[:1])
        ended = client._run
        client.jobs.get_run = lambda **query: ended(**query) if not self.pauses else job_run(current="RUNNING")
        self.assertEqual(self.verify(client).job, tm.ACTIVE)


if __name__ == "__main__":
    unittest.main()
