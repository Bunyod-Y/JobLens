"""Evidence that a job run can no longer write. Everything that is not proof is a refusal.

Automatic takeover needs two independent proofs: the Jobs API reports the run, every
task and every repair as terminated, and the Query History API shows a final state for
every statement those tasks sent. A cancelled or timed-out task can leave a statement
running on the server, so an ended job run alone proves nothing about its writes.

The job run that asks is usually a run of the same job, and the history can still show its
own last statement as running. Its statements are recognised by its own task run ids. Any
other running statement that cannot be attributed prevents the proof.

A missing run (404), a timeout, a refused or failed request, an unknown state and an
incomplete answer are all "not proven". ``system.query.history`` cannot replace the
API: it lists finished statements only, up to an hour late.
"""
from dataclasses import dataclass
import re
import time

TERMINATED = "TERMINATED"    # run, tasks and repairs have a known terminal state
ACTIVE = "ACTIVE"            # something is known to be running or waiting
NOT_FOUND = "NOT_FOUND"      # the run is unknown; says nothing about how it ended
UNVERIFIED = "UNVERIFIED"    # no usable answer
SETTLED = "SETTLED"          # every statement of the run is final
OUTSTANDING = "OUTSTANDING"  # at least one statement is not final

_ACTIVE = {"QUEUED", "PENDING", "RUNNING", "TERMINATING", "BLOCKED", "WAITING", "WAITING_FOR_RETRY"}
_FAILED_WORKLOAD = ("RUN_EXECUTION_ERROR", "CLIENT_ERROR")
_FINAL_STATEMENTS = {"FINISHED", "FAILED", "CANCELED"}
_NEVER_STARTED = {"UPSTREAM_FAILED", "UPSTREAM_CANCELED", "EXCLUDED", "SKIPPED"}
_JOB_RUN = re.compile(r"[1-9][0-9]{0,18}")
_MAX_ID = 2 ** 63 - 1
_HISTORY_MS = 30 * 24 * 3600 * 1000  # longest range the Query History API accepts
_MAX_PAGES = 50
# The history lags behind by seconds. Every attempt asks everything again and is judged alone.
_ATTEMPTS, _PAUSE_SECONDS = 3, 10


@dataclass(frozen=True)
class Evidence:
    job: str
    statements: str
    detail: str
    ended_at_us: int = None  # latest end of the run, its tasks and repairs

    @property
    def proven(self):
        return self.job == TERMINATED and self.statements == SETTLED


def canonical_job_run_id(value):
    """The one accepted spelling: positive ASCII digits without leading zeros, 64-bit."""
    return isinstance(value, str) and _JOB_RUN.fullmatch(value) is not None and int(value) <= _MAX_ID


def _text(value):
    value = getattr(value, "value", value)
    return value if isinstance(value, str) else None


def _state(item):
    """TERMINATED, ACTIVE or UNVERIFIED from both state models of the Jobs API."""
    status = getattr(item, "status", None)
    current = getattr(status, "state", None)
    legacy = getattr(getattr(item, "state", None), "life_cycle_state", None)
    # INTERNAL_ERROR alone can be a failure of the Jobs service itself and proves no end. But
    # the old model also shows it for every run in which a task simply failed. Only then does
    # the new model name both the end and a failure of the workload.
    details = getattr(status, "termination_details", None)
    if (_text(legacy) == "INTERNAL_ERROR" and _text(current) == "TERMINATED"
            and _text(getattr(getattr(item, "state", None), "result_state", None)) == "FAILED"
            and (_text(getattr(details, "code", None)), _text(getattr(details, "type", None))) == _FAILED_WORKLOAD):
        return TERMINATED
    votes = [TERMINATED if _text(value) in terminal else ACTIVE if _text(value) in _ACTIVE else UNVERIFIED
             for value, terminal in ((current, {"TERMINATED"}), (legacy, {"TERMINATED", "SKIPPED"}))
             if value is not None]
    for vote in (ACTIVE, UNVERIFIED):
        if vote in votes:
            return vote
    return TERMINATED if votes else UNVERIFIED


def _started(task):
    state, status = getattr(task, "state", None), getattr(task, "status", None)
    reasons = {_text(getattr(state, "life_cycle_state", None)), _text(getattr(state, "result_state", None)),
               _text(getattr(getattr(status, "termination_details", None), "code", None))}
    return not reasons & _NEVER_STARTED


def _job(run, job_run_id):
    if str(getattr(run, "run_id", None)) != job_run_id:
        return Evidence(UNVERIFIED, UNVERIFIED, "the Jobs API answered for another run")
    tasks = list(getattr(run, "tasks", None) or ())
    parts = [run, *tasks, *(getattr(run, "repair_history", None) or ())]
    states = {_state(part) for part in parts}
    if ACTIVE in states:
        return Evidence(ACTIVE, UNVERIFIED, "the job run, a task or a repair is still active")
    if UNVERIFIED in states or not tasks:
        return Evidence(UNVERIFIED, UNVERIFIED, "a state is unknown or the task list is missing")
    if getattr(run, "next_page_token", None):
        return Evidence(UNVERIFIED, UNVERIFIED, "the task list is incomplete")
    ends = [getattr(part, "end_time", None) for part in parts]
    if type(ends[0]) is not int or ends[0] <= 0:
        return Evidence(UNVERIFIED, UNVERIFIED, "the job run has no end time")
    return Evidence(TERMINATED, UNVERIFIED, "statements not checked",
                    max(end for end in ends if type(end) is int) * 1000)


def _own_tasks(client, checker, run):
    """Task run ids of the job run that asks, or nothing when they cannot be told apart."""
    if not canonical_job_run_id(checker) or checker == str(run.run_id):
        return frozenset()
    own = client.jobs.get_run(run_id=int(checker), include_history=True)
    if str(getattr(own, "run_id", None)) != checker:
        return frozenset()
    ids = {checker} | {str(task.run_id) for task in getattr(own, "tasks", None) or ()
                       if type(getattr(task, "run_id", None)) is int}
    asked = {str(run.run_id)} | {str(task.run_id) for task in run.tasks}
    return frozenset() if ids & asked else frozenset(ids)


def _elsewhere(source, job, run, own):
    """True when a running statement certainly belongs to something else.

    The task list can miss an attempt of a task. A statement of such an attempt carries an
    unknown task run id of the same job, so the same job alone proves nothing.
    """
    if job is None:
        return getattr(source, "notebook_id", None) is not None
    if getattr(job, "job_run_id", None) is not None:
        return True  # compared with this run already
    if str(getattr(job, "job_task_run_id", None)) in own:
        return True
    job_id = getattr(job, "job_id", None)
    return job_id is not None and str(job_id) != str(getattr(run, "job_id", None))


def _statements(client, run, job_run_id, now_ms, own, running):
    """State of every statement the tasks of the run sent, or why that is not known.

    ``running`` keeps every statement that any attempt saw running: OUTSTANDING when it belongs
    to the run, UNVERIFIED when its origin is unknown. Each has to be seen as final (or, with an
    unknown origin, as belonging to something else). Being absent now proves nothing. The whole
    answer is read before it is judged, so that none of them is missed.
    """
    from databricks.sdk.service.sql import QueryFilter, TimeRange
    start = getattr(run, "start_time", None)
    if type(start) is not int or start <= 0 or now_ms - start > _HISTORY_MS:
        return UNVERIFIED, "the run is outside the range of the query history"
    started = {str(task.run_id) for task in run.tasks if _started(task)}
    window = QueryFilter(query_start_time_range=TimeRange(start_time_ms=start, end_time_ms=now_ms))
    seen, live, ended, token, complete = set(), set(), set(), None, False
    for _ in range(_MAX_PAGES):
        page = client.query_history.list(filter_by=window, max_results=1000, page_token=token)
        for query in page.res or ():
            source = getattr(query, "query_source", None)
            job = getattr(source, "job_info", None)
            ids = {str(value) for value in (getattr(job, "job_run_id", None), getattr(job, "job_task_run_id", None))
                   if value is not None}
            final = _text(query.status) in _FINAL_STATEMENTS and getattr(query, "is_final", None) is not False
            name = getattr(query, "query_id", None)
            ours = bool(ids & {job_run_id, *started})
            if final:
                ended.add(name)
                seen |= ids if ours else set()
            elif ours:
                running[name] = OUTSTANDING
                live.add(name)
            elif not _elsewhere(source, job, run, own):
                running.setdefault(name, UNVERIFIED)
                live.add(name)
            elif running.get(name) == UNVERIFIED:
                ended.add(name)
        token = page.next_page_token
        if not token:
            complete = True
            break
    for name in ended - live:
        running.pop(name, None)
    if OUTSTANDING in running.values():
        return OUTSTANDING, "a statement of the run is not final, or was running and is not shown as final"
    if running:
        return UNVERIFIED, "a running statement cannot be attributed"
    if not complete:
        return UNVERIFIED, "the query history is too long to read"
    # Every task reads the guard at least. A task without statements means that the history is
    # late or not attributed, not that nothing was sent.
    if started <= seen:
        return SETTLED, "every statement of every task is final"
    return UNVERIFIED, "the query history lacks statements of a task"


def verify(job_run_id, client=None, clock=time.time, *, checker=None, sleep=time.sleep):
    """Evidence for one job run, asked by the job run ``checker``. Asks again while the run
    has ended but its statements are not shown as final yet.

    A later answer can only complete the proof or show new activity. It never replaces what
    an earlier one knew by less: a running statement stays outstanding until it is final.
    """
    known, running = None, {}
    for attempt in range(_ATTEMPTS):
        evidence = _verify(job_run_id, client, clock, checker, running)
        if evidence.proven or evidence.job == ACTIVE:
            return evidence
        if known is not None and (evidence.job != TERMINATED or known.statements == OUTSTANDING):
            evidence = known
        if evidence.job != TERMINATED or attempt == _ATTEMPTS - 1:
            return evidence
        known = evidence
        sleep(_PAUSE_SECONDS)


def _verify(job_run_id, client, clock, checker, running):
    """Never raises for an unavailable service."""
    if not canonical_job_run_id(job_run_id):
        return Evidence(UNVERIFIED, UNVERIFIED, "not a canonical job run id")
    try:
        from databricks.sdk.errors import NotFound
        if client is None:
            from databricks.sdk import WorkspaceClient
            client = WorkspaceClient()
    except Exception as exc:
        return Evidence(UNVERIFIED, UNVERIFIED, f"no workspace client ({type(exc).__name__})")
    try:
        run = client.jobs.get_run(run_id=int(job_run_id), include_history=True)
        evidence = _job(run, job_run_id)
    except NotFound:
        return Evidence(NOT_FOUND, UNVERIFIED, "the Jobs API does not know the run")
    except Exception as exc:  # timeouts, 401, 403, 429, 5xx, malformed answers
        return Evidence(UNVERIFIED, UNVERIFIED, f"no answer from the Jobs API ({type(exc).__name__})")
    if evidence.job != TERMINATED:
        return evidence
    try:
        own = _own_tasks(client, checker, run)
    except Exception:
        own = frozenset()  # then the statements of the asking run count as unattributed
    try:
        statements, detail = _statements(client, run, job_run_id, int(clock() * 1000), own, running)
    except Exception as exc:
        statements, detail = UNVERIFIED, f"no answer from the query history ({type(exc).__name__})"
    return Evidence(TERMINATED, statements, detail, evidence.ended_at_us)
