"""Evidence that a job run can no longer write. Everything that is not proof is a refusal.

Automatic takeover needs two independent proofs: the Jobs API reports the run, every
task and every repair as terminated, and the Query History API shows a final state for
every statement those tasks sent. A cancelled or timed-out task can leave a statement
running on the server, so an ended job run alone proves nothing about its writes.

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
_FINAL_STATEMENTS = {"FINISHED", "FAILED", "CANCELED"}
_NEVER_STARTED = {"UPSTREAM_FAILED", "UPSTREAM_CANCELED", "EXCLUDED", "SKIPPED"}
_JOB_RUN = re.compile(r"[1-9][0-9]{0,18}")
_MAX_ID = 2 ** 63 - 1
_HISTORY_MS = 30 * 24 * 3600 * 1000  # longest range the Query History API accepts
_MAX_PAGES = 50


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
    current = getattr(getattr(item, "status", None), "state", None)
    legacy = getattr(getattr(item, "state", None), "life_cycle_state", None)
    # INTERNAL_ERROR is a failure of the Jobs service itself. It does not prove an end.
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


def _elsewhere(source, job, run):
    """True when a running statement certainly belongs to something else.

    The task list names only the latest attempt of a task. A statement of an earlier
    attempt can therefore carry an unknown task run id of the same job.
    """
    if job is None:
        return getattr(source, "notebook_id", None) is not None
    if getattr(job, "job_run_id", None) is not None:
        return True  # compared with this run already
    job_id = getattr(job, "job_id", None)
    return job_id is not None and str(job_id) != str(getattr(run, "job_id", None))


def _statements(client, run, job_run_id, now_ms):
    """State of every statement the tasks of the run sent, or why that is not known."""
    from databricks.sdk.service.sql import QueryFilter, TimeRange
    start = getattr(run, "start_time", None)
    if type(start) is not int or start <= 0 or now_ms - start > _HISTORY_MS:
        return UNVERIFIED, "the run is outside the range of the query history"
    started = {str(task.run_id) for task in run.tasks if _started(task)}
    window = QueryFilter(query_start_time_range=TimeRange(start_time_ms=start, end_time_ms=now_ms))
    seen, token = set(), None
    for _ in range(_MAX_PAGES):
        page = client.query_history.list(filter_by=window, max_results=1000, page_token=token)
        for query in page.res or ():
            source = getattr(query, "query_source", None)
            job = getattr(source, "job_info", None)
            ids = {str(value) for value in (getattr(job, "job_run_id", None), getattr(job, "job_task_run_id", None))
                   if value is not None}
            final = _text(query.status) in _FINAL_STATEMENTS and getattr(query, "is_final", None) is not False
            if ids & {job_run_id, *started}:
                if not final:
                    return OUTSTANDING, "a statement of the run is not final"
                seen |= ids
            elif not final and not _elsewhere(source, job, run):
                return UNVERIFIED, "a running statement cannot be attributed"
        token = page.next_page_token
        if not token:
            # Every task reads the guard at least. A task without statements means that the
            # history is late or not attributed, not that nothing was sent.
            if started <= seen:
                return SETTLED, "every statement of every task is final"
            return UNVERIFIED, "the query history lacks statements of a task"
    return UNVERIFIED, "the query history is too long to read"


def verify(job_run_id, client=None, clock=time.time):
    """Collect the evidence for one job run. Never raises for an unavailable service."""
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
        statements, detail = _statements(client, run, job_run_id, int(clock() * 1000))
    except Exception as exc:
        statements, detail = UNVERIFIED, f"no answer from the query history ({type(exc).__name__})"
    return Evidence(TERMINATED, statements, detail, evidence.ended_at_us)
