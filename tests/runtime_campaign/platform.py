"""The only part of the campaign that talks to Databricks: Connect sessions, Jobs, Query
History and Files. Thin on purpose, because no local test can prove it. It starts, repairs
and cancels runs of the one test job and never changes the job, its schedule or a deployment.
"""
from datetime import datetime, timezone
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

from data_platform import monitoring
from data_platform.orchestration.termination import canonical_job_run_id
from tests.publishing_runtime.probes import UnlistedConflict
from tests.runtime_campaign.driver import StepPaused
from tools import ops_status

JOB = ops_status.JOB
POLL_SECONDS, LONGEST_SECONDS = 15, 3000
ENDED = ("TERMINATED", "INTERNAL_ERROR", "SKIPPED")  # a run with a failed task is an INTERNAL_ERROR
# Answers that say nothing about the run that was asked about. The SDK repeats only some of them.
# It uses its bare base class for statuses that it does not know, for example 502.
PATIENCE = 40  # further questions about a job run, each after POLL_SECONDS: ten minutes
NO_ANSWER = {"PermissionDenied", "Unauthenticated", "TooManyRequests", "InternalError", "TemporarilyUnavailable",
             "DeadlineExceeded"}


def text(value):
    return getattr(value, "value", value)


class DatabricksPlatform:
    def __init__(self, profile, client=None):
        if client is None:
            from databricks.sdk import WorkspaceClient
            from tests.runtime_campaign import signin
            signin.keep_offsets()  # before the first token is read; also valid for Databricks Connect
            client = WorkspaceClient(profile=profile)
            signin.check(client.config)
        self._client, self._profile, self._sessions, self._job_id = client, profile, [], None
        self.pause = time.sleep

    def now(self):
        return datetime.now(timezone.utc)

    def _ask(self, action, patience=0):
        """Losing sight of a job run is no verdict about it. Without an answer the step pauses, and
        the repeated command finds the same run: every start has a key, every id is stored."""
        while True:
            try:
                return action()
            except Exception as failure:
                names = [kind.__name__ for kind in type(failure).__mro__]
                silent = (names[0] == "DatabricksError" or NO_ANSWER.intersection(names)
                          if "DatabricksError" in names else isinstance(failure, OSError))
                if not silent:
                    raise
                if not patience:
                    raise self._pause_for(failure) from failure
            patience -= 1
            self.pause(POLL_SECONDS)

    @staticmethod
    def _pause_for(failure):
        return StepPaused(f"Databricks gave no answer ({type(failure).__name__}). Runs that were started go on. "
                          "Check the sign-in and the connection, then repeat the command")

    def reachable(self):
        """Whether the current Spark session still answers. After a lost one the next is new."""
        try:
            self.spark().sql("SELECT 1").collect()
            return True
        except Exception:
            self.close()
            return False

    # ----- Spark sessions ------------------------------------------------------------------

    def _session(self, index):
        while len(self._sessions) <= index:
            from databricks.connect import DatabricksSession  # create() never returns an existing session
            try:
                session = DatabricksSession.builder.profile(self._profile).serverless().create()
                session.conf.set("spark.sql.session.timeZone", "UTC")
            except Exception as failure:  # nothing of the step has run in this session yet
                raise self._pause_for(failure) from failure
            self._sessions.append(session)
        return self._sessions[index]

    def spark(self):
        return self._session(0)

    def second(self):
        return self._session(1)

    def close(self):
        """End the sessions. Also after every wait: a serverless session ends when nothing used
        it for some minutes, and the next statement would fail. ``spark()`` opens a new one."""
        sessions, self._sessions = self._sessions, []
        for session in sessions:
            try:
                session.stop()
            except Exception:
                pass  # it has already ended

    def apply(self, statement):
        """One statement of a setup script. An existing constraint is what a repetition finds."""
        try:
            self.spark().sql(statement).collect()
        except Exception as failure:
            if "DELTA_CONSTRAINT_ALREADY_EXISTS" not in str(failure):
                raise

    def constraints(self, table):
        properties = dict(self.spark().sql(f"DESCRIBE DETAIL {table}").collect()[0]["properties"])
        return sorted(name.split(".")[-1] for name in properties if name.startswith("delta.constraints."))

    def together(self, action):
        """Run the action in two independent sessions at the same time."""
        results, failures = [None, None], []

        def work(index, worker):
            try:
                results[index] = action(self._session(index), worker, f"session-{index}-{uuid4().hex}")
            except BaseException as failure:
                failures.append(failure)
        self.second()
        threads = [threading.Thread(target=work, args=(index, worker)) for index, worker in enumerate("AB")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        named = [failure for failure in failures if isinstance(failure, UnlistedConflict)]
        if named:  # the finding of one session must not hide behind a failure of the other
            raise UnlistedConflict([name for failure in named for name in failure.names])
        if failures:
            raise failures[0]
        return results

    def interrupted(self, action, seconds=8):
        """Start the action in the first session and interrupt its statement from outside.
        Returns its failure and whether the server confirmed that it stopped an operation."""
        spark, tag, outcome = self.spark(), f"joblens-{uuid4().hex}", SimpleNamespace(failure=None, stopped=False)

        def work():
            spark.addTag(tag)
            try:
                action()
            except Exception as failure:
                outcome.failure = failure
            finally:
                spark.removeTag(tag)
        thread = threading.Thread(target=work)
        thread.start()
        thread.join(seconds)
        if thread.is_alive():
            outcome.stopped = bool(spark.interruptTag(tag))
            thread.join(180)
            if thread.is_alive():
                raise RuntimeError("the interrupted statement did not return")
        return outcome.failure, outcome.stopped

    # ----- the job ---------------------------------------------------------------------------

    def _id(self):
        if self._job_id is None:
            found = self._ask(lambda: list(self._client.jobs.list(name=JOB)))
            if len(found) != 1:
                raise RuntimeError("the test job is missing or not unique")
            self._job_id = found[0].job_id
        return self._job_id

    def job(self):
        job_id = self._id()
        settings = self._ask(lambda: self._client.jobs.get(job_id=job_id)).settings
        active = self._ask(lambda: list(self._client.jobs.list_runs(job_id=job_id, active_only=True)))
        commits = {parameter.split("=", 1)[1] for task in settings.tasks
                   for parameter in task.spark_python_task.parameters if parameter.startswith("--code-commit=")}
        return {"tasks": [task.task_key for task in settings.tasks], "commits": sorted(commits),
                "paused": text(settings.schedule.pause_status) == "PAUSED",
                "alerts": ops_status.alert_count(settings),
                "active_runs": len(active)}

    def start_night(self, night, key):
        """Start one run. The same key never starts a second one."""
        job_id = self._id()
        return self._ask(lambda: self._client.jobs.run_now(job_id=job_id, idempotency_token=key, job_parameters={
            "logical_date": night["logical_date"], "label": night["label"], "generation": "0"})).run_id

    def _run(self, run_id):
        if not canonical_job_run_id(str(run_id)):
            raise ValueError("not a job run id")
        run = self._ask(lambda: self._client.jobs.get_run(run_id=int(run_id), include_history=True), PATIENCE)
        if run.job_id != self._id():
            raise RuntimeError("the run belongs to another job")
        return run

    @staticmethod
    def _latest(run):
        """The last attempt of every task, in the order of the job."""
        found = {}
        for task in sorted(run.tasks or (), key=lambda item: item.attempt_number or 0):
            found[task.task_key] = task
        return sorted(found.values(), key=lambda item: item.start_time or 0)

    def result(self, run_id):
        """How the run ended, or None while it is active."""
        state = self._run(run_id).state
        return text(state.result_state) or "NONE" if text(state.life_cycle_state) in ENDED else None

    def wait(self, run_id):
        self.close()
        deadline = time.monotonic() + LONGEST_SECONDS
        while time.monotonic() < deadline:
            run = self._run(run_id)
            if text(run.state.life_cycle_state) in ENDED:
                failed = [task for task in self._latest(run) if text(task.state.result_state) in ("FAILED", "TIMEDOUT")]
                error = self._output(failed[0].run_id).error if failed else None
                return {"result": text(run.state.result_state), "failed": [task.task_key for task in failed],
                        "error": error or ""}
            self.pause(POLL_SECONDS)
        raise StepPaused("the job run has not ended yet; check it in the workspace, then repeat the command")

    def wait_for_task(self, run_id, key):
        """Until the task runs. Its environment may still start then."""
        self.close()
        deadline = time.monotonic() + LONGEST_SECONDS
        while time.monotonic() < deadline:
            run = self._run(run_id)
            states = {task.task_key: text(task.state.life_cycle_state) for task in run.tasks or ()}
            if states.get(key) == "RUNNING":
                return
            if text(run.state.life_cycle_state) in ENDED or states.get(key) in ENDED:
                raise RuntimeError("the task ended before it could be cancelled")
            self.pause(5)
        raise StepPaused("the task has not started yet; check it in the workspace, then repeat the command")

    def cancel(self, run_id):
        self._run(run_id)
        self._ask(lambda: self._client.jobs.cancel_run(run_id=int(run_id)))
        return self.wait(run_id)

    @staticmethod
    def _repairs(run):
        return [item.id for item in run.repair_history or () if text(item.type) == "REPAIR"]

    def repair_count(self, run_id):
        return len(self._repairs(self._run(run_id)))

    def repair(self, run_id):
        repairs = self._repairs(self._run(run_id))
        options = {"latest_repair_id": repairs[-1]} if repairs else {}
        try:
            self._ask(lambda: self._client.jobs.repair_run(run_id=int(run_id), rerun_all_failed_tasks=True, **options))
        except Exception:  # a repair has no key: a lost answer makes the SDK ask again, and that is refused
            if self.repair_count(run_id) == len(repairs):
                raise
        self.pause(POLL_SECONDS)

    def seconds(self, run_id):
        """Duration of the run, or of its last repair."""
        run = self._run(run_id)
        last = max(run.repair_history or (run,), key=lambda item: item.start_time)
        return round((last.end_time - last.start_time) / 1000)

    def _output(self, task_run_id):
        return self._ask(lambda: self._client.jobs.get_run_output(run_id=task_run_id))

    def output(self, run_id):
        found = []
        for task in self._run(run_id).tasks or ():
            result = self._output(task.run_id)
            found += [result.logs or "", result.error or "", result.error_trace or ""]
        return "\n".join(found)

    def statements(self, run_id):
        from databricks.sdk.service.sql import QueryFilter, TimeRange
        run, found, token = self._run(run_id), [], None
        tasks = {str(task.run_id): task.task_key for task in run.tasks or ()}
        window = QueryFilter(query_start_time_range=TimeRange(start_time_ms=run.start_time, end_time_ms=run.end_time))
        while True:
            page = self._ask(lambda: self._client.query_history.list(
                filter_by=window, max_results=1000, page_token=token))
            for query in page.res or ():
                job = getattr(query.query_source, "job_info", None)
                task = tasks.get(str(getattr(job, "job_task_run_id", None)))
                if task:
                    found.append({"task": task, "text": query.query_text or "", "start_ms": query.query_start_time_ms,
                                  "end_ms": query.query_end_time_ms or query.query_start_time_ms})
            token = page.next_page_token
            if not token:
                return found

    # ----- files and status --------------------------------------------------------------------

    def volume_exists(self):
        name = monitoring.VOLUME.strip("/").split("/")[1:]
        return self._ask(lambda: self._client.volumes.read(".".join(name))).name == name[-1]

    def latest_health(self):
        return self._ask(lambda: self._client.files.download(monitoring.LATEST).contents.read()).decode("utf-8")

    def status(self):
        self.job(), self.latest_health()  # the checker reports a missing answer like a bad state
        return ops_status.inspect_status(self._client, self.now(), expect_paused=True)
