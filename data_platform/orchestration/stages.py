"""The six tasks of the nightly job. Each is safe to run again with the same parameters.

Services are called unchanged. Whether a stage succeeded is read from the run row
the service wrote, never from its return value: a recovered run whose permission
was lost returns BLOCKED while its row stays RUNNING.
"""
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
from threading import Thread
from time import sleep as _sleep
from typing import Callable

from data_platform.gold.context import snapshot_id
from . import state as st, termination as tm
from .context import (PIPELINE, SCHEDULE_OFFSET, SNAPSHOT_TTL, STAGES,
                      ScopeNotConfigured, configured_scope, gold_dates, require_current, stage_run_id)
from .synthetic import adapter as synthetic_adapter


HEALTH_SECONDS = 600  # far below the timeout of the closing task
RIGHTS_PAUSES, RIGHTS_PAUSE_SECONDS = 3, 10
STARTED, NOT_PUBLISHED = "STARTED", "NOT_PUBLISHED"  # own states of the recorded publication


class Refused(RuntimeError):
    """The execution must not run now. An operator or a later start decides what happens."""


class StageUnfinished(RuntimeError):
    """The stage run is still open. The same task can continue it."""


class StageFailed(RuntimeError):
    """The stage run is terminal without success. A new generation is needed."""


class ExecutionIncomplete(RuntimeError):
    """Raised by the closing task so that the job run fails and alerts."""


class HealthNotRecorded(RuntimeError):
    """The night is settled, but its health is not or only partly recorded."""


# ----- services ----------------------------------------------------------------------

def _adapter(scope, logical_date):
    if scope.source_id != "adzuna":
        return synthetic_adapter(scope, logical_date)
    from data_platform.ingestion.adzuna import adapter
    return adapter(_spark(), scope, logical_date, (datetime.now(timezone.utc) + SCHEDULE_OFFSET).date())


def _run_ingestion(adapter, config, run_id, run_mode):
    from data_platform.ingestion.ingestion_service import run_ingestion
    return run_ingestion(adapter, config, run_id=run_id, run_mode=run_mode)


def _run_silver(config, run_id, run_mode):
    from data_platform.silver.silver_service import run_silver_processing
    return run_silver_processing(config, run_id=run_id, run_mode=run_mode)


def _build_gold(run_id, **spec):
    from data_platform.gold.context import BuildSpec
    from data_platform.gold.gold_service import build_gold
    return build_gold(run_id, BuildSpec(**spec))


def _gold_ready(run_id):
    from data_platform.gold.gold_service import is_gold_ready
    return is_gold_ready(run_id)


def _spark():
    from pyspark.sql import SparkSession
    return SparkSession.getActiveSession()


class _PatientAuthority:
    """Asks an unanswered question about a right again, a few times per publication.

    Without an answer right after the activation the publisher withdraws the new snapshot, and
    then no snapshot is live. One failed read must not cause that. A denial is an answer.
    """

    def __init__(self, authority, sleep):
        self.authority, self.sleep, self.pauses = authority, sleep, RIGHTS_PAUSES

    def evaluate(self, source_id, permission_type, at):
        while True:
            try:
                return self.authority.evaluate(source_id, permission_type, at)
            except Exception:
                if not self.pauses:
                    raise
                self.pauses -= 1
                self.sleep(RIGHTS_PAUSE_SECONDS)


def _publish(run_id, clock=None, sleep=_sleep):
    """Publish the snapshot into the private tables through the channel of this environment.

    In production this is refused: no source is approved and the tables are not public storage.

    Repeating the call is safe: a live snapshot is confirmed, an interrupted publication
    continues from its record. While an earlier write may still land, the publisher keeps
    its guard, and this call is refused as busy. A failure carries ``settled``: True when
    every write of this call has a known outcome.
    """
    from data_platform.config import settings
    from data_platform.publishing.authorization import ADZUNA_SOURCE_POLICY, SYNTHETIC_SOURCE_POLICY, Channel
    from data_platform.publishing.delta_adapters import open_delta_control
    from data_platform.publishing.publisher import SnapshotPublisher
    from data_platform.publishing.spark_adapters import SparkGoldSnapshotSource, SparkPermissionAuthority

    test = settings.ENVIRONMENT == "test"
    control = open_delta_control(_spark(), clock)
    publisher = SnapshotPublisher(
        gold=SparkGoldSnapshotSource(), authority=_PatientAuthority(SparkPermissionAuthority(), sleep),
        storage=control.storage, registry=control.registry, guard=control.guard,
        source_policy=SYNTHETIC_SOURCE_POLICY if test else ADZUNA_SOURCE_POLICY,
        channel=Channel.TEST if test else Channel.PUBLIC, clock=clock,
        ttl=SNAPSHOT_TTL)
    try:
        result = publisher.publish(run_id)
    except Exception as failure:
        # The type of the failure does not tell: the publisher reports the first cause, also
        # when a later write, for example of the FAILED status, was lost.
        failure.settled = not any(
            part.open_writes for part in (control.storage, control.registry, control.guard))
        raise
    record = control.registry.get(result.snapshot_id)
    return {"snapshot_id": result.snapshot_id, "status": record.status, "durable": True,
            "published_at": record.published_at, "expires_at": record.expires_at,
            "record_count": record.record_count, "artifacts": result.artifacts}


def _publisher_holder():
    """Who owns the publisher guard, or None. Fails when a publication table is missing."""
    from data_platform.publishing.delta_adapters import open_delta_control
    owner = open_delta_control(_spark()).guard.inspect()["owner"]
    return None if owner is None else owner["holder"]


def _published(run_id, now):
    """Whether a reader gets the snapshot of this Gold run.

    True: published, not expired, not being withdrawn, and the stored pointer is exactly the
    registered one. False: there is no pointer, or it names another snapshot. None: the pointer
    names this snapshot or cannot be read, but not all of the above holds, for example because
    the publisher stopped between the pointer and the registry.
    """
    from data_platform.gold.context import snapshot_id
    from data_platform.publishing.canonical import epoch_micros, sha256_hex, utc_micros
    from data_platform.publishing.delta_adapters import open_delta_control
    from data_platform.publishing.errors import ObjectNotFound
    from data_platform.publishing.exporter import JsonSnapshotExporter
    from data_platform.publishing.registry import PUBLISHED
    from data_platform.publishing.storage import storage_key

    control, path = open_delta_control(_spark()), JsonSnapshotExporter.pointer_path
    try:
        pointer = control.storage.read(storage_key(path)).data
    except ObjectNotFound:
        return False
    try:
        if json.loads(pointer)["snapshot_id"] != snapshot_id(run_id):
            return False
    except (ValueError, KeyError, TypeError):
        return None
    record = control.registry.get(snapshot_id(run_id))
    exact = (record is not None and record.run_id == run_id and record.status == PUBLISHED
             and record.withdrawal is None and epoch_micros(now) < utc_micros(record.expires_at)
             and sha256_hex(pointer) == record.artifacts[path]["sha256"])
    return True if exact else None


def _stored_health(spark, report):
    """Which parts of a report can be read back. A part that cannot be read counts as missing."""
    from data_platform import monitoring
    from data_platform.gold.inputs import table
    body, found = json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False), []
    try:
        rows = spark.sql(
            f"SELECT report_json FROM {table('metadata', 'operational_health')} WHERE execution_id = :execution "
            f"AND job_run_id = :job AND evaluated_at = CAST(:at AS TIMESTAMP)",
            args={"execution": report["execution_id"], "job": report["job_run_id"],
                  "at": report["evaluated_at"]}).collect()
        found += ["table"] if body in [row["report_json"] for row in rows] else []
    except Exception:
        pass
    try:
        with open(monitoring.LATEST, encoding="utf-8") as stream:
            found += ["latest file"] if stream.read() == body else []
    except OSError:
        pass
    return found


def _record_health(execution, job_run_id, clock=None):
    """Evaluate and store the health of a settled night. Reads evidence, never repairs.

    Runs in a thread with a time limit: a statement or volume that does not answer must not
    use up the time of the closing task, which would hide the failure of the night.
    """
    spark, results = _spark(), []  # the active session belongs to this thread

    def work():
        try:
            results.append((_health_report(spark, execution, job_run_id, clock), None))
        except BaseException as failure:
            results.append((None, failure))
    thread = Thread(target=work, daemon=True)
    thread.start()
    thread.join(HEALTH_SECONDS)
    if not results:
        raise HealthNotRecorded(f"the health was not recorded within {HEALTH_SECONDS} seconds")
    status, failure = results[0]
    if failure is not None:
        raise failure
    return status


def _health_report(spark, execution, job_run_id, clock):
    from data_platform.monitoring.health import evaluate, record
    report = evaluate(spark, scope_id=execution.scope.scope_id, execution_id=execution.execution_id,
                      job_run_id=job_run_id, now=clock() if clock else datetime.now(timezone.utc))
    failure = None
    try:
        record(spark, report)
    except Exception as exc:
        failure = exc
    found = _stored_health(spark, report)
    print(json.dumps({"health": report["status"], "evaluated_at": report["evaluated_at"], "stored": found}))
    if failure is not None or len(found) != 2:
        raise HealthNotRecorded(f"health {report['status']} of {report['evaluated_at']} is not completely "
                                f"recorded; found: {', '.join(found) or 'nothing'}") from failure
    return report["status"]


@dataclass(frozen=True)
class Services:
    ingest: Callable = _run_ingestion
    silver: Callable = _run_silver
    gold: Callable = _build_gold
    gold_ready: Callable = _gold_ready
    publish: Callable = _publish
    publisher_holder: Callable = _publisher_holder
    published: Callable = _published
    health: Callable = _record_health
    termination: Callable = tm.verify
    adapter: Callable = _adapter
    clock: Callable = lambda: datetime.now(timezone.utc)


# ----- shared steps --------------------------------------------------------------------

def _bronze_config(scope):
    return {"pipeline_name": "nightly_bronze", "source_id": scope.source_id,
            "country_code": scope.country_code, "role_id": scope.role_id,
            "role_alias": scope.role_alias, "page_size": scope.page_size,
            "lookback_days": scope.lookback_days, "budget_identity": scope.budget_identity}


def _silver_config(scope):
    return {"pipeline_name": "nightly_silver", "source_id": scope.source_id,
            "country_code": scope.country_code, "dictionary_version": scope.dictionary_version}


def _require_ended(store, services, execution, job_run_id, what):
    """Refuse unless the job run is proven unable to write: ended, with every statement final.

    An operator statement fills only the two gaps the APIs leave. For a run that still
    exists it must be younger than the end of the run, or a repair may have come later.
    """
    try:
        evidence = services.termination(job_run_id, checker=execution.job_run_id)
    except Exception as exc:
        raise Refused(f"no termination evidence for job run {job_run_id} ({what})") from exc
    if type(evidence) is not tm.Evidence:
        raise Refused(f"no termination evidence for job run {job_run_id} ({what})")
    if evidence.proven:
        return
    statement = store.termination_statement(job_run_id)
    if statement is not None and (
            evidence.job == tm.NOT_FOUND
            or (evidence.job == tm.TERMINATED and evidence.statements == tm.UNVERIFIED
                and type(evidence.ended_at_us) is int and statement["at_us"] > evidence.ended_at_us)):
        return
    raise Refused(f"job run {job_run_id} is not proven to have ended ({what}): {evidence.detail}")


def _stage_of(run):
    return run["role_id"] if run["role_id"] in ("silver", "gold") else "bronze"


def _finish_earlier_run(store, services, owner, run):
    """Continue an interrupted Bronze or Silver run of an earlier night to its end."""
    scope = configured_scope(owner.scope_id)
    if _stage_of(run) == "bronze":
        services.ingest(services.adapter(scope, date.fromisoformat(owner.logical_date)),
                        _bronze_config(scope), run["run_id"], "RECOVERY")
    else:
        services.silver(_silver_config(scope), run["run_id"], "RECOVERY")
    if store.stage_run(run["run_id"])["status"] in st.UNFINISHED_RUNS:
        raise StageUnfinished(f"run {run['run_id']} of an earlier night is still unfinished")


def _close_earlier_night(store, other):
    """RECOVERED_DATA_ONLY claims verified data. Anything less is an ordinary failed night."""
    reason = None if other.bronze_run_id else "bronze_not_run"
    for stage in ("bronze", "silver"):
        run_id = other.run_id(stage)
        if reason or run_id is None:
            continue
        run = store.stage_run(run_id)
        if run is None or run["status"] != "SUCCESS":
            reason = f"{stage}_{'not_run' if run is None else run['status'].lower()}"
        elif not store.checks_passed(run_id, stage):
            reason = f"{stage}_checks_not_proven"
    store.save(other, status=st.FAILED if reason else st.RECOVERED_DATA_ONLY, error_code=reason)


def _admitted(store, execution):
    """The row when this job run already holds an open execution, else None."""
    row, guard = store.find(execution.execution_id), store.guard()
    if (row is not None and row.status == st.OPEN and row.job_run_id == execution.job_run_id
            and (guard.execution_id, guard.job_run_id) == (execution.execution_id, execution.job_run_id)):
        return row
    return None


def _check_resumable(store, services, execution, row):
    if row is None:
        require_current(execution, services.clock())
        return
    if row.status == st.RECOVERED_DATA_ONLY:
        raise Refused("a later night already took over this execution")
    if store.has_later(row):
        raise Refused("a later execution exists; an older night is never resumed after it")
    if row.config_sha256 != execution.scope.digest():
        raise Refused("the scope configuration changed since this execution started")
    if row.job_run_id != execution.job_run_id:
        _require_ended(store, services, execution, row.job_run_id, "it started this execution")


def open_execution(store, services, execution):
    """Admit one execution and settle what earlier nights left unfinished.

    The guard is given up again only when this attempt certainly left nothing behind:
    it took the guard itself, and every earlier run it touched is terminal.
    """
    row = store.find(execution.execution_id)
    if row is not None and row.status == st.COMPLETE:
        return row  # a replay of a finished night writes nothing
    _check_resumable(store, services, execution, row)
    previous = guard = store.guard()
    # Tasks of one job run are sequential, so only other job runs need proof that they ended.
    before = {guard.job_run_id, row.job_run_id if row else None} - {None, execution.job_run_id}
    if not guard.free and guard.job_run_id in before:
        _require_ended(store, services, execution, guard.job_run_id, "it holds the orchestration guard")
    mine = (guard.execution_id, guard.job_run_id) == (execution.execution_id, execution.job_run_id)
    if not mine:
        guard = store.acquire(guard, execution.execution_id, execution.job_run_id)
    touched = []
    try:
        for job_run_id in sorted(before):  # again: a repair may have started since
            _require_ended(store, services, execution, job_run_id, "it worked on this pipeline before")
        _settle_earlier_nights(store, services, execution, row, touched)
    except Refused:
        if touched:  # every one of them ended, or the exception would not be a refusal
            store.release(guard)
        elif not mine and previous.free:
            store.release(guard)
        elif not mine:
            store.hand_back(guard, previous)
        # else: an earlier attempt of this job run took the guard and may have left something
        raise
    if row is None:
        return store.create(st.ExecutionRow(
            execution_id=execution.execution_id, pipeline_name=PIPELINE,
            scope_id=execution.scope.scope_id, logical_date=execution.logical_date.isoformat(),
            label=execution.label, status=st.OPEN, job_run_id=execution.job_run_id,
            code_commit=execution.code_commit, config_sha256=execution.scope.digest(),
            admission_sequence=guard.generation))
    return store.save(row, status=st.OPEN, job_run_id=execution.job_run_id,
                      code_commit=execution.code_commit, error_code=None)


def _settle_earlier_nights(store, services, execution, row, touched):
    scope = execution.scope
    if store.gold_owner() is not None:
        raise Refused("the Gold writer guard is held; follow the Gold ownership runbook")
    _require_free_publisher(services)
    unfinished = [other for other in store.unfinished() if other.execution_id != execution.execution_id]
    own = {row.run_id(stage) for stage in STAGES} if row else set()
    earlier = [run for run in store.open_runs(scope) if run["run_id"] not in own]
    owners = {}
    for run in earlier:  # check all of them before touching any
        owner = store.find_by_run(run["run_id"])
        if owner is None:
            raise Refused(f"unfinished run {run['run_id']} was not started by this pipeline")
        if _stage_of(run) == "gold":
            raise Refused(f"Gold run {run['run_id']} is unfinished and is never taken over")
        owners[run["run_id"]] = owner
    for other in (*unfinished, *owners.values()):
        try:
            current = configured_scope(other.scope_id)
        except ScopeNotConfigured as exc:
            raise Refused(f"night {other.execution_id} is unfinished, but its {exc}") from exc
        if other.config_sha256 != current.digest():
            raise Refused("the scope configuration changed since an unfinished night started")
    others = [other for other in unfinished if other.scope_id == scope.scope_id]
    for job_run_id in sorted({other.job_run_id for other in (*others, *owners.values())}):
        if job_run_id != execution.job_run_id:
            _require_ended(store, services, execution, job_run_id, "it left an unfinished night")
    earlier.sort(key=lambda run: (owners[run["run_id"]].admission_sequence, STAGES.index(_stage_of(run))))
    for run in earlier:
        touched.append(run["run_id"])
        _finish_earlier_run(store, services, owners[run["run_id"]], run)
    for other in others:
        _close_earlier_night(store, other)
    _require_reviewed(store, scope)


def _require_free_publisher(services):
    """A publication whose writes may still land is never taken over, like a Gold build. Also
    stops a night that could not publish before it uses any compute for its data."""
    try:
        holder = services.publisher_holder()
    except Exception as exc:
        raise Refused("the publication tables cannot be read; is setup script 19 applied?") from exc
    if holder is not None:
        raise Refused(f"the publisher guard is held by {holder}; follow the publisher ownership runbook")


def _require_reviewed(store, scope):
    waiting = store.unreviewed_failures(scope)
    if waiting:
        raise Refused("a critical Bronze quality failure awaits review: " + ", ".join(waiting))


def _enter(store, services, execution):
    """Every stage needs admission. A repaired job run skips the opening task, so ask again.

    Only the opening task starts a night. A repair with another label or date would
    otherwise begin a night in the middle and give up the one being repaired.
    """
    row = _admitted(store, execution)
    if row is None:
        if store.find(execution.execution_id) is None:
            raise Refused("this execution was never opened; start a new job run instead of a repair")
        row = open_execution(store, services, execution)
    return row


def _select_run(store, execution, row, stage):
    """The run id this stage must use, recorded before the service is called."""
    run_id = row.run_id(stage)
    generation = row.generations.get(stage, 0)
    if run_id is not None:
        run = store.stage_run(run_id)
        if run is None or run["status"] in st.UNFINISHED_RUNS:
            return row, run_id  # the first call was lost, or continue
        if run["status"] == "SUCCESS" and not (
                stage == "bronze" and execution.generation > generation
                and not store.requests_complete(run_id, row.plan, execution.scope)):
            return row, run_id  # replay; only Bronze evidence that Gold cannot use is replaced
        _require_reviewed(store, execution.scope)
        if execution.generation <= generation:
            raise StageFailed(f"{stage} run {run_id} ended {run['status']} ({run['error_code']}); "
                              "repair with a higher generation once the cause is fixed")
    generation = execution.generation
    run_id = stage_run_id(row.execution_id, stage, generation)
    row = store.save(row, **{f"{stage}_run_id": run_id,
                             "generations": {**row.generations, stage: generation}})
    return row, run_id


def _require_success(store, stage, run_id):
    run = None if run_id is None else store.stage_run(run_id)
    if run is None:
        raise StageUnfinished(f"{stage} has no run")
    if run["status"] in st.UNFINISHED_RUNS:
        raise StageUnfinished(f"{stage} run {run_id} is still {run['status']}")
    if run["status"] != "SUCCESS":
        raise StageFailed(f"{stage} run {run_id} ended {run['status']} ({run['error_code']})")
    return run


# ----- tasks ---------------------------------------------------------------------------

def ingest_bronze(store, services, execution):
    row = _enter(store, services, execution)
    if row.status == st.COMPLETE:
        return row
    adapter = services.adapter(execution.scope, execution.logical_date)

    def plan(run_id=None):
        found = adapter.plan_pages(execution.scope.country_code, execution.scope.role_alias,
                                   execution.scope.lookback_days, execution.scope.page_size)
        body = {"run_id": run_id, "pages": found.pages, "total": found.total_available}
        if not st.valid_plan(body):
            raise StageFailed("the source reported no usable page plan")
        return body

    plan()  # before a run id is recorded: without a usable plan nothing is started
    row, run_id = _select_run(store, execution, row, "bronze")
    before = plan(run_id)
    if row.plan is None or row.plan["run_id"] != run_id:
        row = store.save(row, plan={**before, "stable": None})
    services.ingest(adapter, _bronze_config(execution.scope), run_id, execution.run_mode)
    _require_success(store, "bronze", run_id)
    if store.checkpoint_run(execution.scope.scope_id) != run_id:
        raise StageFailed("the Bronze checkpoint does not name this run")
    # The total is stable when the source reports the same plan before and after the fetch.
    stable = {**row.plan, "stable": None} == {**plan(run_id), "stable": None} == {**before, "stable": None}
    row = store.save(row, plan={**row.plan, "stable": stable})
    if not store.requests_complete(run_id, row.plan, execution.scope):
        # Before Silver: Gold needs a Silver run that started after its Bronze run ended.
        raise StageFailed(f"bronze run {run_id} kept its data, but its request manifest does not prove "
                          "the page plan, so Gold cannot use it; repair with a higher generation")
    return row


def transform_silver(store, services, execution):
    row = _enter(store, services, execution)
    if row.status == st.COMPLETE:
        return row
    _require_success(store, "bronze", row.bronze_run_id)
    row, run_id = _select_run(store, execution, row, "silver")
    services.silver(_silver_config(execution.scope), run_id, execution.run_mode)
    _require_success(store, "silver", run_id)
    return row


def _gold_spec(store, row, scope):
    bronze = _require_success(store, "bronze", row.bronze_run_id)
    silver = _require_success(store, "silver", row.silver_run_id)
    if row.plan is None or row.plan["run_id"] != row.bronze_run_id or row.plan["stable"] is None:
        raise StageUnfinished("the page plan of the Bronze run is not recorded")
    return dict(gold_dates(bronze["started_us"]), bronze_run_id=row.bronze_run_id,
                silver_run_id=row.silver_run_id, dictionary_version=silver["dictionary_version"],
                source_id=scope.source_id, country_code=scope.country_code, role_id=scope.role_id,
                planned_pages=row.plan["pages"], source_reported_total=row.plan["total"],
                stable_total=row.plan["stable"])


def _require_usable_gold(store, services, run_id):
    run = store.stage_run(run_id)
    if run is not None and run["status"] == "SUCCESS" and services.gold_ready(run_id) is not True:
        raise StageFailed(f"gold run {run_id} succeeded but is not ready; if this persists, for example "
                          "after a permission got a new version, start the job with a new label")


def build_gold(store, services, execution):
    row = _enter(store, services, execution)
    if row.status == st.COMPLETE:
        return row
    spec = _gold_spec(store, row, execution.scope)
    row, run_id = _select_run(store, execution, row, "gold")
    _require_usable_gold(store, services, run_id)
    services.gold(run_id, **spec)
    _require_success(store, "gold", run_id)
    _require_usable_gold(store, services, run_id)
    return row


def rehearse_publication(store, services, execution):
    """Publish durably, but only into private test tables: a rehearsal of a public release."""
    row = _enter(store, services, execution)
    if row.status == st.COMPLETE:
        return row
    _require_success(store, "gold", row.gold_run_id)
    _require_usable_gold(store, services, row.gold_run_id)
    # Recorded first. Only a success or a failure without open writes replaces it, so a crash,
    # an interruption or an unknown answer leaves the night unsettled. A refusal of a later
    # attempt says nothing about the writes of an earlier one.
    unsettled = row.publication is not None and row.publication.get("status") == STARTED
    if not unsettled or row.publication["run_id"] != row.gold_run_id:
        row = store.save(row, publication={"run_id": row.gold_run_id, "status": STARTED})
    try:
        outcome = services.publish(row.gold_run_id)
        if outcome["status"] != "PUBLISHED" or outcome.get("durable") is not True:
            raise StageFailed(f"the publication ended {outcome['status']}")
    except Exception as exc:
        try:
            if (not unsettled and (isinstance(exc, StageFailed) or getattr(exc, "settled", False) is True)
                    and services.published(row.gold_run_id, services.clock()) is False):
                store.save(row, publication={"run_id": row.gold_run_id, "status": NOT_PUBLISHED})
        except Exception as other:  # the night then stays unsettled
            exc.add_note(f"In addition, the outcome was not recorded: {type(other).__name__}: {other}")
        raise
    return store.save(row, publication={**outcome, "run_id": row.gold_run_id})


def _verdict(store, services, row):
    """Status and reason of an execution, from durable evidence only.

    INTERRUPTED means unsettled: a recorded run is not terminal, or its first write was
    never seen, or Gold or the publication of this night still holds its guard. Something
    may still write then.
    """
    recorded = [(stage, store.stage_run(row.run_id(stage))) for stage in STAGES if row.run_id(stage)]
    for stage, run in recorded:
        if run is None or run["status"] in st.UNFINISHED_RUNS:
            return st.INTERRUPTED, f"{stage}_{'unsettled' if run is None else 'unfinished'}"
    if row.gold_run_id is not None and store.gold_owner() == row.gold_run_id:
        return st.INTERRUPTED, "gold_ownership_unsettled"
    if row.gold_run_id is not None and services.publisher_holder() == f"publish:{snapshot_id(row.gold_run_id)}":
        return st.INTERRUPTED, "publication_ownership_unsettled"
    if row.publication is not None and row.publication.get("status") == STARTED:
        return st.INTERRUPTED, "publication_unsettled"
    for stage, run in recorded:
        if run["status"] != "SUCCESS":
            return st.FAILED, f"{stage}_{run['status'].lower()}"
    for stage in STAGES:
        if row.run_id(stage) is None:
            return st.FAILED, f"{stage}_not_run"
    if services.gold_ready(row.gold_run_id) is not True:
        return st.FAILED, "gold_not_ready"
    if row.publication is None or (row.publication.get("run_id"), row.publication.get("status")) != (
            row.gold_run_id, "PUBLISHED"):
        return st.FAILED, "publication_not_rehearsed"
    if services.published(row.gold_run_id, services.clock()) is not True:
        return st.FAILED, "publication_not_live"
    return st.COMPLETE, None


def close_execution(store, services, execution):
    """Always runs last. Fails unless the night is complete, so that the job run fails too.

    An interrupted night keeps the guard. Its own job run can continue by a repair. Any
    other job run needs proof that this one can no longer write.
    """
    row = store.find(execution.execution_id)
    if (row is not None and row.status in (st.OPEN, st.INTERRUPTED, st.FAILED)
            and row.job_run_id == execution.job_run_id and _admitted(store, execution) is None
            and _verdict(store, services, row)[0] == st.COMPLETE):
        # Closed too early, for example while readiness could not be read. Nothing else of
        # this night needs to run again, so a repair of this task alone must be enough.
        row = open_execution(store, services, execution)
    guard = store.guard()
    held = (guard.execution_id, guard.job_run_id) == (execution.execution_id, execution.job_run_id)
    judged = held and row is not None and row.status == st.OPEN and row.job_run_id == execution.job_run_id
    if judged:
        status, reason = _verdict(store, services, row)
        row = store.save(row, status=status, error_code=reason)
    # Ownership ends only with a settled outcome. Without a row the opening task stopped
    # between admission and its first record, possibly while finishing an earlier run.
    if (held and row is not None and row.status in (st.COMPLETE, st.FAILED)
            and (judged or not store.open_runs(execution.scope))):
        store.release(guard)
    if row is None:
        raise ExecutionIncomplete("the execution was not opened" + (
            "; it keeps the guard because its outcome is unknown" if held else ""))
    if row.status != st.COMPLETE:
        raise ExecutionIncomplete(f"the execution is {row.status} ({row.error_code})")
    return row


def close_night(store, services, execution):
    """The closing task: settle the night, then record its health.

    Health is part of this task and not a task of its own. Databricks judges a job run by
    its last task, so a separate health task that succeeds would hide a failed night. A
    failure of the night stays the reported failure and is printed before the health is
    recorded. Health alone can only add a failure.
    """
    row = failure = None
    try:
        row = close_execution(store, services, execution)
    except Exception as exc:
        failure = exc
        print(f"closing the night failed: {type(exc).__name__}: {exc}", flush=True)
    if row is not None and row.job_run_id != execution.job_run_id:
        return row  # a replay of a complete night of another job run writes nothing
    try:
        # The health belongs to the job run that owns the night, also when this start was refused.
        known = store.find(execution.execution_id) if row is None else row
        services.health(execution, known.job_run_id if known else execution.job_run_id)
    except Exception as exc:
        if failure is None:
            raise
        failure.add_note(f"In addition, the health of the night was not recorded: {type(exc).__name__}: {exc}")
    except BaseException as exc:  # interrupted from outside: that wins, but it names the cause
        raise exc from failure
    if failure is not None:
        raise failure
    return row


TASKS = {**{task.__name__: task for task in (
    open_execution, ingest_bronze, transform_silver, build_gold, rehearse_publication)},
    "close_execution": close_night}
