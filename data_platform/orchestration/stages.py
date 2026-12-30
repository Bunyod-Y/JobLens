"""The six tasks of the nightly job. Each is safe to run again with the same parameters.

Services are called unchanged. Whether a stage succeeded is read from the run row
the service wrote, never from its return value: a recovered run whose permission
was lost returns BLOCKED while its row stays RUNNING.
"""
from dataclasses import dataclass
from datetime import date, datetime, timezone
import tempfile
from pathlib import Path
from typing import Callable

from . import state as st, termination as tm
from .context import (DICTIONARY_VERSION, LOOKBACK_DAYS, PIPELINE, SNAPSHOT_TTL, STAGES,
                      ScopeNotConfigured, configured_scope, gold_dates, require_current, stage_run_id)
from .synthetic import adapter as synthetic_adapter


class Refused(RuntimeError):
    """The execution must not run now. An operator or a later start decides what happens."""


class StageUnfinished(RuntimeError):
    """The stage run is still open. The same task can continue it."""


class StageFailed(RuntimeError):
    """The stage run is terminal without success. A new generation is needed."""


class ExecutionIncomplete(RuntimeError):
    """Raised by the closing task so that the job run fails and alerts."""


# ----- services ----------------------------------------------------------------------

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


def _rehearse(run_id):
    """Publish into a temporary folder through the publisher's test channel only.

    The adapters and their state disappear with the task. This proves that the
    snapshot can be exported, authorized, verified and activated, nothing more.
    """
    from data_platform.publishing.authorization import SYNTHETIC_SOURCE_POLICY, Channel
    from data_platform.publishing.guard import LocalPublisherGuard
    from data_platform.publishing.publisher import SnapshotPublisher
    from data_platform.publishing.registry import LocalPublicationRegistry
    from data_platform.publishing.spark_adapters import SparkGoldSnapshotSource, SparkPermissionAuthority
    from data_platform.publishing.storage import LocalSnapshotStorage

    with tempfile.TemporaryDirectory(prefix="joblens-rehearsal-") as folder:
        root = Path(folder)
        registry = LocalPublicationRegistry(root / "registry")
        publisher = SnapshotPublisher(
            gold=SparkGoldSnapshotSource(), authority=SparkPermissionAuthority(),
            storage=LocalSnapshotStorage(root / "site"), registry=registry,
            guard=LocalPublisherGuard.provision(root / "guard"),
            source_policy=SYNTHETIC_SOURCE_POLICY, channel=Channel.TEST, ttl=SNAPSHOT_TTL)
        result = publisher.publish(run_id)
        record = registry.get(result.snapshot_id)
        return {"snapshot_id": result.snapshot_id, "status": result.status, "durable": False,
                "published_at": record.published_at, "expires_at": record.expires_at,
                "record_count": record.record_count, "artifacts": result.artifacts}


@dataclass(frozen=True)
class Services:
    ingest: Callable = _run_ingestion
    silver: Callable = _run_silver
    gold: Callable = _build_gold
    gold_ready: Callable = _gold_ready
    rehearse: Callable = _rehearse
    termination: Callable = tm.verify
    adapter: Callable = synthetic_adapter
    clock: Callable = lambda: datetime.now(timezone.utc)


# ----- shared steps --------------------------------------------------------------------

def _bronze_config(scope):
    return {"pipeline_name": "nightly_bronze", "source_id": scope.source_id,
            "country_code": scope.country_code, "role_id": scope.role_id,
            "role_alias": scope.role_alias, "page_size": scope.page_size,
            "lookback_days": LOOKBACK_DAYS, "budget_identity": scope.budget_identity}


def _silver_config(scope):
    return {"pipeline_name": "nightly_silver", "source_id": scope.source_id,
            "country_code": scope.country_code, "dictionary_version": DICTIONARY_VERSION}


def _require_ended(store, services, job_run_id, what):
    """Refuse unless the job run is proven unable to write: ended, with every statement final.

    An operator statement fills only the two gaps the APIs leave. For a run that still
    exists it must be younger than the end of the run, or a repair may have come later.
    """
    try:
        evidence = services.termination(job_run_id)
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
        _require_ended(store, services, row.job_run_id, "it started this execution")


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
        _require_ended(store, services, guard.job_run_id, "it holds the orchestration guard")
    mine = (guard.execution_id, guard.job_run_id) == (execution.execution_id, execution.job_run_id)
    if not mine:
        guard = store.acquire(guard, execution.execution_id, execution.job_run_id)
    touched = []
    try:
        for job_run_id in sorted(before):  # again: a repair may have started since
            _require_ended(store, services, job_run_id, "it worked on this pipeline before")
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
            _require_ended(store, services, job_run_id, "it left an unfinished night")
    earlier.sort(key=lambda run: (owners[run["run_id"]].admission_sequence, STAGES.index(_stage_of(run))))
    for run in earlier:
        touched.append(run["run_id"])
        _finish_earlier_run(store, services, owners[run["run_id"]], run)
    for other in others:
        _close_earlier_night(store, other)
    _require_reviewed(store, scope)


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
                                   LOOKBACK_DAYS, execution.scope.page_size)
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
    row = _enter(store, services, execution)
    if row.status == st.COMPLETE:
        return row
    _require_success(store, "gold", row.gold_run_id)
    _require_usable_gold(store, services, row.gold_run_id)
    outcome = services.rehearse(row.gold_run_id)
    if outcome["status"] != "PUBLISHED":
        raise StageFailed(f"the publication rehearsal ended {outcome['status']}")
    return store.save(row, publication={**outcome, "run_id": row.gold_run_id})


def _verdict(store, services, row):
    """Status and reason of an execution, from durable evidence only.

    INTERRUPTED means unsettled: a recorded run is not terminal, or its first write was
    never seen, or Gold still holds its guard. Something may still write then.
    """
    recorded = [(stage, store.stage_run(row.run_id(stage))) for stage in STAGES if row.run_id(stage)]
    for stage, run in recorded:
        if run is None or run["status"] in st.UNFINISHED_RUNS:
            return st.INTERRUPTED, f"{stage}_{'unsettled' if run is None else 'unfinished'}"
    if row.gold_run_id is not None and store.gold_owner() == row.gold_run_id:
        return st.INTERRUPTED, "gold_ownership_unsettled"
    for stage, run in recorded:
        if run["status"] != "SUCCESS":
            return st.FAILED, f"{stage}_{run['status'].lower()}"
    for stage in STAGES:
        if row.run_id(stage) is None:
            return st.FAILED, f"{stage}_not_run"
    if services.gold_ready(row.gold_run_id) is not True:
        return st.FAILED, "gold_not_ready"
    if row.publication is None or row.publication.get("run_id") != row.gold_run_id:
        return st.FAILED, "publication_not_rehearsed"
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


TASKS = {task.__name__: task for task in (
    open_execution, ingest_bronze, transform_silver, build_gold, rehearse_publication,
    close_execution)}
