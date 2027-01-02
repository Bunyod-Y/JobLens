"""Inspect nightly recovery evidence. Writes require explicit approval and a private receipt."""
import argparse
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from itertools import islice
import json
from pathlib import Path
import re
import sys
import time
from types import SimpleNamespace
from uuid import UUID, uuid4

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_platform.gold import inputs, ownership
from data_platform.gold.context import snapshot_id
from data_platform.orchestration import context, state, termination as tm
from data_platform.publishing import delta_adapters as delta
from data_platform.publishing.canonical import epoch_micros, sha256_hex, utc_micros
from data_platform.publishing.errors import ObjectNotFound
from data_platform.publishing.exporter import JsonSnapshotExporter, POINTER_PATH
from data_platform.publishing.storage import storage_key
from tools import ops_status as status

WAIT = "Wait, then run inspect again."
PAUSE = "Pause the schedule and call the Driver."
OPEN = (state.OPEN, state.INTERRUPTED)
DEAD = {"FAILED", "EXPIRED", "REVOKED", "SUPERSEDED"}
SCOPE, = context.SCOPES.values()


class Refusal(Exception):
    """Only fixed, public messages may reach the console."""


class OtherJob(Refusal):
    pass


def report(*parts):
    text = " ".join(map(str, parts))
    try:
        print(text)
    except UnicodeEncodeError:
        print(text.encode("ascii", "backslashreplace").decode("ascii"))


def require(condition, message):
    if not condition:
        raise Refusal(message)


def now():
    return datetime.now(timezone.utc)


def client_for(profile):
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient(profile=profile)


def connect(profile):
    from databricks.connect import DatabricksSession
    return DatabricksSession.builder.profile(profile).serverless().create()


@contextmanager
def session(profile):
    spark = connect(profile)
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        yield spark
    finally:
        try:
            spark.stop()
        except BaseException as exc:
            report("Session stop failed", type(exc).__name__)


def job_id(jobs):
    matches = list(islice(jobs.list(name=status.JOB), 2))
    require(len(matches) == 1 and type(matches[0].job_id) is int and matches[0].job_id > 0,
            "job missing or ambiguous")
    return matches[0].job_id


def active(jobs, job):
    return any(True for _ in jobs.list_runs(job_id=job, active_only=True))


def repairs(run):
    result = []
    for item in run.repair_history or ():
        kind = status.value(item.type)
        require(kind in ("ORIGINAL", "REPAIR"), "ambiguous repair history")
        if kind == "REPAIR":
            require(type(getattr(item, "id", None)) is int and item.id > 0, "missing repair id")
            result.append(item)
    return result


def lookup(jobs, job, number):
    from databricks.sdk.errors import NotFound
    require(tm.canonical_job_run_id(number), "invalid job run")
    try:
        run = jobs.get_run(run_id=int(number), include_history=True)
    except NotFound:
        return None
    except Exception as exc:
        raise Refusal(f"Jobs get_run unavailable ({type(exc).__name__})") from None
    if run.job_id != job:
        raise OtherJob("other job: run belongs to a different job ID")
    require(type(run.run_id) is int and run.run_id == int(number), "other job or run")
    require(not getattr(run, "next_page_token", None), "incomplete run history")
    return run


def attempts(run):
    for task in run.tasks or ():
        start = getattr(task, "start_time", None)
        end = getattr(task, "end_time", None)
        yield (getattr(task, "task_key", None), start if type(start) is int else None,
               end if type(end) is int else None, tm._started(task))


def history(run):
    if run is None:
        return None
    return (tm._job(run, str(run.run_id)), tuple((item.id, item.end_time) for item in repairs(run)),
            tuple(attempts(run)))


def evidence(client, number):
    answer = tm.verify(number, client=client)
    report(answer.job, answer.statements, answer.detail)
    return answer


def eligible(answer):
    return (answer.job == tm.NOT_FOUND or
            (answer.job == tm.TERMINATED and answer.statements == tm.UNVERIFIED
             and type(answer.ended_at_us) is int))


def proven(answer, statement):
    """Same two exceptions as stages._require_ended, without a checking job."""
    return answer.proven or (statement is not None and eligible(answer) and (
        answer.job == tm.NOT_FOUND or statement["at_us"] > answer.ended_at_us))


def guard_covered(guard, answer, statement, run, kind):
    if answer.job == tm.NOT_FOUND:
        cutoff = statement and statement.get("at_us")
        return type(cutoff) is int and guard.acquired <= cutoff
    # A later repair can extend the run past an unrelated acquisition.
    task_key = {"gold": "build_gold", "publisher": "rehearse_publication"}[kind]
    # Skipped tasks are listed too, with start 0 or with equal times. They never took a guard.
    return any(key == task_key and started and start and end and 0 < start <= end
               and start * 1000 <= guard.acquired <= end * 1000
               for key, start, end, started in attempts(run))


def observed_run(client, job, number):
    """Reject inconsistent Jobs reads even when verify retains an earlier answer.

    The deployed verifier deliberately keeps an earlier terminal state across
    retries. An operator action also needs an unchanged job and repair history.
    """
    from databricks.sdk.errors import NotFound
    run = lookup(client.jobs, job, number)
    seen = history(run)
    consistent = True

    def get_run(**options):
        nonlocal consistent
        try:
            current = client.jobs.get_run(**options)
            if current.job_id != job or current.run_id != int(number) or history(current) != seen:
                consistent = False
            return current
        except NotFound:
            if run is not None:
                consistent = False
            raise
        except Exception:
            consistent = False
            raise

    checked = SimpleNamespace(jobs=SimpleNamespace(get_run=get_run), query_history=client.query_history)
    answer = evidence(checked, number)
    require(consistent and (run is None) == (answer.job == tm.NOT_FOUND), "Jobs answer changed or unavailable")
    return run, seen, answer


def checked_run(client, job, number):
    run, seen, answer = observed_run(client, job, number)
    require(answer.proven or eligible(answer), "termination evidence unavailable or active")
    if run is not None:
        require(tm._job(run, number).job == tm.TERMINATED, "run state ambiguous")
    return run, seen, answer


@dataclass(frozen=True)
class Guard:
    generation: int
    holder: str
    acquired: int
    token: str = field(repr=False)
    identity: tuple = None

    def acquired_utc(self):
        instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=self.acquired)
        return instant.isoformat().replace("+00:00", "Z")

    def gold_id(self, kind):
        if kind == "gold":
            snapshot_id(self.holder)
            return self.holder
        require(re.fullmatch(r"publish:gold_[0-9a-f]{32}", self.holder), PAUSE)
        return str(UUID(self.holder[-32:]))


def read_guard(spark, kind):
    if kind == "publisher":
        seen = delta.DeltaPublisherGuard(spark).inspect()
        owner = seen["owner"] or {}
        return Guard(seen["generation"], owner.get("holder"), owner.get("acquired_at_us"), owner.get("token"))
    identity = ownership._target(spark)
    rows = spark.sql("SELECT resource, generation, owner, run_id, unix_micros(acquired_at) AS acquired "
                     f"FROM {identity[0]} LIMIT 2").collect()
    require(len(rows) == 1 and rows[0]["resource"] == "gold", "invalid Gold singleton")
    row = rows[0]
    guard = Guard(row["generation"], row["run_id"], row["acquired"], row["owner"], identity)
    require(type(guard.generation) is int and guard.generation >= 0 and
            ((guard.holder is None and guard.token is None and guard.acquired is None) or
             (bool(guard.holder) and type(guard.acquired) is int and
              re.fullmatch("[a-f0-9]{32}", guard.token or ""))), "invalid Gold owner")
    return guard


def owner(store, guard, kind):
    try:
        run_id = guard.gold_id(kind)
        row = store.find_by_run(run_id)
    except (ValueError, state.StateConflict):
        raise Refusal(PAUSE) from None
    require(row and row.gold_run_id == run_id and row.scope_id == SCOPE.scope_id, PAUSE)
    return row


def newest(spark, store):
    table = inputs.table("metadata", "pipeline_executions")
    rows = spark.sql(f"SELECT execution_id, admission_sequence FROM {table} WHERE scope_id = :scope "
                     "ORDER BY admission_sequence DESC LIMIT 2", args={"scope": SCOPE.scope_id}).collect()
    if not rows:
        return None
    require(len(rows) == 1 or rows[0]["admission_sequence"] > rows[1]["admission_sequence"],
            "ambiguous night order")
    row = store.find(rows[0]["execution_id"])
    require(row and row.admission_sequence == rows[0]["admission_sequence"], "night changed")
    return row


def generation(store, row):
    require(set(row.generations) <= set(context.STAGES) and all(
        type(v) is int and 0 <= v <= 99 for v in row.generations.values()), "invalid stage generation")
    highest = max(row.generations.values(), default=0)
    for stage in context.STAGES:
        key = row.run_id(stage)
        if key is None:
            continue
        run = store.stage_run(key)
        if (run and run["status"] not in (*state.UNFINISHED_RUNS, "SUCCESS")) or (
                stage == "bronze" and not store.requests_complete(key, row.plan, SCOPE)):
            return highest + 1, True
    return highest, False


def parameters(row, gen):
    return dict(scope=row.scope_id, logical_date=row.logical_date, label=row.label, generation=str(gen))


def validate(params, number, execution_id):
    parsed = context.parse_execution(**params, job_run_id=number, code_commit="0" * 40)
    require(parsed.execution_id == execution_id, "night parameters disagree")
    return parsed


def command(profile, action, **payload):
    quoted = "'" + profile.replace("'", "''") + "'"
    body = json.dumps(payload, separators=(",", ":")).replace("'", "''")
    return f"PowerShell 7\ndatabricks jobs {action} --profile {quoted} --no-wait --json '{body}'"


def repair(profile, run, params, fix=False):
    payload = dict(run_id=run.run_id, rerun_all_failed_tasks=True)
    previous = repairs(run)
    if previous:
        payload["latest_repair_id"] = previous[-1].id
    return ("Fix the cause first. " if fix else "") + "Repair the same job run. " + command(
        profile, "repair-run", **payload, job_parameters=params)


def after_release(kind, profile, row, run, gen, dead):
    if kind == "gold" and run is None:
        return "Call the Driver."
    if kind == "publisher" and (dead or run is None):
        return "Do not repair. Wait or start today's night with a new label."
    return ("Repair is mandatory. " if kind == "gold" else "Wait or repair. ") + repair(
        profile, run, parameters(row, gen[0]), gen[1])


def is_dead(record, at):
    return bool(record and (record.status in DEAD or utc_micros(record.expires_at) <= epoch_micros(at)))


def quiet_check():
    local = now().astimezone(status.TASHKENT)
    require(not 300 <= local.hour * 60 + local.minute < 390, "quiet time in Tashkent")


def receipt_folder(args, approval):
    quiet_check()
    require(args.receipts, "receipts folder required")
    try:
        folder = Path(args.receipts).resolve(strict=True)
        require(folder.is_dir(), "receipts must be a folder")
        for parent in (folder, *folder.parents):
            try:
                (parent / ".git").lstat()
            except FileNotFoundError:
                continue
            raise Refusal("receipts inside a Git checkout")
    except OSError:
        raise Refusal("receipts folder unavailable") from None
    require(args.approval == approval, "missing or wrong approval")
    return folder


def complete_receipt(path, receipt):
    # Keep the flushed unknown receipt intact until its replacement is complete.
    temporary = path.with_suffix(".tmp")
    stream = temporary.open("x", encoding="utf-8")
    try:
        with stream:
            json.dump(receipt, stream, indent=2)
        # Windows can briefly deny replacement while the new receipt is open
        # in another process. Retry only the local rename, never the operation.
        for delay in (0.02, 0.05, 0.1):
            try:
                temporary.replace(path)
                return
            except PermissionError:
                time.sleep(delay)
        temporary.replace(path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def send(args, folder, receipt, write, success):
    """Remember the outcome across reporting, session cleanup and interrupts."""
    path = folder / (uuid4().hex + ".json")
    receipt.update(utc=now().isoformat(), result="unknown")
    try:
        stream = path.open("x", encoding="utf-8")
        try:
            with stream:
                json.dump(receipt, stream, indent=2)
                stream.flush()
        except BaseException:
            # Only an exclusive open that succeeded gives us a file to remove.
            path.unlink(missing_ok=True)
            raise
    except OSError:
        raise Refusal("cannot prepare receipt") from None
    with delta._unlogged():
        args.outcome = 2
        try:
            write()
        except BaseException as exc:
            receipt["error"] = type(exc).__name__
        else:
            args.outcome = 0
            receipt["result"] = success
    try:
        complete_receipt(path, receipt)
    except BaseException:
        report("Receipt", path.name, "must be completed by hand. Result", receipt["result"])
    if args.outcome:
        report("outcome unknown: run inspect, do not repeat", receipt["error"])
    else:
        report(success)
    return args.outcome


def recheck(client, job, number, seen):
    require(not active(client.jobs, job), "active run before write")
    if number:
        require(history(lookup(client.jobs, job, number)) == seen, "run or repair changed")
    quiet_check()


def release(args, client, job, run, seen, answer, spark):
    store, kind = state.Store(spark), args.guard
    guard = read_guard(spark, kind)
    require(guard.holder is not None, "guard free")
    require(guard.generation == args.generation, "wrong generation")
    row = owner(store, guard, kind)
    require(row.status in OPEN, "finished night. " + PAUSE)
    require(row.job_run_id == args.job_run, "another job run. " + PAUSE)
    require(newest(spark, store) == row, "later night. " + PAUSE)
    require(row.config_sha256 == SCOPE.digest(), "scope changed. " + PAUSE)
    statement = store.termination_statement(args.job_run)
    require(proven(answer, statement), "end not proven")
    require(guard_covered(guard, answer, statement, run, kind), "guard taken after the run ended. " + PAUSE)
    gen = generation(store, row)
    validate(parameters(row, gen[0]), args.job_run, row.execution_id)
    record = (delta.DeltaPublicationRegistry(spark).get(snapshot_id(row.gold_run_id))
              if kind == "publisher" else None)
    if kind == "publisher":
        publisher = delta.DeltaPublisherGuard(spark)

        def write():
            publisher.force_release(generation=guard.generation, token=guard.token, holder=guard.holder,
                                    confirmation=delta.TERMINATION_CONFIRMED)
    else:
        claim = ownership.Claim(*guard.identity, guard.holder, guard.token, guard.generation)

        def write():
            claim.release(spark)

    approval = f"RELEASE {kind.upper()} GENERATION {guard.generation} JOB RUN {args.job_run}"
    if not args.execute:
        report("Dry run.", approval)
        report("Guard taken at", guard.acquired_utc(), "UTC")
        report("After confirmed release.", after_release(kind, args.profile, row, run, gen, is_dead(record, now())))
        return 0
    folder = receipt_folder(args, approval)
    require(read_guard(spark, kind) == guard, "guard changed")
    require(owner(store, guard, kind) == row, "guard owner changed")
    require(newest(spark, store) == row, "night changed")
    if not answer.proven:
        require(store.termination_statement(args.job_run) == statement, "termination statement changed")
    recheck(client, job, args.job_run, seen)
    receipt = dict(mode="release", guard=kind, generation=guard.generation, holder=guard.holder,
                   guard_acquired_utc=guard.acquired_utc(), night=row.execution_id, job_run=args.job_run,
                   evidence=asdict(answer),
                   proof="automatic" if answer.proven else "operator statement")
    code = send(args, folder, receipt, write, "released")
    if code:
        try:
            current = read_guard(spark, kind)
            report(kind, current.generation, "held" if current.holder else "free")
        except BaseException as exc:
            report("Guard unreadable", type(exc).__name__)
    else:
        report("Next step:", after_release(kind, args.profile, row, run, gen, is_dead(record, now())))
    return code


def record(args, client, job, seen, answer, spark):
    store = state.Store(spark, clock=now)
    guard = store.guard()
    receipt = dict(mode="record " + args.kind, guard="admission", generation=guard.generation)
    if args.kind == "review":
        require(guard.free, "admission held")
        require(args.run in store.unreviewed_failures(SCOPE), "not an unreviewed Bronze failure")
        require(args.note.strip(), "blank review")
        approval = f"RECORD REVIEW {args.run}"
        night = store.find_by_run(args.run)
        receipt.update(run_id=args.run, evidence="unreviewed Bronze failure",
                       night=night and night.execution_id, job_run=night and night.job_run_id)

        def write():
            store.record_review(args.run, args.note)
    else:
        number = args.job_run
        require(guard.free or guard.job_run_id == number, "another job run admitted")
        nights = [r.execution_id for r in store.unfinished() if r.job_run_id == number]
        require(guard.job_run_id == number or nights, "run not named by admission or unfinished night")
        references = dict(termination_record=args.termination_record, statement_history=args.statement_history,
                          operator=args.operator, approval=args.driver_approval)
        require(all(text.strip() for text in references.values()), "blank termination reference")
        if proven(answer, store.termination_statement(number)):
            report("No statement needed.")
            return 0
        require(answer.job == tm.NOT_FOUND or epoch_micros(now()) > answer.ended_at_us, "end in future")
        approval = f"RECORD TERMINATION {number}"
        receipt.update(job_run=number, night=guard.execution_id or nights[0], evidence=asdict(answer))

        def write():
            store.record_termination(number, **references, terminated=True, outstanding_statements=0)

    if not args.execute:
        report("Dry run.", approval)
        return 0
    folder = receipt_folder(args, approval)
    require(store.guard() == guard, "guard changed")
    if args.kind == "termination" and guard.free:
        require([r.execution_id for r in store.unfinished() if r.job_run_id == number] == nights,
                "unfinished night changed")
    recheck(client, job, args.job_run, seen)
    code = send(args, folder, receipt, write, "recorded")
    if not code:
        report("Next step: run inspect again.")
    return code


@dataclass
class View:
    admission: state.Guard
    admitted: state.ExecutionRow
    guards: dict
    latest: state.ExecutionRow
    unfinished: list
    gold: list
    failures: list
    today: dict
    complete_dates: set
    gold_started: int | None
    records: dict
    live_id: str
    generations: dict


def publications(spark, at):
    control = delta.open_delta_control(spark)
    entries = control.registry.list()
    records = {r.snapshot_id: r for r in entries}
    require(len(records) == len(entries), "duplicate publication")
    published = [r for r in entries if r.status == "PUBLISHED"]
    report("Published", [(r.snapshot_id, r.expires_at) for r in published])
    try:
        pointer = control.storage.read(storage_key(POINTER_PATH)).data
    except ObjectNotFound:
        report("data/current.json absent")
        return records, None
    sid = JsonSnapshotExporter().pointer_snapshot_id(pointer)
    record = records.get(sid)
    report("data/current.json", sid, "expires", json.loads(pointer)["expires_at"])
    if (record and record.status == "PUBLISHED" and not record.withdrawal and not is_dead(record, at)
            and sha256_hex(pointer) == record.artifacts[POINTER_PATH]["sha256"]):
        return records, sid
    return records, None


def read_view(spark, at):
    store = state.Store(spark)
    admission = store.guard()
    table = inputs.table("metadata", "orchestration_guard")
    stamp, = spark.sql(f"SELECT generation, unix_micros(acquired_at) AS acquired FROM {table}").collect()
    require(stamp["generation"] == admission.generation, "admission changed")

    def show(name, gen, holder, acquired):
        age = "free" if acquired is None else f"{(epoch_micros(at) - acquired) / 3.6e9:.2f}h"
        report(name, "generation", gen, "holder", holder, "age", age)

    show("admission", admission.generation, admission.execution_id, stamp["acquired"])
    report("Admission job run", admission.job_run_id)
    guards = {kind: read_guard(spark, kind) for kind in ("gold", "publisher")}
    for kind, guard in guards.items():
        holder = guard.holder
        if holder and (holder == guard.token or not re.fullmatch(
                r"(?:publish|revoke):gold_[a-f0-9]{32}|rollback|reconcile|enforce|[a-f0-9-]{36}", holder)):
            holder = "unrecognized holder"
        show(kind, guard.generation, holder, guard.acquired)
    latest = newest(spark, store)
    unfinished = store.unfinished()
    runs = store.open_runs(SCOPE)
    gold = [(r["started_us"], store.find_by_run(r["run_id"])) for r in runs if r["role_id"] == "gold"]
    failures = store.unreviewed_failures(SCOPE)
    report("Newest night", latest and (latest.execution_id, latest.logical_date, latest.label,
                                       latest.status, latest.job_run_id, latest.error_code))
    report("Unfinished nights", [(r.execution_id, r.status, r.job_run_id) for r in unfinished])
    report("Unfinished runs", [(r["run_id"], r["role_id"], r["status"]) for r in runs])
    report("Unreviewed Bronze failures", failures)
    records, live = publications(spark, at)
    table = inputs.table("metadata", "pipeline_executions")
    today_local = at.astimezone(status.TASHKENT).date()

    # A late daily start can still be in its grace period after midnight.
    rows = spark.sql(f"SELECT logical_date, label, status FROM {table} WHERE scope_id = :scope "
                     "AND logical_date BETWEEN :first AND :today",
                     args={"scope": SCOPE.scope_id, "first": (today_local - timedelta(days=2)).isoformat(),
                           "today": today_local.isoformat()}).collect()
    today = {r["label"]: r["status"] for r in rows if r["logical_date"] == today_local.isoformat()}
    complete_dates = {r["logical_date"] for r in rows if r["status"] == state.COMPLETE}
    gold_started = None
    if latest and latest.error_code == "gold_not_ready" and latest.gold_run_id:
        stage = store.stage_run(latest.gold_run_id)
        if stage:
            gold_started = stage["started_us"]
    candidates = [latest, *unfinished, *(row for _, row in gold)]
    distinct = {r.execution_id: r for r in candidates if r and r.status != state.COMPLETE}
    generations = {key: generation(store, row) for key, row in distinct.items()}
    require(newest(spark, store) == latest, "night changed")
    require(store.guard() == admission, "admission changed")
    require(all(read_guard(spark, kind) == guard for kind, guard in guards.items()), "guard changed")
    admitted = None if admission.free else store.find(admission.execution_id)
    return View(admission, admitted, guards, latest, unfinished, gold, failures, today,
                complete_dates, gold_started, records, live, generations)


def decision(view, at):
    """First matching row and the execution whose Jobs history is needed."""
    latest, admission = view.latest, view.admission
    pending = view.unfinished[-1] if view.unfinished else None
    for kind, guard in view.guards.items():
        if guard.holder is not None:
            try:
                if not pending or pending != latest or guard.gold_id(kind) != pending.gold_run_id:
                    return 2, None
            except (ValueError, Refusal):
                return 2, None
    if pending and pending.gold_run_id and any(g.holder for g in view.guards.values()):
        if sum(r.gold_run_id == pending.gold_run_id for r in view.unfinished) != 1:
            return 2, None
    if pending and (pending.scope_id != SCOPE.scope_id or pending.config_sha256 != SCOPE.digest()):
        return 2, None
    if view.guards["gold"].holder:
        return 3, pending
    if view.guards["publisher"].holder:
        return 4, pending
    same = latest and latest.status in OPEN and (
        admission.execution_id, admission.job_run_id) == (latest.execution_id, latest.job_run_id)
    if latest and latest.status in (*OPEN, state.FAILED) and (admission.free or same) and latest.gold_run_id:
        if is_dead(view.records.get(snapshot_id(latest.gold_run_id)), at):
            return 5, latest
    if view.gold:
        return 6, view.gold[0][1] if len(view.gold) == 1 else None
    if not admission.free and not same:
        if view.admitted and view.admitted.status in OPEN:
            return 2, None
        return 7, view.admitted
    if latest and latest.status in OPEN:
        return 8, latest
    if view.failures:
        return 9, None
    if latest and latest.status == state.FAILED:
        return 10, latest
    if latest and latest.status == state.COMPLETE:
        if sum(r.status == "PUBLISHED" for r in view.records.values()) > 1:
            return 2, None
        if latest.gold_run_id and snapshot_id(latest.gold_run_id) == view.live_id:
            return 11, latest
        return 12, latest
    return 13, None


def run_parameters(run):
    items = run.job_parameters
    params = {}
    for item in items:
        value = getattr(item, "value", None)
        if value is None:
            default = getattr(item, "default", None)
            if isinstance(default, str) and "{{" not in default:
                value = default
        params[item.name] = value
    require(len(items) == len(params), "duplicate run parameters")
    if not params.get("logical_date"):
        require(type(run.start_time) is int and run.start_time > 0, "missing run start")
        params["logical_date"] = datetime.fromtimestamp(run.start_time // 1000, status.TASHKENT).date().isoformat()
    require(set(params) == {"scope", "logical_date", "label", "generation"},
            "ambiguous run parameters")
    return params


def advise(view, index, row, profile, at, job, missed, run, answer, number):
    today = at.astimezone(status.TASHKENT).date()

    def start(scheduled=False):
        label = "scheduled" if scheduled and "scheduled" not in view.today else "recovery-" + uuid4().hex[:12]
        params = dict(scope=SCOPE.scope_id, logical_date=today.isoformat(), label=label, generation="0")
        prefix = "Start today's night. " if scheduled else "Start today's night or wait. "
        return prefix + command(profile, "run-now", job_id=job, job_parameters=params)

    if index == 2:
        return PAUSE
    if index == 9:
        return f"Inspect Bronze failure {view.failures[0]}, then record review."
    if index == 11:
        if missed is None:
            return PAUSE
        if not missed or today.isoformat() in view.complete_dates or missed.date().isoformat() in view.complete_dates:
            return "Nothing to do."
        return start(at.astimezone(status.TASHKENT).time() >= missed.time())
    if index == 12:
        return "Nothing blocks the next night. " + start()
    if index == 13:
        return "Call the Driver."
    if index == 6:
        if not row or not run or row != view.latest or row.status not in (*OPEN, state.FAILED):
            return PAUSE
        started = view.gold[0][0]
        if any(not started or not item.start_time or item.start_time * 1000 >= started for item in repairs(run)):
            return PAUSE
    if index == 7 and row and (row.status == state.RECOVERED_DATA_ONLY or row != view.latest):
        return PAUSE
    impossible = run is None
    if index == 7 and run:
        fix = False
        if row:
            gen, fix = view.generations.get(row.execution_id, (max(row.generations.values(), default=0), False))
            original = parameters(row, gen)
        else:
            original = run_parameters(run)
        parsed = validate(original, number, view.admission.execution_id)
        if parsed.logical_date > today and not row:
            return PAUSE
        impossible = not row and parsed.logical_date < today - timedelta(days=1)
        if not impossible:
            return repair(profile, run, original, fix)
    # A settled FAILED night with free admission leaves no owner to take over
    # and cannot be the subject of a termination statement.
    if index in (3, 4, 7, 8) or (index == 5 and row.status in OPEN):
        statement = view.admission.reviews.get("job_run:" + number)
        proof = proven(answer, statement)
        if index in (3, 4):
            kind = "gold" if index == 3 else "publisher"
            guard = view.guards[kind]
            if (run is not None or proof) and not guard_covered(guard, answer, statement, run, kind):
                return PAUSE
        if not proof and (index in (3, 4, 5) or impossible):
            if eligible(answer):
                step = f"Use record termination with Driver approval for --job-run {number}, then run inspect again."
                if index in (3, 4):
                    step += (f" Guard taken at {guard.acquired_utc()} UTC. "
                             "Record the statement only if the guard was taken by this job run.")
                return step
            return PAUSE
        if index in (7, 8) and impossible:
            return start()
    if index == 5:
        return "Do not repair a dead snapshot. " + start()
    gen = view.generations[row.execution_id]
    params = parameters(row, gen[0])
    validate(params, number, row.execution_id)
    if index in (3, 4):
        dead = is_dead(view.records.get(snapshot_id(row.gold_run_id)), at)
        quoted = "'" + profile.replace("'", "''") + "'"
        return ("PowerShell 7 dry run. Execute only with approval.\n"
                f"python -B tools/ops_recover.py --profile {quoted} release {kind} --job-run {number} "
                f"--generation {guard.generation} --start-compute\nAfter confirmed release. "
                + after_release(kind, profile, row, run, gen, dead))
    if index == 10:
        cause = row.error_code
        attempts = repairs(run) if cause == "gold_not_ready" and run else []
        if attempts:
            if not view.gold_started or any(not item.start_time for item in attempts):
                return PAUSE
            if any(item.start_time * 1000 > view.gold_started for item in attempts):
                return f"{cause} persists. " + start()
        if not run:
            return f"{cause}. " + start()
        prefix = "Repair once. " if cause == "gold_not_ready" else "Fix the cause first, then repair or wait. "
        return f"{cause}. " + prefix + repair(profile, run, params, gen[1])
    prefix = "Waiting helps only with complete evidence. " if index == 8 else ""
    return prefix + repair(profile, run, params, gen[1])


def inspect(args, client):
    at = now()
    try:
        with session(args.profile) as spark:
            view = read_view(spark, at)
    except Exception as exc:
        report("Inspection incomplete", type(exc).__name__)
        report("Next step:", PAUSE)
        return 1
    try:
        jobs = client.jobs
        job = job_id(jobs)
        schedule = jobs.get(job_id=job).settings.schedule
        pause = status.value(schedule.pause_status)
        report("Job", job, "schedule", pause, getattr(schedule, "quartz_cron_expression", None),
              getattr(schedule, "timezone_id", None))
        require(pause in ("PAUSED", "UNPAUSED"), "schedule unavailable")
        running = active(jobs, job)
        report("Active runs present", running)
        missed = False
        if pause == "UNPAUSED":
            level, message = status.scheduled_start(jobs, job, schedule, at)
            report(level, message)
            if level == "UNKNOWN":
                missed = None
            elif level == "CRITICAL":
                missed = status.planned_start(schedule, at)
        index, row = decision(view, at)
        admission = view.admission
        pending = view.unfinished[-1] if view.unfinished else None
        if index == 7:
            number = admission.job_run_id
        elif row and index in (3, 4, 5, 6, 8, 10):
            number = row.job_run_id
        else:
            number = pending.job_run_id if pending else admission.job_run_id
        run = answer = None
        if number:
            run, _, answer = observed_run(client, job, number)
            if run is not None:
                report("Job run", number, "repairs", [item.id for item in repairs(run)])
            running |= answer.job == tm.ACTIVE or answer.statements == tm.OUTSTANDING
        if index == 7 and not running:
            for other in sorted({night.job_run_id for night in view.unfinished} - {number}):
                _, _, prior = observed_run(client, job, other)
                if prior.job == tm.ACTIVE or prior.statements == tm.OUTSTANDING:
                    running = True
                    break
                if not proven(prior, admission.reviews.get("job_run:" + other)):
                    index = 2
        if running:
            report("Next step:", WAIT)
            return 0
    except OtherJob as exc:
        if running:
            report("Next step:", WAIT)
            return 0
        report(exc)
        report("Next step:", PAUSE)
        return 1
    except Exception:
        report("Next step:", WAIT)
        return 1
    try:
        step = advise(view, index, row, args.profile, at, job, missed, run, answer, number)
    except Exception:
        report("Next step:", PAUSE)
        return 1
    report("Next step:", step)
    return 0


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Refusal("usage error, see --help")


def parse(argv):
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--profile", required=True)
    modes = parser.add_subparsers(dest="mode", required=True)
    proof = modes.add_parser("evidence")
    check = modes.add_parser("inspect", allow_abbrev=False)
    free = modes.add_parser("release", allow_abbrev=False)
    free.add_argument("guard", choices=("publisher", "gold"))
    free.add_argument("--generation", type=int, required=True)
    records = modes.add_parser("record").add_subparsers(dest="kind", required=True)
    review = records.add_parser("review", allow_abbrev=False)
    review.add_argument("--run", required=True)
    review.add_argument("--note", required=True)
    review.set_defaults(job_run=None)
    statement = records.add_parser("termination", allow_abbrev=False)
    for name in ("termination-record", "statement-history", "operator", "driver-approval"):
        statement.add_argument("--" + name, required=True)
    for mode in (proof, free, statement):
        mode.add_argument("--job-run", required=True)
    for mode in (check, free, review, statement):
        mode.add_argument("--start-compute", action="store_true", required=True)
    for mode in (free, review, statement):
        mode.add_argument("--execute", action="store_true")
        mode.add_argument("--approval")
        mode.add_argument("--receipts")
    args = parser.parse_args(argv)
    require(args.profile.strip() and args.profile.isprintable(), "invalid profile")
    if getattr(args, "job_run", None) is not None:
        require(tm.canonical_job_run_id(args.job_run), "invalid job run")
    return args


def main(argv=None):
    args = None
    try:
        args = parse(argv)
        inputs.isolated()
        try:
            client = client_for(args.profile)
        except Exception:
            if args.mode == "inspect":
                report("Next step:", WAIT)
                return 1
            raise Refusal("Jobs client unavailable") from None
        if args.mode == "evidence":
            return 0 if evidence(client, args.job_run).proven else 1
        if args.mode == "inspect":
            return inspect(args, client)
        job = job_id(client.jobs)
        require(not active(client.jobs, job), "active job run")
        seen = answer = None
        if args.job_run:
            run, seen, answer = checked_run(client, job, args.job_run)
            if args.mode == "record" and answer.proven:
                report("No statement needed.")
                return 0
        with session(args.profile) as spark:
            if args.mode == "release":
                return release(args, client, job, run, seen, answer, spark)
            return record(args, client, job, seen, answer, spark)
    except BaseException as exc:
        outcome = getattr(args, "outcome", None)
        if outcome is not None:
            try:
                report("outcome unknown: run inspect, do not repeat" if outcome else
                       "Write confirmed. Run inspect again.")
            except BaseException:
                pass  # Even a broken output stream cannot undo the write.
            return outcome
        if isinstance(exc, SystemExit) and exc.code == 0:
            return 0
        if isinstance(exc, Refusal):
            report("Refused:", exc)
        else:
            report("Refused: incomplete evidence or service unavailable", type(exc).__name__)
    return 1


if __name__ == "__main__":
    sys.exit(main())
