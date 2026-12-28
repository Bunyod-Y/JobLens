"""Operator-driven test-only interrupted writes and two independent session races."""
from dataclasses import asdict, dataclass
from hashlib import sha256
import re
from time import monotonic, sleep
from unittest.mock import patch

from data_platform.gold import gold_service as svc, inputs, ownership, writer
from data_platform.gold.context import snapshot_id
from data_platform.gold.inputs import require
from .safety import _disposable, fresh, stamp
from .snapshots import reconcile

# Local harness labels in actual service write order. No change to application code.
POINTS = dict(zip(("G-F01", "G-F02", "G-F03", "G-F04", "G-F05", "G-F06", "G-F07"),
                  ("source_coverage", "job_explorer", "filter_options", "homepage_metrics",
                   "skill_demand", "market_trends", "salary_statistics")))

# Exact Delta conflict conditions recognized as confirmed contention losses.
# Exact string matches only - no prefix or substring matching.
_SUPPORTED_CONDITIONS = frozenset({
    "DELTA_CONCURRENT_WRITE",
    "DELTA_CONCURRENT_DELETE_READ",
    "DELTA_CONCURRENT_DELETE_DELETE",
    "DELTA_CONCURRENT_APPEND",
    "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES",
})


def _extract_condition(exc):
    """Safely extract the Delta conflict condition from an exception.

    Returns the condition string only when getCondition is callable, returns
    an exact str, and does not raise. Returns None for missing, non-callable,
    raising, non-str, or malformed conditions. The original exception is never
    raised here - fail-closed behavior is preserved by the caller.

    getattr and callable validation are performed inside the try block so that
    a raising __getattr__ accessor or a raising property-backed getCondition
    also returns None instead of masking the original exception.
    """
    try:
        get_condition = getattr(exc, "getCondition", None)
        if not callable(get_condition):
            return None
        condition = get_condition()
    except Exception:
        return None
    return condition if type(condition) is str else None


def _is_supported_condition(condition):
    """Return True only for exact string matches in the support allowlist.

    Uses exact type(condition) is str validation so str subclasses with
    overridden equality or hashing never match by surprise, and non-string
    conditions never raise TypeError during membership testing.
    """
    return type(condition) is str and condition in _SUPPORTED_CONDITIONS


class InjectedStop(RuntimeError):
    pass


def digest(saved):
    spec, context = saved
    return sha256(writer.canonical([asdict(spec), context]).encode()).hexdigest()


def ticket(spark, rid):
    snapshot_id(rid)
    name, identity = ownership._target(spark)
    row = ownership._read(spark, name)
    require(row.run_id == rid and re.fullmatch("[0-9a-f]{32}", row.owner or ""), "Owner mismatch")
    return asdict(ownership.Claim(name, identity, rid, row.owner, row.generation))


def interrupt(rid, spec, point, execution):
    spark = svc._session()
    require(isinstance(execution, str) and execution.strip(), "Execution ID required")
    require(point in POINTS, "Unknown injection point")
    spec = fresh(spark, rid, spec)
    actual_write = writer.write_snapshot

    def controlled(session, run, name, frame):
        require(session is spark and run == rid, "Unexpected session or run")
        result = actual_write(session, run, name, frame)
        if name == POINTS[point]:
            result.limit(1).collect()
            raise InjectedStop(point)
        return result

    try:
        with patch.object(writer, "write_snapshot", controlled):
            svc.build_gold(rid, spec)
    except InjectedStop as exc:
        require(exc.args == (point,) and svc._run(spark, rid).status == "RUNNING"
                and not svc.is_gold_ready(rid), "Unexpected injected state")
        return dict(point=point, execution=execution, claim=ticket(spark, rid),
                    inventory=digest(writer.restore_inputs(spark, rid)))
    raise AssertionError("Injection point was not reached")


@dataclass(frozen=True)
class StopProof:
    execution: str
    termination_record: str
    statement_history: str
    operator: str
    approval: str
    terminated: bool
    outstanding_statements: int

    def validate(self):
        require(all(isinstance(s, str) and s.strip() for s in (
            self.execution, self.termination_record, self.statement_history, self.operator,
            self.approval)) and self.terminated is True and type(self.outstanding_statements) is int
            and self.outstanding_statements == 0, "No independently confirmed quiescence")


def _release(spark, expected, proofs):
    require(proofs, "Missing operator confirmation")
    for proof in proofs:
        proof.validate()
    claim = ownership.Claim(**expected)
    require(type(claim.generation) is int and claim.generation > 0 and
            ticket(spark, claim.run_id) == expected, "Stale operator ticket")
    claim.release(spark)  # validates the table, owner, run and generation again in the CAS
    row = ownership._read(spark, claim.name)
    require(row.owner is None and row.generation == claim.generation, "Unexpected guard activity")


def resume(evidence, proof):
    spark = svc._session()
    proof.validate()
    require(proof.execution == evidence["execution"], "Termination evidence for wrong execution")
    rid = evidence["claim"]["run_id"]
    snapshot_id(rid)
    require(evidence["point"] in POINTS and svc._run(spark, rid).status == "RUNNING",
            "Wrong interrupted run")
    saved = writer.restore_inputs(spark, rid)
    require(saved and digest(saved) == evidence["inventory"], "Pinned context mismatch")
    spec, ctx = saved
    require(spec.dictionary_version == 1 and ctx["identities"] == inputs.identities(spark)
            and inputs.live_grants(spark, spec) == ctx["grants"], "Recovery preflight mismatch")
    _release(spark, evidence["claim"], [proof])
    result = svc.build_gold(rid)
    require(result["recovery"] and result["ready"] and
            writer.restore_inputs(spark, rid) == saved, "Recovery changed inputs")
    return reconcile(rid)


def arm(rid):
    snapshot_id(rid)
    spark = svc._session()
    name, identity = ownership._target(spark)
    row = ownership._read(spark, name)
    runs = spark.table(inputs.table("metadata", "pipeline_runs"))
    require(not runs.where((runs.run_id == rid) | ((runs.pipeline_name == "gold_core")
                & runs.status.isin("CREATED", "RUNNING"))).take(1), "Conflicting run")
    require(row.owner is None and writer.restore_inputs(spark, rid) is None, "Guard/run busy")
    barrier = _disposable(spark, "SELECT 'init' AS worker WHERE false")
    return dict(rid=rid, generation=row.generation, table_id=identity,
                barrier=barrier, barrier_id=stamp(spark, barrier)[0])


def contend(race, worker, execution):
    """Launch once per independent Serverless session. Winner retains ownership."""
    spark = svc._session()
    require(isinstance(execution, str) and execution.strip(), "Execution ID required")
    barrier = race["barrier"]
    require(worker in ("A", "B") and re.fullmatch(r"joblens\.test\.gold6h_[0-9a-f]{32}", barrier)
            and stamp(spark, barrier)[0] == race["barrier_id"], "Invalid race fixture")
    name, identity = ownership._target(spark)
    require(identity == race["table_id"], "Guard changed")
    original = ownership._read
    armed = False

    def gated(session, target):
        nonlocal armed
        row = original(session, target)
        if not armed:
            require(target == name and row.owner is None and row.generation == race["generation"],
                    "Not a simultaneous attempt")
            spark.sql(f"INSERT INTO {barrier} VALUES ('{worker}')").collect()
            deadline = monotonic() + 180
            while monotonic() < deadline:
                peers = sorted(r.worker for r in spark.table(barrier).limit(3).collect())
                if peers == ["A", "B"]:
                    armed = True
                    return row
                sleep(2)
            raise RuntimeError("Barrier incomplete. Inspect state, never release by timeout")
        return row

    try:
        with patch.object(ownership, "_read", gated):
            winner = ownership.acquire(spark, race["rid"])
    except Exception as exc:
        # Do not accept transport errors as evidence of a losing writer.
        condition = _extract_condition(exc)
        stale = isinstance(exc, ValueError) and str(exc) == "Stale or missing Gold ownership"
        if not armed or not (stale or _is_supported_condition(condition)):
            raise
        return dict(worker=worker, execution=execution, won=False, claim=ticket(spark, race["rid"]),
                    reason=condition or str(exc))
    winner.check(spark)
    return dict(worker=worker, execution=execution, won=True, claim=asdict(winner))


def finish_race(race, outcomes, proofs):
    spark = svc._session()
    require(len(outcomes) == len(proofs) == 2 and len({p.execution for p in proofs}) == 2
            and {p.execution for p in proofs} == {o["execution"] for o in outcomes}
            and {o["worker"] for o in outcomes} == {"A", "B"}
            and sorted(o["won"] for o in outcomes) == [False, True], "No unique race winner")
    claim = ticket(spark, race["rid"])
    require(all(o["claim"] == claim for o in outcomes) and claim["table_id"] == race["table_id"]
            and claim["generation"] == race["generation"] + 1, "Unexpected winning generation")
    _release(spark, claim, proofs)
    return claim["generation"]
