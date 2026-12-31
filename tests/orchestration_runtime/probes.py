"""Delta contention and SQL compatibility of the orchestration store. Test schema only.

Every write goes to tables named after one campaign, ``joblens.test.orch8_<campaign>_*``,
created from the reviewed setup script. The shared tables are only read. Nothing is
dropped, and no job, service, seed or publication is started.
Procedure: docs/phase_8_runtime_manifest.md
"""
from dataclasses import asdict, replace
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

from data_platform.gold import inputs
from data_platform.gold.inputs import require
from data_platform.orchestration import context, state as st, termination
from data_platform.shared.sql_utils import split_statements
from tests.gold_runtime.recovery import _extract_condition, _is_supported_condition

SETUP = Path(__file__).resolve().parents[2] / "data_platform" / "setup"
REVIEWED = {
    "17_orchestration_test.sql": "d99ea5525275f57461e02732d4f2aa906e201a5edc87dc9a45ad612a9b304dcc",
    "18_orchestration_test_seed.sql": "42859f4b1fa928104c7e93d2e8531a862d8088456f4d2264cec495957adc2434"}
OWN = ("pipeline_executions", "orchestration_guard")
RACES = ("acquire", "create", "sequence", "save")
WAIT_SECONDS, POLL_SECONDS = 180, 2


def ready(spark):
    inputs.isolated()
    require(spark.conf.get("spark.sql.session.timeZone") == "UTC", "Set the session time zone to UTC")


def reviewed(name):
    text = (SETUP / name).read_text(encoding="utf-8").replace("\r\n", "\n")
    require(sha256(text.encode()).hexdigest() == REVIEWED[name], "Setup script differs from the reviewed one")
    return split_statements(text)


def allocate():
    return uuid4().hex


def name_of(campaign, key):
    require(UUID(campaign).hex == campaign and key in (*OWN, "barrier"), "Invalid probe table")
    return f"joblens.test.orch8_{campaign}_{key}"


class ProbeStore(st.Store):
    """The real store with its two tables replaced by the tables of the campaign."""

    def __init__(self, spark, campaign, clock=None, gate=None):
        super().__init__(spark, clock)
        shared = self._name
        self._name = lambda key: name_of(campaign, key) if key in OWN else shared(key)
        self._gate = gate

    def _sql(self, text, **args):
        if self._gate and not text.lstrip().startswith("SELECT"):
            gate, self._gate = self._gate, None
            gate()  # both workers have read; now both write
        return super()._sql(text, **args)


# ----- provisioning and preflight ----------------------------------------------------

def provision(spark, campaign):
    """Create the campaign tables with the reviewed DDL and constraints."""
    ready(spark)
    for statement in reviewed("17_orchestration_test.sql"):
        for key in OWN:
            statement = statement.replace(f"joblens.test.metadata_{key} ", f"{name_of(campaign, key)} ")
            statement = statement.replace(f"joblens.test.metadata_{key}\n", f"{name_of(campaign, key)}\n")
        require("joblens.test.metadata_" not in statement, "A statement still names a shared table")
        spark.sql(statement).collect()
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name_of(campaign, 'barrier')} (race STRING, worker STRING) USING DELTA").collect()
    return describe(spark, campaign)


def describe(spark, campaign):
    """Isolation level and stored constraints of the campaign tables."""
    found = {}
    for key in OWN:
        detail = spark.sql(f"DESCRIBE DETAIL {name_of(campaign, key)}").collect()[0]
        properties = dict(detail["properties"])
        require(detail["format"] == "delta" and properties.get("delta.isolationLevel") == "Serializable",
                "Not a Serializable Delta table")
        found[key] = {"id": detail["id"], "constraints": sorted(
            name.split(".")[-1] for name in properties if name.startswith("delta.constraints."))}
    require([len(found[key]["constraints"]) for key in OWN] == [5, 2], "Constraints are missing")
    return found


def preflight(spark):
    """Read-only facts about the shared test tables that stage 8B depends on."""
    ready(spark)
    store, facts = st.Store(spark), {}
    scope = next(iter(context.SCOPES.values()))
    for key, column in (("pipeline_runs", "dictionary_reference_time"), ("posting_observations", "observation_order")):
        facts[f"{key}.{column}"] = column in spark.table(inputs.table("metadata", key)).columns
    facts["open_runs"] = [row["run_id"] for row in store.open_runs(scope)]
    facts["critical_bronze_failures"] = store.critical_bronze_failures(scope)
    facts["gold_owner"] = store.gold_owner()
    return facts


def shared_reads(spark):
    """Run every read of a shared table with an unknown id. Proves SQL, columns and VARIANT use."""
    ready(spark)
    store, unknown = st.Store(spark), str(uuid4())
    scope = next(iter(context.SCOPES.values()))
    return {"stage_run": store.stage_run(unknown), "checkpoint_run": store.checkpoint_run(f"none:{unknown}"),
            "requests_complete": store.requests_complete(unknown, {"pages": 1, "total": 0}, scope),
            "bronze_checks": store.checks_passed(unknown, "bronze"),
            "silver_checks": store.checks_passed(unknown, "silver")}


def explain_seed(spark):
    """Analyse script 18 against the shared tables without running it."""
    ready(spark)
    plans = []
    for statement in reviewed("18_orchestration_test_seed.sql"):
        plan = "\n".join(str(row[0]) for row in spark.sql("EXPLAIN " + statement).collect())
        require("Error" not in plan and "EXCEPTION" not in plan.upper(), f"Not executable: {plan[:300]}")
        plans.append(len(plan))
    return plans


# ----- SQL compatibility --------------------------------------------------------------

def sample(campaign, number=1, sequence=1):
    """A valid row. Labels keep the campaigns and rows apart."""
    execution = context.parse_execution(
        scope=next(iter(context.SCOPES)), logical_date="2026-01-01", label=f"p{number}-{campaign[:12]}",
        generation="0", job_run_id=str(number), code_commit="0" * 40)
    return st.ExecutionRow(
        execution_id=execution.execution_id, pipeline_name=context.PIPELINE, scope_id=execution.scope.scope_id,
        logical_date="2026-01-01", label=execution.label, status=st.OPEN, job_run_id=str(number),
        code_commit="0" * 40, config_sha256=execution.scope.digest(), admission_sequence=sequence)


def refused(action, *args, **kwargs):
    try:
        action(*args, **kwargs)
    except st.StateConflict:
        return True
    return False


def violates(exc):
    return (_extract_condition(exc) or "").startswith("DELTA_VIOLATE_CONSTRAINT")


BAD_ROWS = {"pipeline_executions": ("status = 'DONE'", "job_run_id = '01'", "revision = 0", "admission_sequence = 0",
                                    "gold_run_id = 'g'", "error_code = 'x'", "status = CAST(NULL AS STRING)"),
            "orchestration_guard": ("resource = 'gold'", "generation = -1", "execution_id = 'e'",
                                    "acquired_at = timestamp_micros(1)")}


def compatibility(spark, campaign, violation=violates):
    """Every write statement of the store on real Delta, on a freshly provisioned campaign."""
    ready(spark)
    store, passed = ProbeStore(spark, campaign), []

    def check(name, ok):
        require(ok, f"Failed: {name}")
        passed.append(name)

    free = store.guard()
    check("guard starts free with an integer generation", free.free and free.generation == 0)
    held = store.acquire(free, "e1", "1")
    check("acquire is confirmed", (held.generation, held.job_run_id) == (1, "1"))
    check("a stale acquire is refused", refused(store.acquire, free, "e2", "2"))
    stolen = store.acquire(held, "e2", "2")
    store.hand_back(stolen, held)
    check("hand back restores the owner", store.guard().execution_id == "e1")
    store.release(store.guard())
    check("release frees the guard", store.guard().free)
    store.record_termination("7", termination_record="t", statement_history="s", operator="o", approval="a",
                             terminated=True, outstanding_statements=0)
    check("a statement is stored as JSON", store.termination_statement("7")["approval"] == "a")

    row = store.create(sample(campaign, sequence=5))
    check("a row with NULLs is created and read back",
          (row.revision, row.bronze_run_id, row.plan, row.generations) == (1, None, None, {}))
    check("a second create is refused", refused(store.create, sample(campaign, sequence=6)))
    check("a sequence that does not grow is refused", refused(store.create, sample(campaign, 2, 5)))
    saved = store.save(row, bronze_run_id="b", plan={"pages": 2, "total": 21}, error_code=None)
    check("text, JSON and NULL are updated", (saved.revision, saved.plan["total"], saved.error_code) == (2, 21, None))
    check("a stale revision is refused", refused(store.save, row, bronze_run_id="c"))
    later = store.create(sample(campaign, 3, 9))
    check("order and lookups", store.has_later(saved) and not store.has_later(later)
          and store.find_by_run("b").execution_id == row.execution_id and len(store.unfinished()) == 2)
    for key, changes in BAD_ROWS.items():
        table = name_of(campaign, key)
        for change in changes:
            try:
                spark.sql(f"UPDATE {table} SET {change}").collect()
            except Exception as exc:
                check(f"{key} rejects {change}", violation(exc))
            else:
                require(False, f"{key} accepted {change}")
    check("rejected updates changed nothing", store.find(row.execution_id) == saved and store.guard().free)
    return passed


# ----- contention: one call per independent session --------------------------------------

def arm(spark, campaign, kind):
    """Prepare one race. Run once, then give the result to two separate sessions."""
    ready(spark)
    require(kind in RACES, "Unknown race")
    store, race = ProbeStore(spark, campaign), f"{kind}-{uuid4().hex}"
    guard = store.guard()
    require(guard.free, "The campaign guard is held")
    rows = store._rows("1 = 1")
    top = max((row.admission_sequence for row in rows), default=0) + 1
    number = 100 + 10 * len(rows)
    armed = dict(campaign=campaign, race=race, kind=kind, generation=guard.generation, sequence=top, number=number)
    if kind == "save":
        armed["execution_id"] = store.create(sample(campaign, number, top)).execution_id
    return armed


def _barrier(spark, armed, worker):
    table = name_of(armed["campaign"], "barrier")
    spark.sql(f"INSERT INTO {table} VALUES (:race, :worker)", args={"race": armed["race"], "worker": worker}).collect()
    deadline = monotonic() + WAIT_SECONDS
    while monotonic() < deadline:
        here = [row["worker"] for row in spark.sql(
            f"SELECT worker FROM {table} WHERE race = :race", args={"race": armed["race"]}).collect()]
        if sorted(here) == ["A", "B"]:
            return
        require(len(here) < 2, "A worker joined twice")
        sleep(POLL_SECONDS)
    raise RuntimeError("The other session did not arrive")


def contend(spark, armed, worker, execution):
    """Write at the same moment as the other session. Returns who won, never retries."""
    ready(spark)
    require(worker in ("A", "B") and isinstance(execution, str) and execution.strip(), "Worker and execution required")
    store = ProbeStore(spark, armed["campaign"], gate=lambda: _barrier(spark, armed, worker))
    kind, offset = armed["kind"], 0 if worker == "A" else 1
    if kind in ("create", "sequence"):
        require(not store._rows("admission_sequence = :sequence", sequence=armed["sequence"]),
                "Create-race target was pre-armed by another probe")
    try:
        if kind == "acquire":
            seen = store.guard()
            require(seen.free and seen.generation == armed["generation"], "Not a simultaneous attempt")
            store.acquire(seen, f"race-{worker}", str(offset + 1))
        elif kind == "save":
            row = store.find(armed["execution_id"])
            require(row.revision == 1, "Not a simultaneous attempt")
            store.save(row, bronze_run_id=f"race-{worker}")
        else:  # the same night twice, or two nights with the same sequence
            row = sample(armed["campaign"], armed["number"] + (offset if kind == "sequence" else 0), armed["sequence"])
            store.create(replace(row, code_commit=("a" if worker == "A" else "b") * 40))
    except Exception as exc:
        condition = _extract_condition(exc)
        if not (isinstance(exc, st.StateConflict) or _is_supported_condition(condition)):
            raise  # an outage is not a lost race
        return dict(worker=worker, execution=execution, won=False, reason=condition or type(exc).__name__)
    return dict(worker=worker, execution=execution, won=True, reason=None)


def judge(spark, armed, outcomes):
    """Exactly one winner, exactly one effect, and the effect is the winner's."""
    ready(spark)
    require(sorted(o["worker"] for o in outcomes) == ["A", "B"] and len({o["execution"] for o in outcomes}) == 2,
            "Two independent executions are required")
    winners = [o["worker"] for o in outcomes if o["won"]]
    require(len(winners) == 1, f"Expected one winner, got {winners}")
    store, kind = ProbeStore(spark, armed["campaign"]), armed["kind"]
    if kind == "acquire":
        guard = store.guard()
        require((guard.generation, guard.execution_id) == (armed["generation"] + 1, f"race-{winners[0]}"),
                "The guard does not show one acquisition by the winner")
        store.release(guard)
    elif kind == "save":
        row = store.find(armed["execution_id"])
        require((row.revision, row.bronze_run_id) == (2, f"race-{winners[0]}"), "Not exactly one update")
    else:
        rows = store._rows("admission_sequence = :sequence", sequence=armed["sequence"])
        require([row.code_commit[0] for row in rows] == [winners[0].lower()], "Not exactly one new row")
    return dict(race=armed["race"], winner=winners[0], loser_reason=next(o["reason"] for o in outcomes if not o["won"]))


# ----- termination evidence -----------------------------------------------------------

def termination_facts(job_run_id):
    """What the platform can prove about a job run. Read-only API calls."""
    return asdict(termination.verify(job_run_id))
