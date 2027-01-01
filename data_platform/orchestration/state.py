"""Durable orchestration state in two test-only Delta tables.

``metadata_pipeline_executions`` holds one row per logical night and
``metadata_orchestration_guard`` one row that admits a single execution at a
time. Its generation only grows and orders the nights. Setup script 17 defines both. They are not among the tables Gold pins,
so writing them cannot disturb a Gold capture.

Only the admitted execution writes an execution row. Every write is one
conditional statement on one row, confirmed by reading it back: a statement that
matched nothing is never mistaken for success. The guard never expires.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from uuid import uuid4

from .termination import canonical_job_run_id

OPEN = "OPEN"                                # admitted; stages may write
INTERRUPTED = "INTERRUPTED"                  # an outcome is unsettled; the guard stays with it
FAILED = "FAILED"                            # settled without success
COMPLETE = "COMPLETE"                        # every stage succeeded
RECOVERED_DATA_ONLY = "RECOVERED_DATA_ONLY"  # a later night finished and verified its data

UNFINISHED_RUNS = ("CREATED", "RUNNING")
RESOURCE = "orchestration"
CRITICAL_BRONZE_FAILURE = "critical_dq_failure"  # error_code written by ingestion_service

_TEXT = ("execution_id", "pipeline_name", "scope_id", "logical_date", "label", "status",
         "job_run_id", "code_commit", "config_sha256", "bronze_run_id", "silver_run_id",
         "gold_run_id", "error_code", "write_token")
_JSON = ("generations_json", "plan_json", "publication_json")
_COLUMNS = (*_TEXT, *_JSON, "admission_sequence", "revision")
_IMMUTABLE = {"execution_id", "pipeline_name", "scope_id", "logical_date", "label",
              "config_sha256", "admission_sequence", "revision", "write_token"}


class StateConflict(RuntimeError):
    """A conditional write did not take effect, or stored state is inconsistent."""


@dataclass(frozen=True)
class ExecutionRow:
    execution_id: str
    pipeline_name: str
    scope_id: str
    logical_date: str
    label: str
    status: str
    job_run_id: str
    code_commit: str
    config_sha256: str
    admission_sequence: int    # guard generation of the first admission; orders nights
    bronze_run_id: str = None
    silver_run_id: str = None
    gold_run_id: str = None
    error_code: str = None
    write_token: str = None
    generations: dict = field(default_factory=dict)  # stage -> generation of its recorded run
    plan: dict = None          # pages, total and stability reported by the adapter
    publication: dict = None   # outcome of the durable test publication
    revision: int = 1

    def run_id(self, stage):
        return getattr(self, f"{stage}_run_id")


@dataclass(frozen=True)
class Guard:
    generation: int
    execution_id: str
    job_run_id: str
    reviews: dict  # operator statements: a Bronze run id, or job_run:<id> of a run that ended

    @property
    def free(self):
        return self.execution_id is None


def _dump(value):
    return None if value is None else json.dumps(value, sort_keys=True, separators=(",", ":"))


def _load(text):
    return None if text is None else json.loads(text)


def valid_plan(plan):
    """A usable page plan: at least one page and a known, nonnegative total."""
    return (isinstance(plan, dict) and type(plan.get("pages")) is int and plan["pages"] > 0
            and type(plan.get("total")) is int and plan["total"] >= 0)


def _value(name, value):
    """A named parameter, or a literal NULL: an untyped NULL parameter has no column type."""
    return "NULL" if value is None else f":{name}"


class Store:
    def __init__(self, spark, clock=None):
        from data_platform.gold.inputs import table  # refuses anything outside joblens.test
        self._spark = spark
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._name = lambda key: table("metadata", key)

    def _sql(self, text, **args):
        return self._spark.sql(text, args=args).collect()

    def _now_us(self):
        delta = self._clock() - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds

    # ----- execution rows -------------------------------------------------------------

    def _rows(self, where, **args):
        found = self._sql(f"SELECT {', '.join(_COLUMNS)} FROM {self._name('pipeline_executions')} "
                          f"WHERE {where} ORDER BY admission_sequence, execution_id", **args)
        return [ExecutionRow(
            **{name: row[name] for name in _TEXT}, revision=row["revision"],
            admission_sequence=row["admission_sequence"],
            generations=_load(row["generations_json"]) or {}, plan=_load(row["plan_json"]),
            publication=_load(row["publication_json"])) for row in found]

    def _one(self, where, **args):
        rows = self._rows(where, **args)
        if len(rows) > 1:
            raise StateConflict("several execution rows where one was expected")
        return rows[0] if rows else None

    def find(self, execution_id):
        return self._one("execution_id = :id", id=execution_id)

    def find_by_run(self, run_id):
        return self._one("bronze_run_id = :id OR silver_run_id = :id OR gold_run_id = :id", id=run_id)

    def unfinished(self):
        """Open or interrupted nights of every scope, configured or not, oldest first."""
        return self._rows("status IN (:open, :interrupted)", open=OPEN, interrupted=INTERRUPTED)

    def has_later(self, row):
        """True when another night of the scope was admitted after this one."""
        return bool(self._rows("scope_id = :scope AND admission_sequence > :sequence",
                               scope=row.scope_id, sequence=row.admission_sequence))

    def create(self, row):
        """Insert a new night. Its sequence must exceed every stored one."""
        token, now = uuid4().hex, self._now_us()
        values = {name: getattr(row, name) for name in _TEXT}
        values.update(write_token=token, generations_json=_dump(row.generations),
                      plan_json=_dump(row.plan), publication_json=_dump(row.publication),
                      admission_sequence=row.admission_sequence, revision=1)
        table = self._name("pipeline_executions")
        self._sql(
            f"INSERT INTO {table} ({', '.join(_COLUMNS)}, created_at, updated_at) "
            f"SELECT {', '.join(_value(name, values[name]) for name in _COLUMNS)}, "
            f"timestamp_micros(:now), timestamp_micros(:now) "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE execution_id = :execution_id "
            f"OR admission_sequence >= :admission_sequence)",
            now=now, **{name: value for name, value in values.items() if value is not None})
        return self._confirm(row.execution_id, token)

    def save(self, row, **changes):
        """One revision-checked update of the row that was read."""
        if not changes or set(changes) & _IMMUTABLE or not set(changes) <= set(ExecutionRow.__dataclass_fields__):
            raise ValueError("not a changeable execution field")
        token = uuid4().hex
        columns = {f"{name}_json" if name in ("generations", "plan", "publication") else name:
                   _dump(value) if name in ("generations", "plan", "publication") else value
                   for name, value in changes.items()}
        self._sql(
            f"UPDATE {self._name('pipeline_executions')} SET "
            f"{', '.join(f'{name} = {_value(name, value)}' for name, value in columns.items())}, "
            f"write_token = :token, "
            f"revision = revision + 1, updated_at = timestamp_micros(:now) "
            f"WHERE execution_id = :id AND revision = :revision",
            token=token, now=self._now_us(), id=row.execution_id, revision=row.revision,
            **{name: value for name, value in columns.items() if value is not None})
        return self._confirm(row.execution_id, token)

    def _confirm(self, execution_id, token):
        row = self.find(execution_id)
        if row is None or row.write_token != token:
            raise StateConflict("the execution row was changed by another writer")
        return row

    # ----- admission guard ------------------------------------------------------------

    def guard(self):
        rows = self._sql("SELECT resource, generation, execution_id, job_run_id, acquired_at, reviews_json "
                         f"FROM {self._name('orchestration_guard')} LIMIT 2")
        if len(rows) != 1 or rows[0]["resource"] != RESOURCE:
            raise StateConflict("the orchestration guard is missing or not a single row")
        row = rows[0]
        owner = [row[name] is None for name in ("execution_id", "job_run_id", "acquired_at")]
        if any(owner) != all(owner) or type(row["generation"]) is not int or row["generation"] < 0:
            raise StateConflict("the orchestration guard has an incomplete owner or generation")
        if not all(owner) and not canonical_job_run_id(row["job_run_id"]):
            raise StateConflict("the orchestration guard names an invalid job run")
        return Guard(row["generation"], row["execution_id"], row["job_run_id"],
                     _load(row["reviews_json"]) or {})

    def acquire(self, seen, execution_id, job_run_id):
        """Take the guard exactly as it was seen: free, or held by an owner proven ended."""
        self._sql(
            f"UPDATE {self._name('orchestration_guard')} SET generation = generation + 1, "
            f"execution_id = :execution, job_run_id = :job, acquired_at = timestamp_micros(:now) "
            f"WHERE resource = :resource AND generation = :generation",
            execution=execution_id, job=job_run_id, now=self._now_us(), resource=RESOURCE,
            generation=seen.generation)
        held = self.guard()
        if (held.generation, held.execution_id, held.job_run_id) != (
                seen.generation + 1, execution_id, job_run_id):
            raise StateConflict("another execution was admitted first")
        return held

    def release(self, held):
        self._sql(
            f"UPDATE {self._name('orchestration_guard')} SET generation = generation + 1, "
            f"execution_id = NULL, job_run_id = NULL, acquired_at = NULL "
            f"WHERE resource = :resource AND generation = :generation "
            f"AND execution_id = :execution AND job_run_id = :job",
            resource=RESOURCE, generation=held.generation, execution=held.execution_id,
            job=held.job_run_id)
        now = self.guard()
        if (now.execution_id, now.job_run_id) == (held.execution_id, held.job_run_id):
            raise StateConflict("release of the orchestration guard was not confirmed")

    def hand_back(self, held, previous):
        """Undo a takeover whose proof did not hold: the earlier owner may still be writing."""
        self._sql(
            f"UPDATE {self._name('orchestration_guard')} SET generation = generation + 1, "
            f"execution_id = :execution, job_run_id = :job, acquired_at = timestamp_micros(:now) "
            f"WHERE resource = :resource AND generation = :generation "
            f"AND execution_id = :mine AND job_run_id = :my_job",
            execution=previous.execution_id, job=previous.job_run_id, now=self._now_us(),
            resource=RESOURCE, generation=held.generation, mine=held.execution_id,
            my_job=held.job_run_id)
        now = self.guard()
        if (now.execution_id, now.job_run_id) != (previous.execution_id, previous.job_run_id):
            raise StateConflict("the orchestration guard was not handed back")

    def record_review(self, run_id, note):
        """Operator step: a critical Bronze failure was reviewed and later nights may run.

        Accepts exactly the runs that block a configured scope. Silver writes the same
        error code, so the code alone does not identify a Bronze run.
        """
        from .context import SCOPES
        if not isinstance(note, str) or not note.strip():
            raise ValueError("a review needs a note")
        if not any(run_id in self.critical_bronze_failures(scope) for scope in SCOPES.values()):
            raise ValueError("not a Bronze run of a configured scope with a critical quality failure")
        seen = self.guard()
        if not seen.free:
            raise StateConflict("an execution is admitted; review after it has closed")
        self._state(seen, run_id, {"note": note.strip()})

    def record_termination(self, job_run_id, *, termination_record, statement_history, operator,
                           approval, terminated, outstanding_statements):
        """Operator step: independent proof that a job run ended and sent no open statement.

        Same evidence as the Gold ownership runbook asks for. It is used only where the
        APIs cannot give the proof: the run is no longer known, or it is terminated but
        its statements cannot be listed. It never overrules an active run, an open
        statement or a service that did not answer.
        """
        texts = dict(termination_record=termination_record, statement_history=statement_history,
                     operator=operator, approval=approval)
        if not all(isinstance(text, str) and text.strip() for text in texts.values()):
            raise ValueError("every reference of the statement is required")
        if terminated is not True or type(outstanding_statements) is not int or outstanding_statements != 0:
            raise ValueError("only a terminated run without outstanding statements can be stated")
        if not canonical_job_run_id(job_run_id):
            raise ValueError("not a canonical job run id")
        seen = self.guard()
        if not seen.free and seen.job_run_id != job_run_id:
            raise StateConflict("another job run is admitted; wait until it has closed")
        self._state(seen, f"job_run:{job_run_id}", {name: text.strip() for name, text in texts.items()})

    def termination_statement(self, job_run_id):
        return self.guard().reviews.get(f"job_run:{job_run_id}")

    def _state(self, seen, key, body):
        entry = {**body, "at_us": self._now_us()}
        self._sql(
            f"UPDATE {self._name('orchestration_guard')} SET generation = generation + 1, "
            f"reviews_json = :reviews WHERE resource = :resource AND generation = :generation",
            reviews=_dump({**seen.reviews, key: entry}), resource=RESOURCE, generation=seen.generation)
        if self.guard().reviews.get(key) != entry:
            raise StateConflict("the statement was not recorded")

    def unreviewed_failures(self, scope):
        """Bronze runs with a critical quality failure that no operator has reviewed."""
        return sorted(set(self.critical_bronze_failures(scope)) - set(self.guard().reviews))

    # ----- read-only views of service state -------------------------------------------

    _RUN = ("SELECT run_id, pipeline_name, source_id, country_code, role_id, status, error_code, "
            "dictionary_version, unix_micros(started_at) AS started_us FROM {table} WHERE ")

    def _runs(self, where, **args):
        return self._sql(self._RUN.format(table=self._name("pipeline_runs")) + where, **args)

    def stage_run(self, run_id):
        """The run row a service wrote. This, not a return value, decides an outcome."""
        rows = self._runs("run_id = :id LIMIT 2", id=run_id)
        if len(rows) > 1:
            raise StateConflict("duplicate pipeline run")
        return rows[0] if rows else None

    def open_runs(self, scope):
        """Unfinished runs of the source and country. Each blocks Gold."""
        return self._runs(
            "source_id = :source AND country_code = :country AND status IN (:created, :running) "
            "ORDER BY run_id", source=scope.source_id, country=scope.country_code,
            created=UNFINISHED_RUNS[0], running=UNFINISHED_RUNS[1])

    def critical_bronze_failures(self, scope):
        return [row["run_id"] for row in self._runs(
            "source_id = :source AND country_code = :country AND status = 'FAILED' "
            "AND error_code = :code AND role_id NOT IN ('silver', 'gold') ORDER BY run_id",
            source=scope.source_id, country=scope.country_code, code=CRITICAL_BRONZE_FAILURE)]

    # Page number exactly as Gold reads it: a JSON integer, nothing coerced from text.
    _PAGE = ("CASE WHEN schema_of_variant(variant_get(request_params, '$.page', 'variant')) = 'BIGINT' "
             "THEN try_variant_get(request_params, '$.page', 'int') END")

    def requests_complete(self, run_id, plan, scope):
        """True when the manifest proves the whole plan: one successful attempt per page.

        Gold accepts nothing else as coverage evidence. A crash during a page request
        leaves a SKIPPED attempt behind, although the recovered run ends SUCCESS.
        """
        if not valid_plan(plan):
            return False
        rows = self._sql(f"SELECT source_id, scope_id, request_status, records_received, {self._PAGE} AS page "
                         f"FROM {self._name('query_manifests')} WHERE run_id = :id", id=run_id)
        return (all(row["source_id"] == scope.source_id and row["scope_id"] == scope.scope_id
                    and row["request_status"] == "SUCCESS" and type(row["page"]) is int
                    and type(row["records_received"]) is int and row["records_received"] >= 0
                    for row in rows)
                and sorted(row["page"] for row in rows) == list(range(1, plan["pages"] + 1))
                and sum(row["records_received"] for row in rows) == plan["total"])

    def checks_passed(self, run_id, stage):
        """True when every required critical check of a Bronze or Silver run passed exactly once."""
        from data_platform.quality import bronze_checks, silver_checks
        required = {"bronze": bronze_checks, "silver": silver_checks}[stage].CRITICAL_CHECKS
        rows = self._sql(f"SELECT check_id, severity, result_status FROM {self._name('data_quality_results')} "
                         "WHERE run_id = :id AND layer = :layer", id=run_id, layer=stage)
        found = [row["check_id"] for row in rows]
        return (all(found.count(check) == 1 for check in required)
                and all(row["result_status"] == "PASS" for row in rows
                        if row["severity"] == "CRITICAL" or row["check_id"] in required))

    def checkpoint_run(self, scope_id):
        rows = self._sql(f"SELECT last_successful_run_id FROM {self._name('checkpoints')} "
                         f"WHERE scope_id = :scope LIMIT 2", scope=scope_id)
        return rows[0]["last_successful_run_id"] if len(rows) == 1 else None

    def gold_owner(self):
        """Run id that holds the Gold writer guard, or None. The guard itself is Gold's."""
        rows = self._sql("SELECT resource, generation, owner, run_id, acquired_at "
                         f"FROM {self._name('gold_writer_guard')} LIMIT 2")
        if len(rows) != 1 or rows[0]["resource"] != "gold":
            raise StateConflict("the Gold writer guard is missing, foreign or not a single row")
        empty = [rows[0][name] is None for name in ("owner", "run_id", "acquired_at")]
        if any(empty) != all(empty) or type(rows[0]["generation"]) is not int or rows[0]["generation"] < 0:
            raise StateConflict("the Gold writer guard has an incomplete owner or generation")
        return None if rows[0]["owner"] is None else rows[0]["run_id"]
