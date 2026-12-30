"""Durable orchestration state in two test-only Delta tables.

``metadata_pipeline_executions`` holds one row per logical night and
``metadata_orchestration_guard`` one row that admits a single execution at a
time. Setup script 17 defines both. They are not among the tables Gold pins,
so writing them cannot disturb a Gold capture.

Only the admitted execution writes an execution row. Every write is one
conditional statement on one row, confirmed by reading it back: a statement that
matched nothing is never mistaken for success. The guard never expires.
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from uuid import uuid4

OPEN = "OPEN"                                # admitted; stages may write
INTERRUPTED = "INTERRUPTED"                  # closed while a stage run was unfinished
FAILED = "FAILED"                            # closed; every started stage run is terminal
COMPLETE = "COMPLETE"                        # every stage succeeded
RECOVERED_DATA_ONLY = "RECOVERED_DATA_ONLY"  # a later night finished its data; never resumes

UNFINISHED_RUNS = ("CREATED", "RUNNING")
RESOURCE = "orchestration"
CRITICAL_BRONZE_FAILURE = "critical_dq_failure"  # error_code written by ingestion_service

_TEXT = ("execution_id", "pipeline_name", "scope_id", "logical_date", "label", "status",
         "job_run_id", "code_commit", "config_sha256", "bronze_run_id", "silver_run_id",
         "gold_run_id", "error_code", "write_token")
_JSON = ("generations_json", "plan_json", "publication_json")
_COLUMNS = (*_TEXT, *_JSON, "revision")
_IMMUTABLE = {"execution_id", "pipeline_name", "scope_id", "logical_date", "label",
              "config_sha256", "revision", "write_token"}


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
    bronze_run_id: str = None
    silver_run_id: str = None
    gold_run_id: str = None
    error_code: str = None
    write_token: str = None
    generations: dict = field(default_factory=dict)  # stage -> generation of its recorded run
    plan: dict = None          # pages, total and stability reported by the adapter
    publication: dict = None   # outcome of the publication rehearsal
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
                          f"WHERE {where} ORDER BY created_at, execution_id", **args)
        return [ExecutionRow(
            **{name: row[name] for name in _TEXT}, revision=row["revision"],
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

    def unfinished(self, scope_id):
        return self._rows("scope_id = :scope AND status IN (:open, :interrupted)",
                          scope=scope_id, open=OPEN, interrupted=INTERRUPTED)

    def has_later(self, row):
        """True when another night of the scope was admitted after this one."""
        rows = self._rows("scope_id = :scope", scope=row.scope_id)
        return bool(rows) and rows[-1].execution_id != row.execution_id

    def create(self, row):
        token, now = uuid4().hex, self._now_us()
        values = {name: getattr(row, name) for name in _TEXT}
        values.update(write_token=token, generations_json=_dump(row.generations),
                      plan_json=_dump(row.plan), publication_json=_dump(row.publication), revision=1)
        table = self._name("pipeline_executions")
        self._sql(
            f"INSERT INTO {table} ({', '.join(_COLUMNS)}, created_at, updated_at) "
            f"SELECT {', '.join(_value(name, values[name]) for name in _COLUMNS)}, "
            f"timestamp_micros(:now), timestamp_micros(:now) "
            f"WHERE NOT EXISTS (SELECT 1 FROM {table} WHERE execution_id = :execution_id)",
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
        rows = self._sql("SELECT resource, generation, execution_id, job_run_id, reviews_json "
                         f"FROM {self._name('orchestration_guard')} LIMIT 2")
        if len(rows) != 1 or rows[0]["resource"] != RESOURCE:
            raise StateConflict("the orchestration guard is missing or not a single row")
        row = rows[0]
        if (row["execution_id"] is None) != (row["job_run_id"] is None):
            raise StateConflict("the orchestration guard has an incomplete owner")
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
        if self.guard().generation <= held.generation:
            raise StateConflict("release of the orchestration guard was not confirmed")

    def record_review(self, run_id, note):
        """Operator step: a critical Bronze failure was reviewed and later nights may run."""
        if not isinstance(note, str) or not note.strip():
            raise ValueError("a review needs a note")
        run = self.stage_run(run_id)
        if run is None or (run["status"], run["error_code"]) != ("FAILED", CRITICAL_BRONZE_FAILURE):
            raise ValueError("not a Bronze run with a critical quality failure")
        seen = self.guard()
        if not seen.free:
            raise StateConflict("an execution is admitted; review after it has closed")
        self._state(seen, run_id, note)

    def record_job_run_ended(self, job_run_id, note):
        """Operator step for a job run that Databricks no longer knows: it certainly ended.

        Used only when the Jobs API cannot answer. It never overrules an answer.
        """
        if not isinstance(note, str) or not note.strip():
            raise ValueError("the statement needs a note")
        if not isinstance(job_run_id, str) or not job_run_id.isdecimal():
            raise ValueError("not a job run id")
        seen = self.guard()
        if not seen.free and seen.job_run_id != job_run_id:
            raise StateConflict("another job run is admitted; wait until it has closed")
        self._state(seen, f"job_run:{job_run_id}", note)

    def _state(self, seen, key, note):
        entry = {"note": note.strip(), "at_us": self._now_us()}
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
        """Unfinished runs of the source and country, oldest first. Each blocks Gold."""
        return self._runs(
            "source_id = :source AND country_code = :country AND status IN (:created, :running) "
            "ORDER BY started_at, run_id", source=scope.source_id, country=scope.country_code,
            created=UNFINISHED_RUNS[0], running=UNFINISHED_RUNS[1])

    def critical_bronze_failures(self, scope):
        return [row["run_id"] for row in self._runs(
            "source_id = :source AND country_code = :country AND status = 'FAILED' "
            "AND error_code = :code AND role_id NOT IN ('silver', 'gold') ORDER BY run_id",
            source=scope.source_id, country=scope.country_code, code=CRITICAL_BRONZE_FAILURE)]

    def requests_complete(self, run_id, pages):
        """True when the run has one successful attempt per page and no other attempt.

        Gold accepts nothing else as coverage evidence. A crash during a page request
        leaves a SKIPPED attempt behind, although the recovered run ends SUCCESS.
        """
        rows = self._sql(f"SELECT request_status, records_received FROM {self._name('query_manifests')} "
                         "WHERE run_id = :id", id=run_id)
        return len(rows) == pages and all(
            row["request_status"] == "SUCCESS" and row["records_received"] is not None for row in rows)

    def checkpoint_run(self, scope_id):
        rows = self._sql(f"SELECT last_successful_run_id FROM {self._name('checkpoints')} "
                         f"WHERE scope_id = :scope LIMIT 2", scope=scope_id)
        return rows[0]["last_successful_run_id"] if len(rows) == 1 else None

    def gold_owner(self):
        """Run id that holds the Gold writer guard, or None. The guard itself is Gold's."""
        rows = self._sql(f"SELECT owner, run_id FROM {self._name('gold_writer_guard')} LIMIT 2")
        if len(rows) != 1:
            raise StateConflict("the Gold writer guard is missing or not a single row")
        return None if rows[0]["owner"] is None else rows[0]["run_id"]
