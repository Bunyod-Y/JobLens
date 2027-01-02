"""Snapshot storage, publication registry and publisher guard in three test-only Delta tables.

A snapshot is at most 2,000,000 bytes, so its files fit in table rows and one store
offers every primitive the publisher needs. Setup script 19 defines the tables:

  metadata_publication_objects    one row per object, content as BINARY
  metadata_publication_registry   one row per publication, the record as canonical JSON
  metadata_publisher_guard        exactly one row, never created or reset here

Every write is ONE conditional statement on ONE row of a Serializable table, confirmed
by reading a write-unique token back. A failed statement has one of two meanings:

  * Delta named a write conflict: it was refused and has no effect. The condition is
    read again, and the statement repeated only while the condition still holds.
  * Anything else: the outcome is unknown, because a remote statement can outlive its
    connection. That is a StorageError and never a retry. The storage declares
    ``settled_writes=False``, so the publisher then looks for itself or keeps its guard.

Nothing here spans two rows, two tables or Gold: the publisher's protocol stays as it is.
None of the tables is pinned by a Gold capture. No public location is involved.
"""
from base64 import b64encode
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
import re
import threading
from typing import NamedTuple
from uuid import uuid4

from .canonical import epoch_micros, sha256_hex, strict_loads, utc_micros
from .errors import (ContractViolation, IllegalTransition, ObjectExists, ObjectNotFound,
                     OwnershipLost, PreconditionFailed, PublisherBusy, RegistryConflict, StorageError)
from .guard import RESOURCE, TERMINATION_CONFIRMED, GuardClaim, PublisherGuard
from .registry import (_SNAPSHOT_ID, TRANSITIONS, VALIDATING, PublicationRecord, PublicationRegistry,
                       _encode, check_update)
from .storage import IMMUTABLE_PREFIX, SnapshotStorage, StorageCapabilities, StoredObject

# Conditions with which Delta refuses a commit. Exact names only: an unknown one is an
# unknown outcome. This is the complete list of the Databricks documentation for the three
# kinds, plus the write conflict. What was seen where: docs/durable_publication.md
_HINTS = ("ALLOTTED_TIME_EXCEEDED CHANGE_TYPE_COLUMN METADATA_CHANGE PARTITIONED_TABLE_WITHOUT_MERGE_SOURCE "
          "PREDICATES_NEED_REWRITE PROTOCOL_CHANGE ROW_LEVEL_CHANGES WHOLE_TABLE_READ WHOLE_TABLE_REPLACE "
          "WITHOUT_HINT WITH_PARTITION_HINT").split()
CONFLICTS = frozenset({"DELTA_CONCURRENT_WRITE"} | {
    f"DELTA_CONCURRENT_{kind}{hint}" for kind in ("APPEND", "DELETE_READ", "DELETE_DELETE")
    for hint in ("", *(f".{name}" for name in _HINTS))} | {
    f"DELTA_CONCURRENT_{kind}.EMPTY_READ_PREDICATES" for kind in ("DELETE_READ", "DELETE_DELETE")})
# The same four conflicts as Python classes. Databricks Connect builds them from the message
# alone and drops the condition name. The classes for metadata, protocol and transaction
# conflicts and their common base are left out on purpose: those stay unknown.
CONFLICT_TYPES = ("ConcurrentWriteException", "ConcurrentAppendException", "ConcurrentDeleteReadException",
                  "ConcurrentDeleteDeleteException")
# The guard serializes publishers, so a repeated conflict means something else is wrong.
ATTEMPTS = 3
# Accepts exactly the keys of the CHECK constraint of script 19. No other object can exist.
_KEY = re.compile(r"data/(current|v/[A-Za-z0-9][A-Za-z0-9_-]{0,63}/[a-z]{1,32})\.json", re.ASCII)


def _condition(exc):
    try:
        condition = exc.getCondition()
    except Exception:
        return None
    return condition if type(condition) is str else None


def _refusal(exc):
    """What proves that Delta refused the commit, so that the statement has no effect: a listed
    condition name or, only when the exception has no name at all, one of the four classes.
    None for everything else: the outcome is unknown. Message text is never used."""
    condition = _condition(exc)
    if condition is not None:
        return condition if condition in CONFLICTS else None
    try:
        from delta import exceptions as known
    except Exception:  # not installed, or not usable with this PySpark
        return None
    kinds = tuple(kind for kind in (getattr(known, name, None) for name in CONFLICT_TYPES) if isinstance(kind, type))
    return _kind(exc) if isinstance(exc, kinds) else None


def _kind(exc):
    return f"{type(exc).__module__}.{type(exc).__qualname__}"


class _Silence:
    """Counts the protected contexts of all threads. The loggers belong to the whole process,
    so the first context remembers their state and only the last one to end restores it."""

    def __init__(self):
        self._lock, self._active, self._before = threading.Lock(), 0, []

    def begin(self):
        with self._lock:
            if self._active == 0:
                self._before = [(logger, logger.disabled) for logger in self._loggers()]
            for logger, _ in self._before:  # every time: other code may have enabled them since
                logger.disabled = True
            self._active += 1

    def end(self):
        with self._lock:
            self._active -= 1
            if self._active == 0:
                for logger, disabled in self._before:
                    logger.disabled = disabled
                self._before = []

    @staticmethod
    def _loggers():
        try:
            from pyspark.logger import PySparkLogger  # must create them: it adds its own methods
        except ImportError:
            return []
        return [PySparkLogger.getLogger(name) for name in ("SQLQueryContextLogger", "DataFrameQueryContextLogger")]


_silence = _Silence()


@contextmanager
def _unlogged():
    """PySpark logs a failed statement with its bound values, which can hold evidence references.
    Safe to nest and to use from several threads at once."""
    _silence.begin()
    try:
        yield
    finally:
        _silence.end()


class _DeltaTable:
    unreadable = StorageError  # raised when a read fails
    open_writes = 0  # how many writes of this adapter ever raised without a known outcome

    def __init__(self, spark, key, clock=None):
        from data_platform.config import settings
        from data_platform.gold.inputs import table
        from data_platform.shared import metadata_reader
        # The other safety switches are the publisher's gate: they stop a publication, never a
        # takedown. metadata_reader can hold its own copy of the settings.
        if settings.ENVIRONMENT != metadata_reader._settings.ENVIRONMENT:
            raise StorageError("the copies of the settings name different environments")
        self._spark = spark
        self._name = table("metadata", key)  # refuses anything outside the environment
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        # Create-only inserts are only exclusive on a Serializable table.
        try:
            rows = self._query(f"DESCRIBE DETAIL {self._name}")
        except self.unreadable as failure:
            raise StorageError(str(failure)) from None
        if (len(rows) != 1 or rows[0]["format"] != "delta"
                or dict(rows[0]["properties"] or {}).get("delta.isolationLevel") != "Serializable"):
            raise StorageError(f"{self._name} is not a Serializable Delta table")

    def _now_us(self):
        return epoch_micros(self._clock())

    def _reason(self, action, exc):
        # Never the driver's own message: it can quote statement parameters.
        return f"{self._name} {action} ({_condition(exc) or type(exc).__name__})"

    def _failed(self, kind, action, exc):
        failure = kind(self._reason(action, exc))
        failure.detail = _condition(exc) or _kind(exc)  # for a receipt: a name, never a message
        return failure

    def _query(self, text, **args):
        try:
            with _unlogged():
                return self._spark.sql(text, args=args).collect()
        except Exception as exc:
            raise self._failed(self.unreadable, "could not be read", exc) from None

    def _write(self, text, **args):
        """True when the statement ended, False when Delta refused it as a conflict."""
        try:
            with _unlogged():
                self._spark.sql(text, args=args).collect()
        except Exception as exc:
            if _refusal(exc) is not None:
                return False
            self.open_writes += 1
            raise self._failed(StorageError, "write has no known outcome", exc) from None
        except BaseException:  # interrupted from outside; the statement goes on without us
            self.open_writes += 1
            raise
        return True

    # Every statement here is conditional, so a lost one can take effect only while its
    # condition holds. That is what makes "still open" a question the table can answer.

    def _open(self):
        """Lost statements by id: a call that says whether each can still take effect."""
        return self.__dict__.setdefault("_lost", {})

    @contextmanager
    def _watched(self, name, possible):
        """Remember the statement of this block if its outcome is unknown."""
        before = self.open_writes
        try:
            yield
        finally:
            if self.open_writes > before:
                self._open()[name] = possible

    def unresolved_writes(self):
        for name, possible in list(self._open().items()):
            try:
                if possible():
                    continue
            except Exception:
                continue  # not readable now, so not settled
            self._open().pop(name, None)
        return tuple(self._open())

    def _contended(self, ended):
        """Called when a statement changed nothing although its condition still holds."""
        if ended:
            self.open_writes += 1
            raise StorageError(f"{self._name} does not show a finished write")


class DeltaSnapshotStorage(_DeltaTable, SnapshotStorage):
    """Artifacts as table rows. Private storage: a browser can read none of it.

    A deleted row stays in the table history until VACUUM removes it (7 days by default).
    """

    def __init__(self, spark, clock=None):
        super().__init__(spark, "publication_objects", clock)

    @property
    def capabilities(self):
        from data_platform.config.settings import ENVIRONMENT
        return StorageCapabilities(visibility="test" if ENVIRONMENT == "test" else "private", conditional_create=True,
                                   conditional_replace=True, conditional_delete=True,
                                   strong_readback=True, settled_writes=False,
                                   cache_control=True, purge=False)

    @staticmethod
    def _checked(key, data=b""):
        if type(key) is not str or not _KEY.fullmatch(key):
            raise StorageError("unsafe storage key")
        if type(data) is not bytes:
            raise StorageError("object data must be bytes")  # never coerced

    def _row(self, key, columns):
        rows = self._query(f"SELECT {columns} FROM {self._name} WHERE object_key = :key LIMIT 2", key=key)
        if len(rows) > 1:
            raise StorageError(f"several stored objects share the key {key}")
        if rows:
            self._open().pop(rows[0]["version"], None)  # seen: that write landed, whatever follows
        return rows[0] if rows else None

    def _version(self, key):
        row = self._row(key, "version")
        return None if row is None else row["version"]

    def _content(self, data, cache_control):
        return dict(content=b64encode(data).decode("ascii"), bytes=len(data),
                    sha=sha256_hex(data), cache=cache_control, now=self._now_us())

    def _insert(self, key, data, cache_control):
        """The new version, or None when the key is taken."""
        token = uuid4().hex
        # Only seeing the own version settles a lost insert: another object under the key can
        # be deleted again, and then the insert could still land.
        with self._watched(token, lambda: self._version(key) != token):
            for _ in range(ATTEMPTS):
                ended = self._write(
                    f"INSERT INTO {self._name} (object_key, content, byte_count, content_sha256, "
                    f"cache_control, version, created_at, updated_at) "
                    f"SELECT :key, unbase64(:content), :bytes, :sha, :cache, :token, "
                    f"timestamp_micros(:now), timestamp_micros(:now) "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {self._name} WHERE object_key = :key)",
                    key=key, token=token, **self._content(data, cache_control))
                version = self._version(key)
                if version is not None:
                    return token if version == token else None
                self._contended(ended)
        raise StorageError(f"writes of {key} keep conflicting")

    def create(self, key, data, *, cache_control):
        self._checked(key, data)
        version = self._insert(key, data, cache_control)
        if version is None:
            raise ObjectExists(f"object already exists: {key}")
        return version

    def read(self, key):
        self._checked(key)
        row = self._row(key, "content, version")
        if row is None:
            raise ObjectNotFound(f"object not found: {key}")
        # Returned as stored, damaged or not: the publisher compares it with pinned digests.
        return StoredObject(key, bytes(row["content"]), row["version"])

    def replace(self, key, data, *, expected_version, cache_control):
        self._checked(key, data)
        if key.startswith(IMMUTABLE_PREFIX):
            raise StorageError("version folders are immutable")
        mismatch = PreconditionFailed(f"stored version of {key} does not match")
        if expected_version is None:
            version = self._insert(key, data, cache_control)
            if version is None:
                raise mismatch
            return version
        token = uuid4().hex
        with self._watched(token, lambda: self._version(key) == expected_version):  # versions never recur
            for _ in range(ATTEMPTS):
                ended = self._write(
                    f"UPDATE {self._name} SET content = unbase64(:content), byte_count = :bytes, "
                    f"content_sha256 = :sha, cache_control = :cache, version = :token, "
                    f"updated_at = timestamp_micros(:now) "
                    f"WHERE object_key = :key AND version = :expected",
                    key=key, token=token, expected=expected_version, **self._content(data, cache_control))
                version = self._version(key)
                if version == token:
                    return token
                if version != expected_version:
                    raise mismatch
                self._contended(ended)
        raise StorageError(f"writes of {key} keep conflicting")

    def delete(self, key, *, expected_version):
        self._checked(key)
        mismatch = PreconditionFailed(f"stored version of {key} does not match")
        with self._watched(uuid4().hex, lambda: self._version(key) == expected_version):
            for _ in range(ATTEMPTS):
                version = self._version(key)
                if version is None:
                    raise ObjectNotFound(f"object not found: {key}")
                if version != expected_version:
                    raise mismatch
                if self._write(f"DELETE FROM {self._name} WHERE object_key = :key AND version = :expected",
                               key=key, expected=expected_version):
                    version = self._version(key)
                    if version is None:
                        return
                    self._contended(version == expected_version)
                    raise mismatch  # replaced before the statement ran: an object is still there
        raise StorageError(f"writes of {key} keep conflicting")


class DeltaPublicationRegistry(_DeltaTable, PublicationRegistry):
    """``record_json`` is the record. The other columns repeat parts of it for monitoring
    and are compared with it on every read, so a hand-edited row is refused as corrupt.
    """

    # What the local registry raises for a record it cannot read. The publisher relies on it
    # to go on with a withdrawal that needs only the record of the live snapshot.
    unreadable = RegistryConflict

    def __init__(self, spark, clock=None):
        super().__init__(spark, "publication_registry", clock)

    @staticmethod
    def _checked(snapshot_id):
        if type(snapshot_id) is not str or not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise RegistryConflict("invalid snapshot id")

    @staticmethod
    def _columns(record):
        """Column values of a record. Refuses what cannot be stored exactly."""
        try:
            body = _encode(PublicationRecord.from_dict(record.to_dict()).to_dict()).decode("utf-8")
            return dict(id=record.snapshot_id, run=record.run_id, channel=record.channel,
                        status=record.status, revision=record.revision, body=body,
                        published=utc_micros(record.published_at), expires=utc_micros(record.expires_at),
                        updated=utc_micros(record.updated_at))
        except ContractViolation as exc:
            raise RegistryConflict("publication record holds a value that cannot be stored") from exc

    def _load(self, row):
        try:
            record = PublicationRecord.from_dict(strict_loads(row["record_json"].encode("utf-8"), js_safe=False))
            stored = self._columns(record)
        except (ContractViolation, AttributeError, TypeError, UnicodeEncodeError) as exc:
            raise RegistryConflict("publication record is corrupt") from exc
        if record.status not in TRANSITIONS or any(stored[name] != row[name] for name in (
                "id", "run", "channel", "status", "revision", "published", "expires", "updated")):
            raise RegistryConflict("publication record is corrupt")
        return record

    def _rows(self, where="1 = 1", **args):
        return self._query(
            f"SELECT snapshot_id AS id, run_id AS run, channel, status, revision, "
            f"unix_micros(published_at) AS published, unix_micros(expires_at) AS expires, "
            f"unix_micros(updated_at) AS updated, record_json, write_token FROM {self._name} WHERE {where}", **args)

    def _row(self, snapshot_id):
        rows = self._rows("snapshot_id = :id", id=snapshot_id)
        if len(rows) > 1:
            raise RegistryConflict("several publication records share one snapshot id")
        return rows[0] if rows else None

    def get(self, snapshot_id):
        self._checked(snapshot_id)
        row = self._row(snapshot_id)
        return None if row is None else self._load(row)

    def create(self, record):
        first = record.history[0] if len(record.history) == 1 else {}
        if record.status != VALIDATING or (first.get("from", ""), first.get("to")) != (None, VALIDATING):
            raise IllegalTransition("a publication starts as VALIDATING with its first history entry")
        self._checked(record.snapshot_id)
        stored, token = replace(record, revision=1), uuid4().hex
        values = self._columns(stored)
        with self._watched(token, lambda: self._row(record.snapshot_id) is None):  # records are never deleted
            for _ in range(ATTEMPTS):
                ended = self._write(
                    f"INSERT INTO {self._name} (snapshot_id, run_id, channel, status, revision, published_at, "
                    f"expires_at, updated_at, record_json, write_token) "
                    f"SELECT :id, :run, :channel, :status, :revision, timestamp_micros(:published), "
                    f"timestamp_micros(:expires), timestamp_micros(:updated), :body, :token "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {self._name} WHERE snapshot_id = :id)", token=token, **values)
                row = self._row(record.snapshot_id)
                if row is not None:
                    if row["write_token"] == token:
                        return stored
                    raise RegistryConflict("publication record already exists")
                self._contended(ended)
        raise StorageError("writes of a publication record keep conflicting")

    def update(self, record, *, expected_revision):
        self._checked(record.snapshot_id)
        changed = RegistryConflict("publication record changed concurrently")
        stored = self.get(record.snapshot_id)
        if stored is None or type(expected_revision) is not int or stored.revision != expected_revision:
            raise changed
        check_update(stored, record)
        updated, token = replace(record, revision=stored.revision + 1), uuid4().hex
        values = self._columns(updated)

        def possible():  # revisions only grow
            row = self._row(record.snapshot_id)
            return row is None or row["revision"] == expected_revision
        with self._watched(token, possible):
            for _ in range(ATTEMPTS):
                ended = self._write(
                    f"UPDATE {self._name} SET status = :status, revision = :revision, "
                    f"updated_at = timestamp_micros(:updated), record_json = :body, write_token = :token "
                    f"WHERE snapshot_id = :id AND revision = :expected", token=token, expected=expected_revision,
                    **{name: values[name] for name in ("id", "status", "revision", "updated", "body")})
                row = self._row(record.snapshot_id)
                if row is not None and row["write_token"] == token:
                    return updated
                if row is None or row["revision"] != expected_revision:
                    raise changed
                self._contended(ended)
        raise StorageError("writes of a publication record keep conflicting")

    def list(self):
        return tuple(sorted(map(self._load, self._rows()), key=lambda record: record.snapshot_id))


class DeltaPublisherGuard(_DeltaTable, PublisherGuard):
    """The single guard row. Provisioned by script 19, never created or reset here: that
    would restart the generation while an earlier owner may still be running."""

    def __init__(self, spark, clock=None):
        super().__init__(spark, "publisher_guard", clock)

    def _read(self):
        rows = self._query(f"SELECT resource, generation, owner, holder, unix_micros(acquired_at) AS acquired "
                           f"FROM {self._name} LIMIT 2")
        row = rows[0] if len(rows) == 1 else None
        valid = (row is not None and row["resource"] == RESOURCE and type(row["generation"]) is int
                 and row["generation"] >= 0)
        if valid and any(row[name] is not None for name in ("owner", "holder", "acquired")):
            valid = (all(type(row[name]) is str and row[name] for name in ("owner", "holder"))
                     and type(row["acquired"]) is int)
        if not valid:
            raise OwnershipLost("publisher guard state is missing or invalid")
        return {"resource": RESOURCE, "generation": row["generation"], "owner": None if row["owner"] is None else {
            "token": row["owner"], "holder": row["holder"], "acquired_at_us": row["acquired"]}}

    @staticmethod
    def _owned_by(state, generation, token, holder):
        owner = state["owner"]
        return (owner is not None and state["generation"] == generation
                and owner["token"] == token and owner["holder"] == holder)

    def _settled(self, text, **args):
        """Run one statement and return the state after it. A lost answer is resolved by
        looking: the caller judges the state, and gets the failure to raise if it is unclear."""
        try:
            self._write(text, **args)
        except StorageError as failure:
            return self._read(), failure
        return self._read(), None

    def acquire(self, holder):
        if type(holder) is not str or not holder:
            raise OwnershipLost("a guard holder name is required")
        state = self._read()
        if state["owner"] is None:
            claim = GuardClaim(RESOURCE, state["generation"] + 1, uuid4().hex, holder, self._now_us())
            with self._watched(claim.token, lambda: self._read()["generation"] < claim.generation):
                state, failure = self._settled(
                    f"UPDATE {self._name} SET generation = generation + 1, owner = :token, holder = :holder, "
                    f"acquired_at = timestamp_micros(:now) "
                    f"WHERE resource = :resource AND owner IS NULL AND generation = :generation",
                    token=claim.token, holder=holder, now=claim.acquired_at_us, resource=RESOURCE,
                    generation=state["generation"])
            if self._owned_by(state, claim.generation, claim.token, holder):
                return claim
            if failure is not None and state["generation"] < claim.generation:
                raise failure  # it may still land; the guard then stays owned until an operator frees it
        owner = state["owner"]
        raise PublisherBusy(
            f"publisher guard is owned by {owner['holder']} (generation {state['generation']}), "
            f"including interrupted attempts" if owner else "another publisher used the guard first")

    def check(self, claim):
        if not self._owned_by(self._read(), claim.generation, claim.token, claim.holder):
            raise OwnershipLost("stale or missing publisher ownership")

    def _free(self, generation, token, holder):
        owned = (generation, token, holder)
        if not self._owned_by(self._read(), *owned):
            raise OwnershipLost("stale or missing publisher ownership")
        with self._watched(uuid4().hex, lambda: self._owned_by(self._read(), *owned)):
            for _ in range(ATTEMPTS):
                state, failure = self._settled(
                    f"UPDATE {self._name} SET owner = NULL, holder = NULL, acquired_at = NULL "
                    f"WHERE resource = :resource AND generation = :generation AND owner = :token AND holder = :holder",
                    resource=RESOURCE, generation=generation, token=token, holder=holder)
                if not self._owned_by(state, *owned):
                    return
                if failure is not None:
                    raise failure
        raise StorageError("the release of the publisher guard was not confirmed")

    def release(self, claim):
        self._free(claim.generation, claim.token, claim.holder)

    def inspect(self):
        return self._read()

    def force_release(self, *, generation, token, holder, confirmation):
        if confirmation != TERMINATION_CONFIRMED:
            raise OwnershipLost("termination of the previous publisher is not confirmed")
        self._free(generation, token, holder)


class DeltaControl(NamedTuple):
    storage: DeltaSnapshotStorage
    registry: DeltaPublicationRegistry
    guard: DeltaPublisherGuard


def open_delta_control(spark, clock=None):
    """The three adapters for ``SnapshotPublisher``. Fails when script 19 is not applied."""
    return DeltaControl(DeltaSnapshotStorage(spark, clock), DeltaPublicationRegistry(spark, clock),
                        DeltaPublisherGuard(spark, clock))
