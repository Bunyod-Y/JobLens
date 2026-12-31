"""Publication lifecycle records and their state machine.

Two registries, one key. metadata.snapshot_registry is Gold's build record: it
says whether a snapshot was built, is written by Gold only and stays BUILDING
for a ready snapshot. This registry is the publication record: it says whether
that snapshot was validated, published, superseded or withdrawn, and is written
by the publisher only. snapshot_id and run_id are the same values in both, and
the Gold lineage is copied here verbatim and checked against Gold before every
activation. The publisher reads Gold readiness and never writes the Gold row,
which could not hold multi-right lineage in its single permission_version
column. State names follow the snapshot_registry vocabulary.

A record is private control-plane state. It carries evidence references and
lineage, so it is never exported and must not live under a storage root.
"""
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass, fields, replace
from pathlib import Path
import re

from . import _localfs
from .canonical import canonical_bytes, strict_loads
from .errors import ContractViolation, IllegalTransition, RegistryConflict, StorageError

VALIDATING = "VALIDATING"
VALIDATED = "VALIDATED"
PUBLISHED = "PUBLISHED"
SUPERSEDED = "SUPERSEDED"
FAILED = "FAILED"
EXPIRED = "EXPIRED"
REVOKED = "REVOKED"

TRANSITIONS = {
    VALIDATING: {VALIDATED, FAILED, EXPIRED, REVOKED},
    VALIDATED: {PUBLISHED, FAILED, EXPIRED, REVOKED},
    PUBLISHED: {SUPERSEDED, EXPIRED, REVOKED},
    SUPERSEDED: {PUBLISHED, EXPIRED, REVOKED},  # back to PUBLISHED only through rollback
    FAILED: {REVOKED},   # revocation reaches every state: stored artifacts can be taken down
    EXPIRED: {REVOKED},
    REVOKED: set(),      # the only state with no exit
}
_ACTIVATION = {VALIDATED: "publish", SUPERSEDED: "rollback"}
IMMUTABLE_FIELDS = ("snapshot_id", "run_id", "channel", "format_id", "schema_version",
                    "published_at", "expires_at", "scope", "sources", "gold", "artifacts",
                    "manifest_path", "manifest_sha256", "record_count", "total_bytes",
                    "created_at")
_SNAPSHOT_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", re.ASCII)
_TEXT = ("snapshot_id", "run_id", "channel", "format_id", "status", "published_at", "expires_at",
         "manifest_path", "manifest_sha256", "created_at", "updated_at")
_COUNTS = ("schema_version", "record_count", "total_bytes", "revision")
_OBJECTS = ("scope", "gold", "artifacts")
_LISTS = ("sources", "authorizations", "history")
_OPTIONAL = {"activation": dict, "withdrawal": dict, "previous_snapshot_id": str,
             "superseded_by": str, "validated_at": str, "activated_at": str, "error_code": str}


@dataclass(frozen=True)
class PublicationRecord:
    snapshot_id: str
    run_id: str
    channel: str
    format_id: str
    schema_version: int
    status: str
    published_at: str   # pinned when the intent is created; never changes
    expires_at: str     # pinned when the intent is created; never changes
    scope: dict
    sources: list       # manifest source entries exactly as published
    gold: dict          # Gold lineage, verbatim, plus the digest of the projected rows
    artifacts: dict     # path -> {"bytes", "sha256"} for jobs, facets, manifest and pointer
    manifest_path: str
    manifest_sha256: str
    record_count: int
    total_bytes: int    # uncompressed bytes of jobs + facets + manifest
    authorizations: list  # append-only: every complete permission evaluation
    history: list         # append-only: every lifecycle step
    created_at: str
    updated_at: str
    activation: dict | None = None   # durable intent written before the pointer moves
    withdrawal: dict | None = None   # durable intent written before the pointer is removed
    previous_snapshot_id: str | None = None
    superseded_by: str | None = None
    validated_at: str | None = None
    activated_at: str | None = None
    error_code: str | None = None
    revision: int = 0   # assigned by the registry; the compare-and-swap token

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, body):
        names = {field.name for field in fields(cls)}
        if type(body) is not dict or set(body) != names:
            raise RegistryConflict("publication record has unexpected fields")
        shaped = (all(type(body[name]) is str for name in _TEXT)
                  and all(type(body[name]) is int and body[name] >= 0 for name in _COUNTS)
                  and all(type(body[name]) is dict for name in _OBJECTS)
                  and all(type(body[name]) is list
                          and all(type(item) is dict for item in body[name]) for name in _LISTS)
                  and all(body[name] is None or type(body[name]) is kind
                          for name, kind in _OPTIONAL.items()))
        if not shaped:
            raise RegistryConflict("publication record has a field of the wrong type")
        return cls(**body)


def _encode(value) -> bytes:
    """Private records keep full integer range: instants far in the future must be storable."""
    return canonical_bytes(value, js_safe=False)


def check_update(stored: PublicationRecord, proposed: PublicationRecord) -> None:
    """Rules every registry implementation enforces on an update."""
    try:
        for name in IMMUTABLE_FIELDS:
            # Compared as stored: 1 and true are different values.
            if _encode(getattr(stored, name)) != _encode(getattr(proposed, name)):
                raise RegistryConflict(f"immutable publication field changed: {name}")
    except ContractViolation as exc:
        raise RegistryConflict("publication record holds a value that cannot be stored") from exc
    for name in ("authorizations", "history"):
        before, after = getattr(stored, name), getattr(proposed, name)
        if type(after) is not list or after[:len(before)] != before or not all(
                type(item) is dict for item in after):
            raise RegistryConflict(f"{name} is append-only")
    added = proposed.history[len(stored.history):]
    if proposed.status != stored.status:
        if proposed.status not in TRANSITIONS.get(stored.status, ()):
            raise IllegalTransition(f"illegal transition {stored.status} -> {proposed.status}")
        if len(added) != 1 or (added[0].get("from"), added[0].get("to")) != (
                stored.status, proposed.status):
            raise RegistryConflict("a transition needs exactly one matching history entry")
        if proposed.status == PUBLISHED and (proposed.activation or {}).get("kind") != _ACTIVATION[
                stored.status]:
            raise IllegalTransition("PUBLISHED needs the matching durable activation intent")
    elif any((entry.get("from"), entry.get("to")) != (stored.status, stored.status)
             for entry in added):
        raise RegistryConflict("history entry does not match the unchanged status")
    try:
        _encode(PublicationRecord.from_dict(proposed.to_dict()).to_dict())
    except ContractViolation as exc:
        raise RegistryConflict("publication record holds a value that cannot be stored") from exc


class PublicationRegistry(ABC):
    @abstractmethod
    def get(self, snapshot_id: str) -> PublicationRecord | None: ...

    @abstractmethod
    def create(self, record: PublicationRecord) -> PublicationRecord:
        """Create-only. The first state of a publication is VALIDATING."""

    @abstractmethod
    def update(self, record: PublicationRecord, *, expected_revision: int) -> PublicationRecord:
        """Replace the record only if its stored revision is the expected one."""

    @abstractmethod
    def unresolved_writes(self) -> tuple:
        """Ids of writes of this adapter that raised and may still take effect. Empty when every
        failed write is known to have landed or to be dead. The publisher never gives up its
        guard while one is left. A wrapper must pass the answer of the inner adapter on."""

    @abstractmethod
    def list(self) -> tuple: ...


class LocalPublicationRegistry(PublicationRegistry):
    """One canonical JSON file per snapshot. For tests and rehearsals."""

    def __init__(self, directory):
        self._directory = _localfs.refuse_served(directory)
        self._records = self._directory / "records"
        self._staging = self._directory / _localfs.STAGING
        _localfs.make_directory(self._records)
        self._lock = self._directory / ".jl-registry.lock"

    def unresolved_writes(self):
        return ()  # local writes are synchronous: one that raised is over

    @property
    def location(self) -> Path:
        return self._directory

    def _path(self, snapshot_id):
        if type(snapshot_id) is not str or not _SNAPSHOT_ID.fullmatch(snapshot_id):
            raise RegistryConflict("invalid snapshot id")
        try:
            return _localfs.resolve_key(self._records, f"{snapshot_id}.json")
        except StorageError as exc:
            raise RegistryConflict("invalid snapshot id") from exc

    def _load(self, path):
        try:
            data = path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise RegistryConflict("publication record is unreadable") from exc
        try:
            record = PublicationRecord.from_dict(strict_loads(data, js_safe=False))
        except (ContractViolation, TypeError) as exc:
            raise RegistryConflict("publication record is corrupt") from exc
        if path.name != f"{record.snapshot_id}.json" or record.status not in TRANSITIONS:
            raise RegistryConflict("publication record is corrupt")
        return record

    def get(self, snapshot_id):
        path = self._path(snapshot_id)
        with _localfs.FileLock(self._lock):
            record = self._load(path)
        if record is not None and record.snapshot_id != snapshot_id:
            raise RegistryConflict("publication record is corrupt")
        return record

    def create(self, record):
        first = record.history[0] if len(record.history) == 1 else {}
        if record.status != VALIDATING or (first.get("from", ""), first.get("to")) != (None, VALIDATING):
            raise IllegalTransition("a publication starts as VALIDATING with its first history entry")
        stored = replace(record, revision=1)
        try:
            body = _encode(PublicationRecord.from_dict(stored.to_dict()).to_dict())
        except ContractViolation as exc:
            raise RegistryConflict("publication record holds a value that cannot be stored") from exc
        with _localfs.FileLock(self._lock):
            if not _localfs.write_new(self._path(record.snapshot_id), body, self._staging):
                raise RegistryConflict("publication record already exists")
        return stored

    def update(self, record, *, expected_revision):
        path = self._path(record.snapshot_id)
        with _localfs.FileLock(self._lock):
            stored = self._load(path)
            if stored is None or type(expected_revision) is not int \
                    or stored.revision != expected_revision:
                raise RegistryConflict("publication record changed concurrently")
            check_update(stored, record)
            updated = replace(record, revision=stored.revision + 1)
            _localfs.replace_atomic(path, _encode(updated.to_dict()), self._staging)
        return updated

    def list(self):
        with _localfs.FileLock(self._lock):
            records = [self._load(path) for path in self._records.glob("*.json")]
            return tuple(sorted(records, key=lambda record: record.snapshot_id))
