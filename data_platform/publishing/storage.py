"""Explicit storage contract for snapshot artifacts, and the local test adapter.

The publisher never assumes that a rename is atomic or that several objects
can change together. It needs exactly three primitives, each on ONE object:
create-only write, replace-if-version-matches and delete-if-version-matches.
A production adapter must provide them natively (conditional requests) with
read-after-write consistency and write-unique version tokens, and must also
store cache headers and purge edge caches. The local adapter below exists for
tests and rehearsals. It shows that the protocol is correct given those
primitives; it does not show that any cloud store provides them.
"""
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path

from . import _localfs
from .canonical import sha256_hex
from .errors import (ObjectExists, ObjectNotFound, PreconditionFailed, StorageError,
                     UnsupportedCapability)

POINTER_CACHE = "no-store"  # the pointer must always be re-read
IMMUTABLE_PREFIX = "data/v/"
SENTINEL = ".jl-test-storage"
_SENTINEL_BODY = b"JobLens test snapshot storage\n"


def immutable_cache(seconds_until_expiry: int) -> str:
    """Cache header of a version file: immutable, but never beyond the snapshot's expiry.

    Browser caches cannot be purged, so this bound is the only limit on how
    long a withdrawn or expired version can still be served from one.
    """
    return f"public, max-age={max(0, int(seconds_until_expiry))}, immutable"


@dataclass(frozen=True)
class StorageCapabilities:
    visibility: str            # "test" | "public"
    conditional_create: bool   # whole object or nothing, only if absent
    conditional_replace: bool  # only if the stored version matches
    conditional_delete: bool   # only if the stored version matches
    strong_readback: bool      # a read after a write returns that write
    settled_writes: bool       # a write that raised will not take effect later
    cache_control: bool        # persists a Cache-Control value per object
    purge: bool                # can invalidate edge or CDN copies


@dataclass(frozen=True)
class StoredObject:
    key: str
    data: bytes
    version: str  # opaque token for conditional writes


class SnapshotStorage(ABC):
    @property
    @abstractmethod
    def capabilities(self) -> StorageCapabilities: ...

    @abstractmethod
    def create(self, key: str, data: bytes, *, cache_control: str) -> str:
        """Store a new object and return its version. Raise ObjectExists if present."""

    @abstractmethod
    def read(self, key: str) -> StoredObject:
        """Return the stored object. Raise ObjectNotFound if absent."""

    @abstractmethod
    def replace(self, key: str, data: bytes, *, expected_version: str | None,
                cache_control: str) -> str:
        """Write only if the stored version matches; None means the object must be absent."""

    @abstractmethod
    def delete(self, key: str, *, expected_version: str) -> None:
        """Delete only if the stored version matches."""

    @abstractmethod
    def unresolved_writes(self) -> tuple:
        """Ids of writes of this adapter that raised and may still take effect. Empty when every
        failed write is known to have landed or to be dead. The publisher never gives up its
        guard while one is left. A wrapper must pass the answer of the inner adapter on."""

    def purge(self, keys) -> None:
        raise UnsupportedCapability("this storage cannot purge caches")


def storage_key(path: str) -> str:
    """Contract URL path to storage key: '/data/current.json' -> 'data/current.json'."""
    if type(path) is not str or not path.startswith("/data/"):
        raise StorageError("not a public snapshot path")
    return path[1:]


class LocalSnapshotStorage(SnapshotStorage):
    """File-system storage for tests and rehearsals. Never a public location.

    The version token is the content hash, so a token can recur when the same
    bytes are written again. That is acceptable only because local writes are
    synchronous; a production adapter needs write-unique tokens.
    """

    def __init__(self, root):
        self._root = _localfs.refuse_served(root)
        _localfs.make_directory(self._root)
        self._staging = self._root / _localfs.STAGING
        self._lock = self._root / ".jl-storage.lock"
        sentinel = self._root / SENTINEL
        # Only an empty directory or one this adapter created: never adopt a served folder.
        try:
            own = sentinel.is_file() and sentinel.read_bytes() == _SENTINEL_BODY
            foreign = [entry.name for entry in self._root.iterdir()
                       if entry.name not in (SENTINEL, _localfs.STAGING, self._lock.name)]
        except OSError as exc:
            raise StorageError("the storage root is unreadable") from exc
        if not own:
            if foreign or sentinel.exists():
                raise StorageError("the test adapter refuses a directory it did not create")
            _localfs.write_new(sentinel, _SENTINEL_BODY, self._staging)  # one creator wins
            if sentinel.read_bytes() != _SENTINEL_BODY:
                raise StorageError("the test adapter refuses a directory it did not create")
        _localfs.clear_stale(self._staging)

    def unresolved_writes(self):
        return ()  # local writes are synchronous: one that raised is over

    @property
    def location(self) -> Path:
        return self._root

    @property
    def capabilities(self):
        return StorageCapabilities(visibility="test", conditional_create=True,
                                   conditional_replace=True, conditional_delete=True,
                                   strong_readback=True, settled_writes=True,
                                   cache_control=False, purge=False)

    def _current(self, path):
        try:
            return path.read_bytes()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise StorageError("read failed") from exc

    @staticmethod
    def _bytes(data):
        if type(data) is not bytes:
            raise StorageError("object data must be bytes")  # never coerced
        return data

    def create(self, key, data, *, cache_control):
        path = _localfs.resolve_key(self._root, key)
        if not _localfs.write_new(path, self._bytes(data), self._staging):
            raise ObjectExists(f"object already exists: {key}")
        return sha256_hex(data)

    def read(self, key):
        path = _localfs.resolve_key(self._root, key)
        if key.startswith(IMMUTABLE_PREFIX):
            data = self._current(path)
        else:
            with _localfs.FileLock(self._lock):  # never observe a pointer mid-swap
                data = self._current(path)
        if data is None:
            raise ObjectNotFound(f"object not found: {key}")
        return StoredObject(key, data, sha256_hex(data))

    def _match(self, path, key, expected_version):
        data = self._current(path)
        version = None if data is None else sha256_hex(data)
        if version != expected_version:
            raise PreconditionFailed(f"stored version of {key} does not match")

    def replace(self, key, data, *, expected_version, cache_control):
        path = _localfs.resolve_key(self._root, key)
        if key.lower().startswith(IMMUTABLE_PREFIX):
            raise StorageError("version folders are immutable")
        data = self._bytes(data)
        with _localfs.FileLock(self._lock):
            if expected_version is None:
                # Create-only, so a concurrent create() cannot be silently overwritten.
                if not _localfs.write_new(path, data, self._staging):
                    raise PreconditionFailed(f"stored version of {key} does not match")
            else:
                self._match(path, key, expected_version)
                _localfs.replace_atomic(path, data, self._staging)
        return sha256_hex(data)

    def delete(self, key, *, expected_version):
        path = _localfs.resolve_key(self._root, key)
        with _localfs.FileLock(self._lock):
            if self._current(path) is None:
                raise ObjectNotFound(f"object not found: {key}")
            self._match(path, key, expected_version)
            try:
                path.unlink()
            except OSError as exc:
                raise StorageError("delete failed") from exc
