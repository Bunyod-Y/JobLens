"""Local file primitives for the test adapters.

Objects become visible whole or not at all, creation is create-only, and
compare-and-swap sections are serialized by an operating-system lock that the
kernel drops if the process dies. These properties hold on a local file
system only; they say nothing about any object store.
"""
import os
from pathlib import Path
import re
import time
from uuid import uuid4

from .errors import StorageError

_SEGMENT = r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?"
_KEY = re.compile(rf"{_SEGMENT}(?:/{_SEGMENT})*", re.ASCII)
MAX_KEY_LENGTH = 1024
# Names Windows maps to devices whatever the extension; refused on every platform.
_DEVICE = re.compile(r"(?:con|prn|aux|nul|com[0-9]|lpt[0-9])(?:\..*)?", re.IGNORECASE)
STAGING = ".jl-staging"   # temp files live here, never beside the objects they become
TEMP_PREFIX = ".jl-tmp-"
_STALE_SECONDS = 24 * 60 * 60


def _served(path) -> bool:
    """True when the path lies in a web/public tree, however Windows lets it be spelled."""
    parts = Path(path).parts
    # Windows drops trailing dots and spaces, and ':' starts a stream suffix of the name.
    names = [part.lower().split(":")[0].rstrip(". ") for part in parts[1:]]
    return any(pair == ("web", "public") for pair in zip(names, names[1:]))


def refuse_served(path: Path) -> Path:
    """Resolve a directory and refuse it when it lies in the site's public tree."""
    try:
        resolved = Path(path).resolve()
        candidates = (Path(path).absolute(), resolved)
    except (OSError, ValueError, RuntimeError) as exc:
        raise StorageError("directory cannot be resolved") from exc
    if any(_served(candidate) for candidate in candidates):
        raise StorageError("test adapters refuse the site's public directory")
    return resolved


def make_directory(path: Path) -> None:
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise StorageError("directory cannot be created") from exc


def _plain_parts(path) -> tuple:
    """Path parts without the extended-length prefix Windows adds to some resolved paths."""
    text = str(path)
    if text.startswith("\\\\?\\UNC\\"):
        text = "\\\\" + text[8:]
    elif text.startswith("\\\\?\\"):
        text = text[4:]
    return Path(text).parts


def resolve_key(root: Path, key: str) -> Path:
    """Map a storage key to a path that cannot leave the root."""
    if (type(key) is not str or len(key) > MAX_KEY_LENGTH or not _KEY.fullmatch(key)
            or any(".." in part or _DEVICE.fullmatch(part) for part in key.split("/"))):
        raise StorageError("unsafe storage key")
    try:
        root = root.resolve()
        path = (root / key).resolve()
    except (OSError, ValueError, RuntimeError) as exc:
        raise StorageError("storage key cannot be resolved") from exc
    # Exact match: on a case-insensitive volume another spelling of an existing
    # name would otherwise alias it (and slip past the immutable prefix).
    if _plain_parts(path) != (*_plain_parts(root), *key.split("/")) or _served(path):
        raise StorageError("storage key does not name exactly one object under the root")
    return root.joinpath(*key.split("/"))


def clear_stale(staging: Path) -> None:
    """Remove temp files a killed process left behind long ago. Best effort."""
    try:
        for entry in staging.iterdir():
            if entry.name.startswith(TEMP_PREFIX) and time.time() - entry.stat().st_mtime > _STALE_SECONDS:
                entry.unlink()
    except OSError:
        pass


def _write_temp(directory: Path, data: bytes) -> Path:
    temp = directory / f"{TEMP_PREFIX}{uuid4().hex}"
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with open(temp, "xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        try:
            os.unlink(temp)
        except OSError:
            pass
        raise StorageError("write failed") from exc
    return temp


def write_new(path: Path, data: bytes, staging: Path | None = None) -> bool:
    """Create-only write of a complete object. False when the object already exists."""
    temp = _write_temp(staging or path.parent, data)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(temp, path)
        except FileExistsError:
            return False
        except OSError:
            if os.name != "nt":
                raise
            # No hard links on this volume. Windows rename refuses an existing target.
            try:
                os.rename(temp, path)
            except FileExistsError:
                return False
        return True
    except OSError as exc:
        raise StorageError("create-only write failed") from exc
    finally:
        try:
            os.unlink(temp)
        except OSError:
            pass  # stays in staging, never beside an object; removed later as stale


def replace_atomic(path: Path, data: bytes, staging: Path | None = None) -> None:
    """Swap in a complete object. The caller holds the lock that orders writers."""
    temp = _write_temp(staging or path.parent, data)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        for attempt in range(40):
            try:
                os.replace(temp, path)
                return
            except PermissionError:
                # Windows refuses to replace a file another handle still has open.
                if attempt == 39:
                    raise
                time.sleep(0.025)
    except OSError as exc:
        try:
            os.unlink(temp)
        except OSError:
            pass
        raise StorageError("atomic replace failed") from exc


class FileLock:
    """Exclusive lock across threads and processes. Released by the OS on process death.

    Every acquisition opens its own handle, so two threads of one process
    exclude each other exactly like two processes. The lock file is never
    deleted. Durability is against process death, not power loss.
    """

    def __init__(self, path: Path, timeout: float = 30.0):
        self._path = Path(path)
        self._timeout = timeout
        self._handle = None

    def _try(self) -> bool:
        try:
            if os.name == "nt":
                import msvcrt
                self._handle.seek(0)
                msvcrt.locking(self._handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False

    def __enter__(self):
        deadline = time.monotonic() + self._timeout
        try:
            try:
                self._path.parent.mkdir(parents=True, exist_ok=True)
                self._handle = open(self._path, "a+b")
            except OSError as exc:
                raise StorageError("lock unavailable") from exc
            while not self._try():
                if time.monotonic() >= deadline:
                    raise StorageError("lock wait timed out")
                time.sleep(0.005)
        except BaseException:
            self._close()
            raise
        return self

    def _close(self):
        if self._handle is not None:
            try:
                if os.name == "nt":
                    import msvcrt
                    self._handle.seek(0)
                    msvcrt.locking(self._handle.fileno(), msvcrt.LK_UNLCK, 1)
            except OSError:
                pass  # not locked yet; closing the handle releases any lock
            self._handle.close()
            self._handle = None

    def __exit__(self, *_):
        self._close()
