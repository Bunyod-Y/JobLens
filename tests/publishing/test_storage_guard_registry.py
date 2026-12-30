"""Local storage, guard and registry adapters on temporary directories only: no Spark, no network."""
import ast
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, replace
import errno
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Barrier, Event, Thread
import unittest
from unittest import mock

from data_platform.publishing import _localfs, guard as guard_module
from data_platform.publishing.canonical import MAX_SAFE_INTEGER, canonical_bytes, epoch_micros
from data_platform.publishing.errors import (
    IllegalTransition, ObjectExists, ObjectNotFound, OwnershipLost, PreconditionFailed,
    PublicationError, PublisherBusy, RegistryConflict, StorageError, UnsupportedCapability)
from data_platform.publishing.guard import GuardClaim, LocalPublisherGuard, PublisherGuard
from data_platform.publishing.registry import (
    EXPIRED, FAILED, IMMUTABLE_FIELDS, PUBLISHED, REVOKED, SUPERSEDED, TRANSITIONS, VALIDATED,
    VALIDATING, LocalPublicationRegistry, PublicationRecord, PublicationRegistry, check_update)
from data_platform.publishing.storage import (
    POINTER_CACHE, SENTINEL, LocalSnapshotStorage, SnapshotStorage, StorageCapabilities,
    StoredObject, immutable_cache, storage_key)
from tests.publishing import support

REPO = Path(__file__).resolve().parents[2]
POINTER = "data/current.json"
JOBS = "data/v/gold_one/jobs.json"
CONFIRMED = "previous publisher process is confirmed terminated"
STAMP = "2026-03-01T03:00:00.250Z"
LATER = "2026-03-01T03:00:01.000Z"
SNAPSHOT = "gold_11111111111141118111111111111111"
STATUSES = ("VALIDATING", "VALIDATED", "PUBLISHED", "SUPERSEDED", "FAILED", "EXPIRED", "REVOKED")
LIFECYCLE = {
    "VALIDATING": {"VALIDATED", "FAILED", "EXPIRED", "REVOKED"},
    "VALIDATED": {"PUBLISHED", "FAILED", "EXPIRED", "REVOKED"},
    "PUBLISHED": {"SUPERSEDED", "EXPIRED", "REVOKED"},
    "SUPERSEDED": {"PUBLISHED", "EXPIRED", "REVOKED"},
    "FAILED": {"REVOKED"}, "EXPIRED": {"REVOKED"}, "REVOKED": set()}
ROUTES = {"VALIDATING": (), "VALIDATED": ("VALIDATED",), "PUBLISHED": ("VALIDATED", "PUBLISHED"),
          "SUPERSEDED": ("VALIDATED", "PUBLISHED", "SUPERSEDED"), "FAILED": ("FAILED",),
          "EXPIRED": ("EXPIRED",), "REVOKED": ("REVOKED",)}
PINNED = ("snapshot_id", "run_id", "channel", "format_id", "schema_version", "published_at",
          "expires_at", "scope", "sources", "gold", "artifacts", "manifest_path",
          "manifest_sha256", "record_count", "total_bytes", "created_at")
UNSAFE_KEYS = (
    "", "/", "/data/current.json", "//data/x", "C:/data/x", "C:data", "data\\x", "..\\x", "\\data",
    "..", "../x", "data/..", "data/../x", "data/../../x", ".", "./data", "data/./x",
    "a//b", "a/", "data/v//jobs.json",
    ".hidden", "data/.hidden", "data/.jl-tmp-0", ".jl-storage.lock", SENTINEL,
    "data/x.", "data/x./y", "data./x",
    "con", "CON", "nul", "NUL", "com1", "Com1", "con.json", "nul.txt", "com1.tar.gz", "aux", "prn",
    "lpt1", "data/con", "data/nul.json", "data/v/COM1/jobs.json", "data/v/gold_one/NUL",
    "data/caf\u00e9.json", "data/\u0434.json", "data/\uff11.json",
    "data/x y", " data/x", "data/x ", "data/x\n", "data/x\x00y", "data/x:stream", "data/x*", "~",
    "data/x?y", None, b"data/x", 7, Path("data/x"))
INVALID_IDS = (
    "", "..", "../gold_a", "../../gold_a", "..\\..\\gold_a", "gold_a/../../gold_a", "a/b", "a\\b",
    "/gold_a", "C:gold_a", ".hidden", "gold.a", "gold_a.json", "-gold", "_gold", "gold a",
    "gold_a\n", "g" * 65, "con", "CON", "nul", "NUL", "com1", "Com1", "lpt1", "aux", "prn",
    "g\u00f6ld", None, 7, b"gold_a")
ADAPTERS = (("storage", LocalSnapshotStorage), ("registry", LocalPublicationRegistry),
            ("guard", LocalPublisherGuard), ("guard provision", LocalPublisherGuard.provision))
SERVED = (("web", "public"), ("web", "public", "data"), ("Web", "PUBLIC", "data"),
          ("WEB", "Public"), ("checkout", "wEb", "pUbLiC", "data", "v"))
NOT_SERVED = (("web", "private"), ("public", "web"), ("web", "static", "public"),
              ("web-public", "data"), ("webpublic",), ("web", "published"))

CAS_WORKER = """
import os, sys
from data_platform.publishing.errors import PreconditionFailed
from data_platform.publishing.storage import LocalSnapshotStorage, POINTER_CACHE
root, key, version = sys.argv[1:4]
try:
    LocalSnapshotStorage(root).replace(key, b"worker-%d;" % os.getpid() * 4000,
                                       expected_version=version, cache_control=POINTER_CACHE)
except PreconditionFailed:
    sys.exit(3)
sys.stdout.write(str(os.getpid()))
"""
LOCK_HOLDER = """
import sys
from pathlib import Path
from data_platform.publishing._localfs import FileLock
with FileLock(Path(sys.argv[1])):
    sys.stdout.write("locked\\n")
    sys.stdout.flush()
    sys.stdin.readline()
"""
LOCK_COUNTER = """
import sys
from pathlib import Path
from data_platform.publishing._localfs import FileLock
lock, counter = Path(sys.argv[1]), Path(sys.argv[2])
for _ in range(int(sys.argv[3])):
    with FileLock(lock):
        counter.write_bytes(b"%d" % (int(counter.read_bytes()) + 1))
"""


def files(base):
    return sorted(path.relative_to(base).as_posix() for path in base.rglob("*") if path.is_file())


def hidden(name):
    return any(part.startswith(".") for part in name.split("/"))


def served(base):
    """Entries on disk below base that really lie in a web/public tree."""
    found = []
    for path in sorted(base.rglob("*")) if base.exists() else ():
        parts = [part.lower() for part in path.relative_to(base).parts]
        if any(pair == ("web", "public") for pair in zip(parts, parts[1:])):
            found.append(path.relative_to(base).as_posix())
    return found


def race(count, action):
    """Run action(index) on count threads released together; refusals are returned, not raised."""
    barrier = Barrier(count)

    def attempt(index):
        barrier.wait(timeout=60)
        try:
            return "ok", action(index)
        except PublicationError as exc:
            return type(exc), exc
    with ThreadPoolExecutor(count) as pool:
        return list(pool.map(attempt, range(count)))


def child(script, *arguments):
    return subprocess.run([sys.executable, "-B", "-c", script, *map(str, arguments)], cwd=REPO,
                          capture_output=True, text=True, timeout=300)


def exact(left, right):
    """Equality that also distinguishes 1 from True and a list from a tuple."""
    if type(left) is not type(right):
        return False
    if type(left) is dict:
        return left.keys() == right.keys() and all(exact(left[key], right[key]) for key in left)
    if type(left) is list:
        return len(left) == len(right) and all(map(exact, left, right))
    return left == right


def sid(number):
    return f"gold_{number:032x}"


def entry(old, new, reason="lifecycle step"):
    return {"at": STAMP, "from": old, "to": new, "reason": reason, "guard_generation": 1}


def activation(kind):
    return {"kind": kind, "intended_at": STAMP, "expected_pointer_version": None,
            "expected_pointer_snapshot_id": None, "authorization_digest": "9" * 64,
            "guard_generation": 1}


def authorization(phase="intent"):
    instant = epoch_micros(support.NOW)
    grants = [dict(source_id="test_publisher", permission_type=right, decision="GRANTED",
                   reason="active APPROVED with evidence", evaluated_at_us=instant,
                   permission_id=f"test_publisher#{right}#v1", permission_version=1,
                   permission_status="APPROVED", effective_from_us=instant - 1,
                   effective_to_us=None, evidence_reference="synthetic-fixture-evidence",
                   attribution_required=False, attribution_text=None, attribution_url=None)
              for right in ("CDN_DISTRIBUTION", "PUBLIC_JSON_REDISTRIBUTION", "PUBLIC_LISTINGS")]
    return {"phase": phase, "evaluated_at_us": instant, "grants": grants,
            "digest": hashlib.sha256(phase.encode()).hexdigest()}


def record(snapshot_id=SNAPSHOT, **changes):
    """A publication intent shaped like the one the publisher records."""
    jobs, facets, manifest = (f"/data/v/{snapshot_id}/{name}.json"
                              for name in ("jobs", "facets", "manifest"))
    values = dict(
        snapshot_id=snapshot_id, run_id=support.RUN_A, channel="test", format_id="json-v1",
        schema_version=1, status="VALIDATING", published_at=STAMP,
        expires_at="2026-03-03T03:00:00.250Z",
        scope={"source_id": "test_publisher", "country_code": "GB", "role_id": "data_engineer"},
        sources=[{"source_id": "test_publisher", "label": "Fixture Publisher",
                  "site_url": "https://publisher.example",
                  "link_origins": ["https://publisher.example"]}],
        gold={"run_id": support.RUN_A, "snapshot_id": SNAPSHOT, "source_id": "test_publisher",
              "country_code": "GB", "role_id": "data_engineer",
              "cutoff_us": epoch_micros(support.CUTOFF), "inventory_sha256": "e" * 64,
              "context_json": '{"policy":"mock-gold-1"}', "projection_sha256": "f" * 64},
        artifacts={jobs: {"bytes": 4096, "sha256": "a" * 64},
                   facets: {"bytes": 512, "sha256": "b" * 64},
                   manifest: {"bytes": 640, "sha256": "c" * 64},
                   "/data/current.json": {"bytes": 211, "sha256": "d" * 64}},
        manifest_path=manifest, manifest_sha256="c" * 64, record_count=24, total_bytes=5248,
        authorizations=[authorization()],
        history=[entry(None, "VALIDATING", "publication intent recorded")],
        created_at=STAMP, updated_at=STAMP)
    values.update(changes)
    return PublicationRecord(**values)


class TempCase(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(temp.cleanup)
        self.tmp = Path(temp.name).resolve()


class LocalStorage(TempCase):
    def setUp(self):
        super().setUp()
        self.root = self.tmp / "site"
        self.storage = LocalSnapshotStorage(self.root)

    def new(self, key, data):
        return self.storage.create(key, data, cache_control=immutable_cache(60))

    def put(self, key, data, expected=None):
        return self.storage.replace(key, data, expected_version=expected,
                                    cache_control=POINTER_CACHE)

    def test_SNAP_08_create_is_create_only_and_keeps_the_first_bytes(self):
        for key in (JOBS, POINTER):
            with self.subTest(key=key):
                version = self.new(key, b"first")
                self.assertEqual(self.storage.read(key).version, version)
                before = files(self.root)
                for attempt in (b"second", b"first"):
                    with self.assertRaises(ObjectExists):
                        self.new(key, attempt)
                self.assertEqual(self.storage.read(key), StoredObject(key, b"first", version))
                self.assertEqual(files(self.root), before)

    def test_read_returns_the_object_and_a_missing_object_is_ObjectNotFound(self):
        for key in (POINTER, "data/v/gold_one/manifest.json"):
            with self.subTest(key=key):
                with self.assertRaises(ObjectNotFound):
                    self.storage.read(key)
                self.new(key, b'{"a":1}')
                stored = self.storage.read(key)
                self.assertIsInstance(stored, StoredObject)
                self.assertEqual((stored.key, stored.data), (key, b'{"a":1}'))
                self.assertIs(type(stored.data), bytes)

    def test_version_tokens_follow_the_stored_bytes(self):
        first = self.put(POINTER, b"one")
        self.assertTrue(type(first) is str and first)
        self.assertEqual(self.storage.read(POINTER).version, first)
        second = self.put(POINTER, b"two", first)
        self.assertEqual(self.storage.read(POINTER).version, second)
        self.assertNotEqual(first, second)
        self.assertEqual(self.new(JOBS, b"jobs"), self.storage.read(JOBS).version)

    def test_replace_writes_only_when_the_expected_version_matches(self):
        with self.assertRaises(PreconditionFailed):
            self.put(POINTER, b"zero", "0" * 64)
        with self.assertRaises(ObjectNotFound):
            self.storage.read(POINTER)
        first = self.put(POINTER, b"one")
        with self.assertRaises(PreconditionFailed):
            self.put(POINTER, b"again")
        second = self.put(POINTER, b"two", first)
        before = files(self.root)
        for stale in (first, "0" * 64, "", None):
            with self.subTest(expected_version=stale), self.assertRaises(PreconditionFailed):
                self.put(POINTER, b"three", stale)
        self.assertEqual(self.storage.read(POINTER), StoredObject(POINTER, b"two", second))
        self.assertEqual(files(self.root), before)
        third = self.put(POINTER, b"three", second)
        self.assertEqual(self.storage.read(POINTER), StoredObject(POINTER, b"three", third))

    def test_SNAP_08_replace_is_refused_under_the_version_prefix(self):
        version = self.new(JOBS, b"published")
        cases = ((JOBS, version), (JOBS, None), ("data/v/gold_two/jobs.json", None),
                 ("data/v/gold_one/extra.json", None), ("data/v/x", None))
        for key, expected in cases:
            with self.subTest(key=key, expected_version=expected), self.assertRaises(StorageError):
                self.put(key, b"rewritten", expected)
        self.assertEqual(self.storage.read(JOBS), StoredObject(JOBS, b"published", version))
        self.assertEqual([name for name in files(self.root) if not hidden(name)], [JOBS])
        self.put(POINTER, b"two", self.put(POINTER, b"one"))

    def test_SNAP_08_replace_is_refused_for_a_case_variant_of_the_version_prefix(self):
        version = self.new(JOBS, b"published")
        self.put(POINTER, b"two", self.put(POINTER, b"one"))
        for alias in ("data/V/gold_one/jobs.json", "Data/v/gold_one/jobs.json",
                      "DATA/V/gold_one/jobs.json"):
            with self.subTest(alias=alias):
                with self.assertRaises(StorageError):
                    self.put(alias, b"rewritten", version)
                self.assertEqual(self.storage.read(JOBS).data, b"published")

    def test_delete_removes_only_the_expected_version(self):
        for key in (POINTER, "data/v/gold_one/manifest.json"):
            with self.subTest(key=key):
                with self.assertRaises(ObjectNotFound):
                    self.storage.delete(key, expected_version="0" * 64)
                version = self.new(key, b"stored")
                for stale in ("0" * 64, "", None):
                    with self.assertRaises(PreconditionFailed):
                        self.storage.delete(key, expected_version=stale)
                self.assertEqual(self.storage.read(key).data, b"stored")
                self.assertIsNone(self.storage.delete(key, expected_version=version))
                with self.assertRaises(ObjectNotFound):
                    self.storage.read(key)
                with self.assertRaises(ObjectNotFound):
                    self.storage.delete(key, expected_version=version)
                self.assertEqual(self.new(key, b"again"), self.storage.read(key).version)

    def test_unsafe_keys_are_refused_before_any_file_access(self):
        canary = self.tmp / "outside.txt"
        canary.write_bytes(b"canary")
        version = hashlib.sha256(b"canary").hexdigest()
        outside = ("../outside.txt", "data/../../outside.txt", "..\\outside.txt", "/outside.txt",
                   canary.as_posix(), str(canary), canary.as_uri())
        operations = {
            "create": lambda key: self.storage.create(key, b"x", cache_control=POINTER_CACHE),
            "read": self.storage.read,
            "replace": lambda key: self.put(key, b"x", version),
            "delete": lambda key: self.storage.delete(key, expected_version=version)}
        for key in (*UNSAFE_KEYS, *outside):
            for name, operation in operations.items():
                with self.subTest(key=ascii(key), operation=name):
                    with self.assertRaises(StorageError) as caught:
                        operation(key)
                    self.assertNotIsInstance(
                        caught.exception, (ObjectExists, ObjectNotFound, PreconditionFailed))
        self.assertEqual(canary.read_bytes(), b"canary")
        self.assertEqual(sorted(path.name for path in self.tmp.iterdir()), ["outside.txt", "site"])
        self.assertEqual([path.name for path in self.root.iterdir()
                          if not path.name.startswith(".")], [])

    def test_safe_keys_round_trip(self):
        keys = ("a", POINTER, "data/v/gold_0123abcd/jobs.json", "A-b_c.d/E.1/f",
                "data/console.json", "data/v/gold_one/a.b.c")
        for index, key in enumerate(keys):
            with self.subTest(key=key):
                data = b"payload-%d" % index
                version = self.new(key, data)
                self.assertEqual(self.storage.read(key), StoredObject(key, data, version))
                self.assertEqual((self.root / key).read_bytes(), data)
        self.assertEqual([name for name in files(self.root) if not hidden(name)], sorted(keys))

    def test_foreign_non_empty_directory_is_refused(self):
        populate = {"file": lambda folder: (folder / "index.html").write_bytes(b"<html>"),
                    "folder": lambda folder: (folder / "assets").mkdir()}
        for label, fill in populate.items():
            with self.subTest(content=label):
                foreign = self.tmp / f"served-{label}"
                foreign.mkdir()
                fill(foreign)
                before = sorted(path.name for path in foreign.rglob("*"))
                with self.assertRaises(StorageError):
                    LocalSnapshotStorage(foreign)
                self.assertEqual(sorted(path.name for path in foreign.rglob("*")), before)

    def test_empty_and_own_directories_are_accepted(self):
        empty = self.tmp / "empty"
        empty.mkdir()
        first = LocalSnapshotStorage(empty)
        self.assertTrue((empty / SENTINEL).is_file())
        version = first.create(POINTER, b"kept", cache_control=POINTER_CACHE)
        first.create(JOBS, b"jobs", cache_control=immutable_cache(60))
        again = LocalSnapshotStorage(empty)
        self.assertEqual(again.read(POINTER), StoredObject(POINTER, b"kept", version))
        self.assertEqual(again.read(JOBS).data, b"jobs")
        self.assertEqual(again.location, empty)

    def test_capabilities_describe_a_test_only_store(self):
        capabilities = self.storage.capabilities
        self.assertEqual(capabilities, StorageCapabilities(
            visibility="test", conditional_create=True, conditional_replace=True,
            conditional_delete=True, strong_readback=True, settled_writes=True,
            cache_control=False, purge=False))
        with self.assertRaises(FrozenInstanceError):
            capabilities.visibility = "public"
        self.assertEqual(self.storage.capabilities.visibility, "test")
        self.assertIsInstance(self.storage, SnapshotStorage)
        self.new(JOBS, b"jobs")
        with self.assertRaises(UnsupportedCapability):
            self.storage.purge([JOBS])
        self.assertEqual(self.storage.read(JOBS).data, b"jobs")

    def test_storage_key_maps_only_public_data_paths(self):
        self.assertEqual(storage_key("/data/current.json"), POINTER)
        self.assertEqual(storage_key("/data/v/gold_one/jobs.json"), JOBS)
        refused = ("data/current.json", "/Data/current.json", "/database/current.json", "/data",
                   "/", "", "//data/current.json", "/web/public/data/current.json",
                   "https://publisher.example/data/current.json", " /data/current.json", None,
                   b"/data/current.json", Path("/data/current.json"))
        for path in refused:
            with self.subTest(path=path), self.assertRaises(StorageError):
                storage_key(path)
        self.new(POINTER, b"pointer")
        self.assertEqual(self.storage.read(storage_key("/data/current.json")).data, b"pointer")
        unsafe = ("/data/", "/data/../control/x.json", "/data//current.json", "/data/v/.hidden",
                  "/data/current.json?x=1", "/data/current.json#x", "/data/nul")
        for path in unsafe:
            with self.subTest(path=path):
                with self.assertRaises(StorageError) as caught:
                    self.storage.read(storage_key(path))
                self.assertNotIsInstance(caught.exception, ObjectNotFound)

    def test_immutable_cache_is_bounded_by_the_remaining_lifetime(self):
        cases = {172800: "public, max-age=172800, immutable", 1: "public, max-age=1, immutable",
                 0: "public, max-age=0, immutable", -1: "public, max-age=0, immutable",
                 -86400: "public, max-age=0, immutable"}
        for seconds, header in cases.items():
            with self.subTest(seconds=seconds):
                self.assertEqual(immutable_cache(seconds), header)
        self.assertEqual(POINTER_CACHE, "no-store")

    def test_lock_sentinel_and_temp_files_are_never_objects(self):
        first = self.put(POINTER, b"pointer-1")
        self.put(POINTER, b"pointer-2", first)
        self.new(JOBS, b"jobs")
        with self.assertRaises(ObjectExists):
            self.new(JOBS, b"other")
        with self.assertRaises(PreconditionFailed):
            self.put(POINTER, b"pointer-3", first)
        self.storage.delete("data/v/gold_one/facets.json",
                            expected_version=self.new("data/v/gold_one/facets.json", b"facets"))
        present = files(self.root)
        self.assertIn(SENTINEL, present)
        self.assertEqual([name for name in present if not hidden(name)], sorted((POINTER, JOBS)))
        for name in present:
            if hidden(name):
                with self.subTest(file=name), self.assertRaises(StorageError) as caught:
                    self.storage.read(name)
                self.assertNotIsInstance(caught.exception, ObjectNotFound)
        self.assertEqual([name for name in present if "tmp" in name.lower()], [])

    def test_SNAP_08_an_object_is_invisible_until_it_is_complete(self):
        data, real, seen = b"j" * 300_000, os.fsync, []

        def synced(descriptor):
            real(descriptor)
            seen.append([name for name in files(self.root) if not hidden(name)])
            with self.assertRaises(ObjectNotFound):
                self.storage.read(JOBS)
        with mock.patch.object(_localfs.os, "fsync", side_effect=synced):
            version = self.new(JOBS, data)
        self.assertTrue(seen)
        self.assertEqual([names for names in seen if names], [])
        self.assertEqual(self.storage.read(JOBS), StoredObject(JOBS, data, version))

    def test_SNAP_08_the_pointer_keeps_the_old_bytes_until_the_new_bytes_are_complete(self):
        old, new, real, seen = b"o" * 1000, b"n" * 300_000, os.fsync, []
        version = self.put(POINTER, old)

        def synced(descriptor):
            real(descriptor)
            seen.append((self.root / POINTER).read_bytes())
        with mock.patch.object(_localfs.os, "fsync", side_effect=synced):
            self.put(POINTER, new, version)
        self.assertTrue(seen)
        self.assertEqual(set(seen), {old})
        self.assertEqual(self.storage.read(POINTER).data, new)

    def test_a_failed_write_is_a_StorageError(self):
        version = self.put(POINTER, b"old")
        operations = {"create": lambda: self.new(JOBS, b"new"),
                      "replace": lambda: self.put(POINTER, b"new", version)}
        for name, operation in operations.items():
            with self.subTest(operation=name):
                full = OSError(errno.ENOSPC, "no space left on device")
                with mock.patch.object(_localfs.os, "fsync", side_effect=full):
                    with self.assertRaises(StorageError):
                        operation()
        self.assertEqual(self.storage.read(POINTER).data, b"old")
        self.assertEqual(self.new(JOBS, b"new"), self.storage.read(JOBS).version)

    def test_SNAP_08_a_failed_write_leaves_no_object_and_no_temp_file(self):
        version = self.put(POINTER, b"old")
        before = files(self.root)
        full = OSError(errno.ENOSPC, "no space left on device")
        with mock.patch.object(_localfs.os, "fsync", side_effect=full):
            with self.assertRaises((StorageError, OSError)):
                self.put(POINTER, b"new", version)
            with self.assertRaises((StorageError, OSError)):
                self.new("data/extra.json", b"new")
        self.assertEqual(self.storage.read(POINTER), StoredObject(POINTER, b"old", version))
        with self.assertRaises(ObjectNotFound):
            self.storage.read("data/extra.json")
        self.assertEqual(files(self.root), before)

    def test_a_key_below_an_existing_object_is_a_StorageError(self):
        self.new("data/v/gold_one", b"an object, not a folder")
        self.put("data/latest", b"an object, not a folder")
        operations = {
            "create": lambda: self.new(JOBS, b"x"),
            "replace": lambda: self.put("data/latest/child.json", b"x"),
            "read": lambda: self.storage.read("data/latest/child.json"),
            "delete": lambda: self.storage.delete("data/latest/child.json",
                                                  expected_version="0" * 64)}
        for name, operation in operations.items():
            with self.subTest(operation=name), self.assertRaises(StorageError):
                operation()
        self.assertEqual(self.storage.read("data/v/gold_one").data, b"an object, not a folder")
        self.assertEqual(self.storage.read("data/latest").data, b"an object, not a folder")

    def test_object_data_must_be_bytes_and_is_never_coerced(self):
        for label, data in (("int", 5), ("list", [1, 2]), ("text", "x"), ("bytearray", bytearray(b"x"))):
            with self.subTest(data=label):
                for write in (lambda: self.storage.create(f"data/{label}.json", data,
                                                          cache_control=POINTER_CACHE),
                              lambda: self.put(f"data/{label}.json", data)):
                    with self.assertRaises(StorageError):
                        write()
                with self.assertRaises(ObjectNotFound):
                    self.storage.read(f"data/{label}.json")
        self.storage.create("data/ok.json", b"ok", cache_control=POINTER_CACHE)  # control

    def test_temp_files_never_sit_beside_version_files(self):
        key = "data/v/gold_one/jobs.json"
        with mock.patch.object(_localfs.os, "link", side_effect=OSError("killed before the link")), \
                mock.patch.object(_localfs.os, "rename", side_effect=OSError("killed")), \
                mock.patch.object(_localfs.os, "unlink", side_effect=OSError("killed")):
            with self.assertRaises(StorageError):
                self.storage.create(key, b"listing bytes", cache_control=POINTER_CACHE)
        version = self.root / "data" / "v" / "gold_one"
        self.assertEqual([entry.name for entry in version.iterdir()] if version.exists() else [], [])
        leftovers = [entry for entry in self.root.rglob("*") if entry.name.startswith(".jl-tmp-")]
        self.assertTrue(leftovers)  # the simulated kill left its temp file...
        self.assertEqual({entry.parent.name for entry in leftovers}, {_localfs.STAGING})  # ...in staging only

    def test_key_longer_than_the_bound_is_a_StorageError(self):
        for key in ("data/" + "a" * 40000, "/".join(["d"] * 5000)):
            with self.subTest(length=len(key)), self.assertRaises(StorageError):
                self.storage.create(key, b"x", cache_control=POINTER_CACHE)

    def test_create_and_replace_if_absent_cannot_both_succeed(self):
        key, real, outcome, hooked = "data/latest.json", _localfs.os.link, {}, []

        def interleaved(source, target):
            # A competing create() lands exactly between the replace-if-absent temp write and
            # its link. Whatever stops either writer (it exists, a lock) counts as a refusal.
            if not hooked:
                hooked.append(target)
                try:
                    outcome["create"] = self.storage.create(key, b"created", cache_control=POINTER_CACHE)
                except StorageError as exc:
                    outcome["create"] = exc
            return real(source, target)
        with mock.patch.object(_localfs.os, "link", side_effect=interleaved):
            try:
                outcome["replace"] = self.put(key, b"replaced")
            except PreconditionFailed as exc:
                outcome["replace"] = exc
        self.assertEqual(len(hooked), 1, "the interleaving never ran")
        self.assertEqual(set(outcome), {"create", "replace"})
        winners = sorted(name for name, result in outcome.items() if type(result) is str)
        self.assertEqual(len(winners), 1, f"both writers were told the object was absent: {winners}")
        self.assertEqual(self.storage.read(key).data,
                         {"create": b"created", "replace": b"replaced"}[winners[0]])

    def test_SNAP_08_replace_blocked_by_an_open_handle_keeps_the_pointer_whole(self):
        old, new = b"old" * 1000, b"new" * 2000
        version = self.put(POINTER, old)
        before = files(self.root)
        with open(self.root / POINTER, "rb") as held:
            try:
                self.put(POINTER, new, version)
                expected = new
            except StorageError as exc:
                self.assertNotIsInstance(exc, PreconditionFailed)
                expected = old
            self.assertEqual(held.read(), old)
        stored = self.storage.read(POINTER)
        self.assertEqual(stored.data, expected)
        self.assertEqual(files(self.root), before)
        self.put(POINTER, b"next", stored.version)
        self.assertEqual(self.storage.read(POINTER).data, b"next")

    def test_SNAP_08_reader_only_observes_complete_pointer_payloads(self):
        payloads = (b"a" * 200_000, b"b" * 300_001)
        digests = {hashlib.sha256(data).hexdigest() for data in payloads}
        version = self.put(POINTER, payloads[0])
        done, seen, errors = Event(), [], []

        def reader():
            try:
                while True:
                    last = done.is_set()
                    stored = self.storage.read(POINTER)
                    seen.append((hashlib.sha256(stored.data).hexdigest(), len(stored.data)))
                    if last:
                        return
            except BaseException as exc:
                errors.append(exc)
        thread = Thread(target=reader)
        thread.start()
        try:
            for step in range(1, 41):
                version = self.put(POINTER, payloads[step % 2], version)
        finally:
            done.set()
            thread.join(timeout=120)
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(seen)
        self.assertLessEqual({digest for digest, _ in seen}, digests)
        self.assertLessEqual({size for _, size in seen}, {200_000, 300_001})
        self.assertEqual(self.storage.read(POINTER).data, payloads[0])

    def test_create_race_has_exactly_one_winner(self):
        payloads = [bytes([65 + index]) * (50_000 + index) for index in range(8)]
        results = race(8, lambda index: self.new(JOBS, payloads[index]))
        winners = [index for index, (kind, _) in enumerate(results) if kind == "ok"]
        self.assertEqual(len(winners), 1)
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {ObjectExists})
        self.assertEqual(self.storage.read(JOBS),
                         StoredObject(JOBS, payloads[winners[0]], results[winners[0]][1]))
        self.assertEqual([name for name in files(self.root) if not hidden(name)], [JOBS])
        self.assertEqual([name for name in files(self.root) if "tmp" in name.lower()], [])

    def test_compare_and_swap_race_has_exactly_one_winner(self):
        version = self.put(POINTER, b"start")
        payloads = [bytes([97 + index]) * (50_000 + index) for index in range(8)]
        results = race(8, lambda index: self.put(POINTER, payloads[index], version))
        winners = [index for index, (kind, _) in enumerate(results) if kind == "ok"]
        self.assertEqual(len(winners), 1)
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {PreconditionFailed})
        self.assertEqual(self.storage.read(POINTER),
                         StoredObject(POINTER, payloads[winners[0]], results[winners[0]][1]))

    def test_compare_and_swap_race_across_processes_has_exactly_one_winner(self):
        version = self.put(POINTER, b"start")
        with ThreadPoolExecutor(4) as pool:
            runs = list(pool.map(lambda _: child(CAS_WORKER, self.root, POINTER, version), range(4)))
        codes = sorted(run.returncode for run in runs)
        self.assertEqual(codes, [0, 3, 3, 3], [run.stderr for run in runs])
        winner = next(run for run in runs if run.returncode == 0)
        self.assertEqual(self.storage.read(POINTER).data,
                         b"worker-%d;" % int(winner.stdout) * 4000)


class FileLocking(TempCase):
    def setUp(self):
        super().setUp()
        self.lock = self.tmp / "locks" / "section.lock"

    def holder(self):
        process = subprocess.Popen([sys.executable, "-B", "-c", LOCK_HOLDER, str(self.lock)],
                                   cwd=REPO, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True)
        self.addCleanup(self.reap, process)
        self.assertEqual(process.stdout.readline(), "locked\n")
        return process

    @staticmethod
    def reap(process):
        if process.poll() is None:
            process.kill()
        try:
            process.communicate(timeout=60)
        except ValueError:
            process.wait(timeout=60)

    def test_timeout_raises_StorageError_and_never_releases_the_holder(self):
        with _localfs.FileLock(self.lock):
            for _ in range(2):
                with self.assertRaises(StorageError):
                    _localfs.FileLock(self.lock, timeout=0).__enter__()
        with _localfs.FileLock(self.lock, timeout=0):
            pass

    def test_lock_excludes_another_process(self):
        process = self.holder()
        with self.assertRaises(StorageError):
            _localfs.FileLock(self.lock, timeout=0).__enter__()
        _, errors = process.communicate("\n", timeout=60)
        self.assertEqual(process.returncode, 0, errors)
        with _localfs.FileLock(self.lock, timeout=0):
            pass

    def test_lock_is_released_when_its_process_dies(self):
        process = self.holder()
        with self.assertRaises(StorageError):
            _localfs.FileLock(self.lock, timeout=0).__enter__()
        process.kill()
        process.communicate(timeout=60)
        with _localfs.FileLock(self.lock, timeout=60):
            pass

    def test_lock_serializes_threads(self):
        counter = self.tmp / "counter"
        counter.write_bytes(b"0")

        def bump(_):
            for _ in range(20):
                with _localfs.FileLock(self.lock):
                    counter.write_bytes(b"%d" % (int(counter.read_bytes()) + 1))
        self.assertEqual({kind for kind, _ in race(4, bump)}, {"ok"})
        self.assertEqual(counter.read_bytes(), b"80")

    def test_lock_serializes_processes(self):
        counter = self.tmp / "counter"
        counter.write_bytes(b"0")
        with ThreadPoolExecutor(3) as pool:
            runs = list(pool.map(lambda _: child(LOCK_COUNTER, self.lock, counter, 30), range(3)))
        self.assertEqual([run.returncode for run in runs], [0, 0, 0], [run.stderr for run in runs])
        self.assertEqual(counter.read_bytes(), b"90")


class ServedTreeRefusal(TempCase):
    def test_key_that_reenters_a_served_tree_is_refused(self):
        outside = self.tmp / "site"
        storage = LocalSnapshotStorage(outside / "web")
        with self.assertRaises(StorageError):
            storage.create("public/data/current.json", b"x", cache_control=POINTER_CACHE)
        with self.assertRaises(StorageError):
            LocalSnapshotStorage(outside / "other").replace(
                "web/public/data/current.json", b"x", expected_version=None,
                cache_control=POINTER_CACHE)
        self.assertFalse([path for path in outside.rglob("*") if path.name == "current.json"])

    def test_a_directory_is_adopted_only_through_the_adapters_own_sentinel_file(self):
        for label, plant in (("sentinel is a directory", lambda root: (root / SENTINEL).mkdir()),
                             ("sentinel has other content", lambda root: (root / SENTINEL).write_bytes(b"x")),
                             ("foreign file", lambda root: (root / "index.html").write_bytes(b"x"))):
            with self.subTest(label):
                root = self.tmp / label.replace(" ", "_")
                root.mkdir()
                plant(root)
                with self.assertRaises(StorageError):
                    LocalSnapshotStorage(root)
        root = self.tmp / "killed_constructor"
        (root / _localfs.STAGING).mkdir(parents=True)
        (root / _localfs.STAGING / ".jl-tmp-orphan").write_bytes(b"x")  # a constructor died here
        LocalSnapshotStorage(root)
        LocalSnapshotStorage(root)  # and re-opening its own directory works

    def test_root_inside_web_public_is_refused(self):
        for index, parts in enumerate(SERVED):
            for name, build in ADAPTERS:
                with self.subTest(parts=parts, adapter=name):
                    base = self.tmp / f"case-{index}-{name}"
                    with self.assertRaises(StorageError):
                        build(base.joinpath(*parts))
                    self.assertFalse(base.exists())

    def test_root_outside_web_public_is_accepted(self):
        for index, parts in enumerate(NOT_SERVED):
            for name, build in ADAPTERS:
                with self.subTest(parts=parts, adapter=name):
                    target = self.tmp.joinpath(f"case-{index}-{name}", *parts)
                    self.assertEqual(build(target).location, target)

    def test_relative_root_inside_web_public_is_refused(self):
        inside = self.tmp / "web" / "public"
        inside.mkdir(parents=True)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(inside)
        for name, build in ADAPTERS:
            with self.subTest(adapter=name), self.assertRaises(StorageError):
                build("data")
        self.assertEqual(list(inside.iterdir()), [])

    def test_root_reaching_web_public_through_a_link_is_refused(self):
        target = self.tmp / "web" / "public" / "data"
        target.mkdir(parents=True)
        link = self.tmp / "site"
        try:
            os.symlink(target, link, target_is_directory=True)
        except (OSError, NotImplementedError):
            try:
                import _winapi
                _winapi.CreateJunction(str(target), str(link))
            except (ImportError, AttributeError, OSError):
                self.skipTest("this platform cannot create a directory link without privileges")
        self.addCleanup(lambda: os.path.lexists(link) and (
            os.rmdir(link) if os.name == "nt" else os.unlink(link)))
        for name, build in ADAPTERS:
            with self.subTest(adapter=name), self.assertRaises(StorageError):
                build(link)
        self.assertEqual(list(target.iterdir()), [])

    def test_root_aliasing_web_public_never_lands_in_the_served_tree(self):
        aliases = (("web", "public.", "data"), ("web.", "public", "data"),
                   ("web", "public ", "data"))
        for index, parts in enumerate(aliases):
            for name, build in ADAPTERS:
                with self.subTest(parts=parts, adapter=name):
                    base = self.tmp / f"alias-{index}-{name}"
                    try:
                        build(base.joinpath(*parts))
                    except (StorageError, OSError):
                        pass
                    self.assertEqual(served(base), [])


class LocalGuard(TempCase):
    def setUp(self):
        super().setUp()
        self.directory = self.tmp / "control"
        self.clock = support.FixedClock()
        self.guard = LocalPublisherGuard.provision(self.directory, clock=self.clock)
        self.state = self.directory / "publisher_guard.json"

    def unowned(self, generation):
        return {"resource": "publisher", "generation": generation, "owner": None}

    def owned(self, claim):
        return {"resource": "publisher", "generation": claim.generation,
                "owner": {"token": claim.token, "holder": claim.holder,
                          "acquired_at_us": claim.acquired_at_us}}

    def test_provision_creates_generation_zero_unowned(self):
        self.assertEqual(self.guard.inspect(), self.unowned(0))
        self.assertIsInstance(self.guard, PublisherGuard)
        self.assertEqual(self.guard.location, self.directory)

    def test_provision_never_overwrites_an_existing_state(self):
        claim = self.guard.acquire("publish:gold_a")
        before = self.state.read_bytes()
        again = LocalPublisherGuard.provision(self.directory, clock=self.clock)
        self.assertEqual(self.state.read_bytes(), before)
        again.check(claim)
        with self.assertRaises(PublisherBusy):
            again.acquire("publish:gold_b")
        self.guard.release(claim)
        LocalPublisherGuard.provision(self.directory)
        self.assertEqual(self.guard.inspect(), self.unowned(1))

    def test_unprovisioned_guard_fails_closed(self):
        directory = self.tmp / "never-provisioned"
        guard = LocalPublisherGuard(directory, clock=self.clock)
        claim = GuardClaim("publisher", 1, "0" * 32, "publish:gold_a", 0)
        attempts = {
            "acquire": lambda: guard.acquire("publish:gold_a"),
            "check": lambda: guard.check(claim), "release": lambda: guard.release(claim),
            "inspect": guard.inspect,
            "force_release": lambda: guard.force_release(
                generation=1, token=claim.token, holder=claim.holder, confirmation=CONFIRMED)}
        for name, attempt in attempts.items():
            with self.subTest(operation=name), self.assertRaises(OwnershipLost):
                attempt()
        self.assertFalse((directory / "publisher_guard.json").exists())
        LocalPublisherGuard.provision(directory, clock=self.clock)
        self.assertEqual(guard.acquire("publish:gold_a").generation, 1)

    def test_acquire_returns_the_claim_it_recorded(self):
        claim = self.guard.acquire("publish:gold_a")
        self.assertEqual(
            (claim.resource, claim.generation, claim.holder, claim.acquired_at_us),
            ("publisher", 1, "publish:gold_a", epoch_micros(support.NOW)))
        self.assertRegex(claim.token, r"\A[0-9a-f]{32}\Z")
        self.assertEqual(self.guard.inspect(), self.owned(claim))
        with self.assertRaises(FrozenInstanceError):
            claim.generation = 2
        self.guard.release(claim)
        self.assertNotEqual(self.guard.acquire("publish:gold_a").token, claim.token)

    def test_second_acquire_is_PublisherBusy_naming_the_holder_but_not_the_token(self):
        claim = self.guard.acquire("publish:gold_a")
        before = self.state.read_bytes()
        for contender in (self.guard, LocalPublisherGuard(self.directory)):
            with self.assertRaises(PublisherBusy) as caught:
                contender.acquire("publish:gold_b")
            text = f"{caught.exception} {caught.exception.reasons!r}"
            self.assertIn("publish:gold_a", text)
            self.assertIn(str(claim.generation), text)
            self.assertNotIn(claim.token, text)
        self.assertEqual(self.state.read_bytes(), before)
        self.guard.check(claim)

    def test_ownership_is_never_stolen_however_much_time_passes(self):
        claim = self.guard.acquire("publish:gold_a")
        for delta in (dict(seconds=1), dict(hours=48), dict(days=3650)):
            self.clock.advance(**delta)
            contenders = (self.guard, LocalPublisherGuard(self.directory, clock=self.clock),
                          LocalPublisherGuard.provision(self.directory, clock=self.clock))
            for contender in contenders:
                with self.subTest(elapsed=delta), self.assertRaises(PublisherBusy):
                    contender.acquire("publish:gold_b")
            self.guard.check(claim)
        self.assertEqual(self.guard.inspect(), self.owned(claim))
        self.guard.release(claim)
        self.assertEqual(self.guard.acquire("publish:gold_b").generation, 2)

    def test_check_passes_only_for_the_exact_current_owner(self):
        first = self.guard.acquire("publish:gold_a")
        self.assertIsNone(self.guard.check(first))
        impostors = {"token": replace(first, token="0" * 32),
                     "next generation": replace(first, generation=2),
                     "earlier generation": replace(first, generation=0),
                     "holder": replace(first, holder="publish:gold_b")}
        for label, claim in impostors.items():
            with self.subTest(wrong=label), self.assertRaises(OwnershipLost):
                self.guard.check(claim)
        self.guard.check(first)
        self.guard.release(first)
        with self.assertRaises(OwnershipLost):
            self.guard.check(first)
        second = self.guard.acquire("publish:gold_a")
        with self.assertRaises(OwnershipLost):
            self.guard.check(first)
        self.guard.check(second)

    def test_release_is_refused_for_anything_but_the_current_claim(self):
        first = self.guard.acquire("publish:gold_a")
        self.guard.release(first)
        second = self.guard.acquire("publish:gold_a")
        stale = {"earlier claim": first, "token": replace(second, token="0" * 32),
                 "generation": replace(second, generation=3),
                 "holder": replace(second, holder="publish:gold_b")}
        for label, claim in stale.items():
            with self.subTest(wrong=label):
                with self.assertRaises(OwnershipLost):
                    self.guard.release(claim)
                self.assertEqual(self.guard.inspect(), self.owned(second))
        self.assertIsNone(self.guard.release(second))
        self.assertEqual(self.guard.inspect(), self.unowned(2))
        with self.assertRaises(OwnershipLost):
            self.guard.release(second)

    def test_generation_strictly_increases_and_is_never_reset(self):
        seen = []
        for turn in range(1, 7):
            claim = self.guard.acquire(f"publish:gold_{turn}")
            seen.append(claim.generation)
            if turn % 2:
                self.guard.release(claim)
            else:
                self.guard.force_release(generation=claim.generation, token=claim.token,
                                         holder=claim.holder, confirmation=CONFIRMED)
            self.assertEqual(self.guard.inspect(), self.unowned(claim.generation))
            LocalPublisherGuard.provision(self.directory, clock=self.clock)
        self.assertEqual(seen, [1, 2, 3, 4, 5, 6])

    def test_force_release_requires_the_exact_owner_and_confirmation(self):
        self.assertEqual(guard_module.TERMINATION_CONFIRMED, CONFIRMED)
        self.guard.release(self.guard.acquire("publish:gold_0"))
        claim = self.guard.acquire("publish:gold_a")
        exact_owner = dict(generation=claim.generation, token=claim.token, holder=claim.holder,
                           confirmation=CONFIRMED)
        wrong = {
            "confirmation": ("", "yes", CONFIRMED.upper(), CONFIRMED + " ", CONFIRMED + ".", None,
                             True),
            "generation": (claim.generation + 1, claim.generation - 1, 0, str(claim.generation),
                           None),
            "token": ("0" * 32, claim.token + "0", claim.token[:-1], "", None),
            "holder": ("publish:gold_b", claim.holder + " ", claim.holder.upper(), "", None)}
        before = self.state.read_bytes()
        for name, values in wrong.items():
            for value in values:
                with self.subTest(argument=name, value=value):
                    with self.assertRaises(OwnershipLost):
                        self.guard.force_release(**{**exact_owner, name: value})
                    self.assertEqual(self.state.read_bytes(), before)
        self.guard.check(claim)
        self.assertIsNone(self.guard.force_release(**exact_owner))
        self.assertEqual(self.guard.inspect(), self.unowned(2))
        for refused in (lambda: self.guard.check(claim), lambda: self.guard.release(claim),
                        lambda: self.guard.force_release(**exact_owner)):
            with self.assertRaises(OwnershipLost):
                refused()
        self.assertEqual(self.guard.acquire("publish:gold_b").generation, 3)

    def test_corrupt_or_deleted_state_fails_closed_and_is_never_reprovisioned(self):
        claim = self.guard.acquire("publish:gold_a")
        good = self.state.read_bytes()
        owner = self.owned(claim)["owner"]

        def state(**changes):
            return canonical_bytes({**self.owned(claim), **changes})
        broken = {
            "deleted": None, "empty": b"", "truncated": good[:-1], "not json": b"unowned",
            "null": b"null", "list": b"[]", "byte order mark": b"\xef\xbb\xbf" + good,
            "duplicate key": good[:-1] + b',"generation":0}',
            "fractional generation": good.replace(b'"generation":1,', b'"generation":1.0,'),
            "other resource": state(resource="gold"), "negative generation": state(generation=-1),
            "text generation": state(generation="1"), "boolean generation": state(generation=True),
            "null generation": state(generation=None), "extra field": state(lease_seconds=60),
            "missing owner": canonical_bytes({"resource": "publisher", "generation": 1}),
            "missing generation": canonical_bytes({"resource": "publisher", "owner": None}),
            "owner without token": state(owner={k: v for k, v in owner.items() if k != "token"}),
            "owner with empty token": state(owner={**owner, "token": ""}),
            "owner with numeric token": state(owner={**owner, "token": 7}),
            "owner with empty holder": state(owner={**owner, "holder": ""}),
            "owner with text time": state(owner={**owner, "acquired_at_us": "now"}),
            "owner with extra field": state(owner={**owner, "expires_at_us": 1}),
            "owner as list": state(owner=sorted(owner)), "owner as text": state(owner="nobody")}
        self.assertIn(b'"generation":1.0,', broken["fractional generation"])
        attempts = {
            "acquire": lambda: self.guard.acquire("publish:gold_b"),
            "check": lambda: self.guard.check(claim), "release": lambda: self.guard.release(claim),
            "inspect": self.guard.inspect,
            "force_release": lambda: self.guard.force_release(
                generation=claim.generation, token=claim.token, holder=claim.holder,
                confirmation=CONFIRMED),
            "fresh instance": lambda: LocalPublisherGuard(self.directory).acquire("publish:x")}
        for label, data in broken.items():
            if data is None:
                self.state.unlink()
            else:
                self.state.write_bytes(data)
            for name, attempt in attempts.items():
                with self.subTest(state=label, operation=name):
                    with self.assertRaises(OwnershipLost):
                        attempt()
                    self.assertEqual(self.state.read_bytes() if self.state.exists() else None, data)
            self.state.write_bytes(good)
            self.guard.check(claim)

    def test_thread_race_has_exactly_one_owner(self):
        results = race(8, lambda index: self.guard.acquire(f"publish:gold_{index}"))
        claims = [value for kind, value in results if kind == "ok"]
        self.assertEqual(len(claims), 1)
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {PublisherBusy})
        self.assertEqual(claims[0].generation, 1)
        self.assertEqual(self.guard.inspect(), self.owned(claims[0]))
        self.guard.check(claims[0])

    def test_guard_is_separate_from_the_gold_writer_guard(self):
        tree = ast.parse(Path(guard_module.__file__).read_text(encoding="utf-8"))
        imported = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imported.add("." * node.level + (node.module or ""))
        self.assertIn(".errors", imported)
        self.assertEqual(sorted(name for name in imported if any(
            word in name for word in ("gold", "ownership", "shared", "pyspark", "config"))), [])
        self.assertEqual(guard_module.RESOURCE, "publisher")


class LocalRegistry(TempCase):
    def setUp(self):
        super().setUp()
        self.directory = self.tmp / "control"
        self.registry = LocalPublicationRegistry(self.directory)

    def path(self, snapshot_id=SNAPSHOT):
        return self.directory / "records" / f"{snapshot_id}.json"

    def step(self, stored, status, **changes):
        if status == PUBLISHED and stored.status != PUBLISHED:
            changes.setdefault("activation", activation(
                "rollback" if stored.status == SUPERSEDED else "publish"))
        return self.registry.update(
            replace(stored, status=status, history=stored.history + [entry(stored.status, status)],
                    updated_at=LATER, **changes), expected_revision=stored.revision)

    def reach(self, snapshot_id, status):
        stored = self.registry.create(record(snapshot_id))
        for target in ROUTES[status]:
            stored = self.step(stored, target)
        return stored

    def test_lifecycle_constants_are_the_documented_ones(self):
        self.assertEqual(
            (VALIDATING, VALIDATED, PUBLISHED, SUPERSEDED, FAILED, EXPIRED, REVOKED), STATUSES)
        self.assertEqual({status: set(targets) for status, targets in TRANSITIONS.items()}, LIFECYCLE)
        self.assertEqual(sorted(IMMUTABLE_FIELDS), sorted(PINNED))
        self.assertIsInstance(self.registry, PublicationRegistry)
        self.assertEqual(self.registry.location, self.directory)

    def test_create_assigns_revision_one_and_requires_the_first_lifecycle_entry(self):
        stored = self.registry.create(record(revision=7))
        self.assertEqual(stored, replace(record(), revision=1))
        self.assertEqual(self.registry.get(SNAPSHOT), stored)
        first = entry(None, "VALIDATING")
        refused = {f"status {status}": dict(status=status) for status in STATUSES[1:]}
        refused.update({
            "entry for another first status": dict(status="VALIDATED",
                                                   history=[entry(None, "VALIDATED")]),
            "no history": dict(history=[]),
            "two entries": dict(history=[first, entry("VALIDATING", "VALIDATING")]),
            "entry from a status": dict(history=[entry("VALIDATING", "VALIDATING")]),
            "entry to another status": dict(history=[entry(None, "VALIDATED")]),
            "entry without from": dict(history=[{k: v for k, v in first.items() if k != "from"}])})
        for index, (label, changes) in enumerate(refused.items(), 1):
            with self.subTest(case=label):
                with self.assertRaises(IllegalTransition):
                    self.registry.create(record(sid(index), **changes))
                self.assertIsNone(self.registry.get(sid(index)))
        self.assertEqual(self.registry.list(), (stored,))

    def test_duplicate_create_is_RegistryConflict_and_keeps_the_first_record(self):
        first = self.registry.create(record())
        before = self.path().read_bytes()
        duplicates = {"identical": record(), "different": record(record_count=1,
                                                                 run_id=support.RUN_B)}
        for label, duplicate in duplicates.items():
            with self.subTest(duplicate=label):
                with self.assertRaises(RegistryConflict) as caught:
                    self.registry.create(duplicate)
                self.assertNotIsInstance(caught.exception, IllegalTransition)
        self.assertEqual(self.path().read_bytes(), before)
        self.assertEqual(self.registry.get(SNAPSHOT), first)

    def test_create_race_has_exactly_one_winner(self):
        results = race(8, lambda index: self.registry.create(record(record_count=index + 1)))
        winners = [index for index, (kind, _) in enumerate(results) if kind == "ok"]
        self.assertEqual(len(winners), 1)
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {RegistryConflict})
        self.assertEqual(self.registry.get(SNAPSHOT),
                         replace(record(record_count=winners[0] + 1), revision=1))

    def test_get_returns_None_for_unknown_and_invalid_ids_are_refused(self):
        self.assertIsNone(self.registry.get(SNAPSHOT))
        outside = self.tmp / "gold_a.json"
        outside.write_bytes(canonical_bytes(replace(record("gold_a"), revision=1).to_dict()))
        before = outside.read_bytes()
        for bad in INVALID_IDS:
            operations = {
                "get": lambda: self.registry.get(bad),
                "create": lambda: self.registry.create(record(bad)),
                "update": lambda: self.registry.update(record(bad), expected_revision=1)}
            for name, operation in operations.items():
                with self.subTest(snapshot_id=ascii(bad), operation=name):
                    with self.assertRaises(RegistryConflict):
                        operation()
        self.assertEqual(outside.read_bytes(), before)
        self.assertEqual(sorted(path.name for path in self.tmp.iterdir()), ["control", "gold_a.json"])
        self.assertEqual(self.registry.list(), ())
        for good in ("g" * 64, "A1-b_c", "0"):
            with self.subTest(snapshot_id=good):
                self.assertEqual(self.registry.create(record(good)), self.registry.get(good))

    def test_get_never_returns_the_record_of_another_snapshot_id(self):
        stored = self.registry.create(record("gold_abc"))
        self.assertEqual(self.registry.get("gold_abc"), stored)
        for other in ("GOLD_ABC", "Gold_abc", "gold_ABC"):
            with self.subTest(requested=other):
                try:
                    found = self.registry.get(other)
                except RegistryConflict:
                    continue
                self.assertIsNone(found)

    def test_update_with_a_wrong_expected_revision_changes_nothing(self):
        stored = self.registry.create(record())
        before = self.path().read_bytes()
        proposal = replace(stored, status=VALIDATED, validated_at=LATER, updated_at=LATER,
                           history=stored.history + [entry(VALIDATING, VALIDATED)])
        for revision in (0, 2, -1, 99, None, "1"):
            with self.subTest(expected_revision=revision):
                with self.assertRaises(RegistryConflict) as caught:
                    self.registry.update(proposal, expected_revision=revision)
                self.assertNotIsInstance(caught.exception, IllegalTransition)
                self.assertEqual(self.path().read_bytes(), before)
        updated = self.registry.update(proposal, expected_revision=1)
        self.assertEqual((updated.revision, updated.status), (2, VALIDATED))
        with self.assertRaises(RegistryConflict):
            self.registry.update(replace(updated, error_code="LATE"), expected_revision=1)
        self.assertEqual(self.registry.get(SNAPSHOT), updated)
        with self.assertRaises(RegistryConflict):
            self.registry.update(record(sid(5)), expected_revision=1)
        self.assertIsNone(self.registry.get(sid(5)))

    def test_revision_is_assigned_by_the_registry(self):
        stored = self.registry.create(record())
        updated = self.registry.update(replace(stored, revision=40, error_code="NOTE"),
                                       expected_revision=1)
        self.assertEqual(updated.revision, 2)
        self.assertEqual(self.registry.get(SNAPSHOT).revision, 2)
        self.assertEqual(self.registry.update(replace(updated, revision=0, error_code=None),
                                              expected_revision=2).revision, 3)

    def test_every_status_pair_follows_the_lifecycle(self):
        number = 0
        for source in STATUSES:
            for target in STATUSES:
                number += 1
                with self.subTest(source=source, target=target):
                    stored = self.reach(sid(number), source)
                    self.assertEqual(stored.status, source)
                    before = self.path(stored.snapshot_id).read_bytes()
                    if target == source or target in LIFECYCLE[source]:
                        updated = self.step(stored, target)
                        self.assertEqual((updated.status, updated.revision),
                                         (target, stored.revision + 1))
                        self.assertEqual(updated.history, stored.history + [entry(source, target)])
                        self.assertEqual(self.registry.get(stored.snapshot_id), updated)
                    else:
                        for kind in ("publish", "rollback"):
                            with self.assertRaises(IllegalTransition):
                                self.step(stored, target, activation=activation(kind))
                        self.assertEqual(self.path(stored.snapshot_id).read_bytes(), before)

    def test_PUBLISHED_needs_the_activation_intent_of_its_origin(self):
        cases = ((VALIDATED, "publish", "rollback"), (SUPERSEDED, "rollback", "publish"))
        for number, (source, kind, other) in enumerate(cases, 1):
            stored = self.reach(sid(number), source)
            before = self.path(stored.snapshot_id).read_bytes()
            wrong = {"none": None, "empty": {}, "other kind": activation(other),
                     "kind in upper case": activation(kind.upper()), "kind missing": {
                         key: value for key, value in activation(kind).items() if key != "kind"}}
            for label, intent in wrong.items():
                with self.subTest(source=source, activation=label):
                    with self.assertRaises(IllegalTransition):
                        self.step(stored, PUBLISHED, activation=intent)
                    self.assertEqual(self.path(stored.snapshot_id).read_bytes(), before)
            updated = self.step(stored, PUBLISHED, activation=activation(kind))
            self.assertEqual((updated.status, updated.activation["kind"]), (PUBLISHED, kind))

    def test_a_transition_needs_exactly_one_matching_history_entry(self):
        stored = self.registry.create(record())
        before = self.path().read_bytes()
        good = entry(VALIDATING, VALIDATED)
        wrong = {"no entry": [], "two entries": [good, good],
                 "entry and annotation": [good, entry(VALIDATED, VALIDATED)],
                 "reversed": [entry(VALIDATED, VALIDATING)], "other origin": [entry(None, VALIDATED)],
                 "other target": [entry(VALIDATING, FAILED)],
                 "annotation only": [entry(VALIDATING, VALIDATING)]}
        for label, added in wrong.items():
            with self.subTest(history=label):
                with self.assertRaises(RegistryConflict):
                    self.registry.update(replace(stored, status=VALIDATED,
                                                 history=stored.history + added),
                                         expected_revision=1)
                self.assertEqual(self.path().read_bytes(), before)
        updated = self.registry.update(
            replace(stored, status=VALIDATED, history=stored.history + [good]), expected_revision=1)
        self.assertEqual(updated.history[-1], good)

    def test_an_unknown_status_is_never_stored(self):
        stored = self.registry.create(record())
        before = self.path().read_bytes()
        for status in ("validated", "ACTIVE", "PUBLISHING", "", None):
            with self.subTest(status=status), self.assertRaises(IllegalTransition):
                self.registry.update(replace(stored, status=status, history=stored.history + [
                    entry(VALIDATING, status)]), expected_revision=1)
        self.assertEqual(self.path().read_bytes(), before)
        self.assertEqual(self.step(stored, VALIDATED).status, VALIDATED)

    def test_every_pinned_field_is_immutable(self):
        stored = self.registry.create(record())
        before = self.path().read_bytes()
        pointer = "/data/current.json"
        changed = (
            ("snapshot_id", sid(2)), ("run_id", support.RUN_B), ("channel", "public"),
            ("format_id", "json-v2"), ("schema_version", 2), ("published_at", LATER),
            ("expires_at", "2026-03-04T03:00:00.250Z"),
            ("scope", {**stored.scope, "country_code": "NL"}),
            ("sources", [{**stored.sources[0], "link_origins": ["https://example.invalid"]}]),
            ("sources", []), ("sources", stored.sources * 2),
            ("gold", {**stored.gold, "inventory_sha256": "0" * 64}),
            ("gold", {**stored.gold, "permission_version": 1}),
            ("artifacts", {**stored.artifacts, pointer: {"bytes": 211, "sha256": "0" * 64}}),
            ("artifacts", {key: value for key, value in stored.artifacts.items() if key != pointer}),
            ("manifest_path", record(sid(2)).manifest_path), ("manifest_sha256", "0" * 64),
            ("record_count", 25), ("total_bytes", 5249), ("created_at", LATER))
        self.assertEqual({name for name, _ in changed}, set(PINNED))
        moved = dict(status=VALIDATED, history=stored.history + [entry(VALIDATING, VALIDATED)])
        for name, value in changed:
            for label, extra in (("annotation", {}), ("transition", moved)):
                with self.subTest(field=name, value=value, update=label):
                    proposal = replace(stored, **{name: value}, **extra)
                    with self.assertRaises(RegistryConflict):
                        check_update(stored, proposal)
                    with self.assertRaises(RegistryConflict):
                        self.registry.update(proposal, expected_revision=1)
                    self.assertEqual(self.path().read_bytes(), before)
        self.assertEqual(self.registry.list(), (stored,))
        self.assertIsNone(check_update(stored, replace(stored, **moved)))
        self.assertEqual(self.registry.update(replace(stored, **moved), expected_revision=1).status,
                         VALIDATED)

    def test_a_pinned_integer_cannot_be_rewritten_as_a_boolean(self):
        stored = self.registry.create(record(record_count=1))
        before = self.path().read_bytes()
        for name in ("schema_version", "record_count"):
            with self.subTest(field=name):
                with self.assertRaises(RegistryConflict):
                    self.registry.update(replace(stored, **{name: True}), expected_revision=1)
                self.assertEqual(self.path().read_bytes(), before)

    def test_authorizations_and_history_are_append_only(self):
        stored = self.registry.create(record())
        stored = self.registry.update(
            replace(stored, authorizations=stored.authorizations + [authorization("resume")],
                    history=stored.history + [entry(VALIDATING, VALIDATING, "re-authorized")]),
            expected_revision=1)
        stored = self.step(stored, VALIDATED)
        self.assertEqual((len(stored.authorizations), len(stored.history)), (2, 3))
        before = self.path().read_bytes()

        def altered(items, index, path, value):
            copy = json.loads(json.dumps(items))
            target = copy[index]
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = value
            return copy
        new = {"authorizations": authorization("activation"), "history": entry(VALIDATED, VALIDATED)}
        tampered = {
            "authorizations": {"nested grant changed": altered(
                stored.authorizations, 0, ("grants", 0, "permission_version"), 2),
                "earlier entry changed": altered(stored.authorizations, 0, ("digest",), "0" * 64)},
            "history": {"earlier entry changed": altered(
                stored.history, 0, ("reason",), "rewritten")}}
        for name in tampered:
            items = getattr(stored, name)
            tampered[name].update({
                "last removed": items[:-1], "first removed": items[1:], "emptied": [],
                "reordered": items[::-1], "inserted first": [new[name]] + items,
                "changed and appended": tampered[name]["earlier entry changed"] + [new[name]]})
        for name, cases in tampered.items():
            for label, value in cases.items():
                with self.subTest(field=name, case=label):
                    with self.assertRaises(RegistryConflict):
                        self.registry.update(replace(stored, **{name: value}),
                                             expected_revision=stored.revision)
                    self.assertEqual(self.path().read_bytes(), before)
        appended = self.registry.update(
            replace(stored, authorizations=stored.authorizations + [new["authorizations"]],
                    history=stored.history + [new["history"]]), expected_revision=stored.revision)
        self.assertEqual((appended.authorizations[:2], appended.history[:3]),
                         (stored.authorizations, stored.history))
        self.assertEqual((len(appended.authorizations), len(appended.history)), (3, 4))

    def test_annotation_without_a_status_change(self):
        stored = self.reach(SNAPSHOT, VALIDATED)
        plain = self.registry.update(replace(stored, error_code="NOTE", updated_at=LATER),
                                     expected_revision=stored.revision)
        self.assertEqual((plain.status, plain.history, plain.error_code, plain.revision),
                         (VALIDATED, stored.history, "NOTE", stored.revision + 1))
        note = entry(VALIDATED, VALIDATED, "takedown removed 3 artifacts")
        noted = self.registry.update(replace(plain, history=plain.history + [note]),
                                     expected_revision=plain.revision)
        self.assertEqual((noted.status, noted.history), (VALIDATED, plain.history + [note]))
        before = self.path().read_bytes()
        mismatching = {"transition entry": [entry(VALIDATED, PUBLISHED)],
                       "earlier transition": [entry(VALIDATING, VALIDATED)],
                       "annotation then transition": [note, entry(VALIDATED, FAILED)]}
        for label, added in mismatching.items():
            with self.subTest(history=label):
                with self.assertRaises(RegistryConflict):
                    self.registry.update(replace(noted, history=noted.history + added),
                                         expected_revision=noted.revision)
                self.assertEqual(self.path().read_bytes(), before)

    def test_annotation_entry_must_name_the_unchanged_status(self):
        stored = self.reach(SNAPSHOT, VALIDATED)
        stored = self.registry.update(
            replace(stored, history=stored.history + [entry(VALIDATED, VALIDATED)]),
            expected_revision=stored.revision)
        before = self.path().read_bytes()
        for status in (PUBLISHED, REVOKED, None):
            with self.subTest(entry_status=status):
                with self.assertRaises(RegistryConflict):
                    self.registry.update(
                        replace(stored, history=stored.history + [entry(status, status)]),
                        expected_revision=stored.revision)
                self.assertEqual(self.path().read_bytes(), before)

    def test_list_is_sorted_by_snapshot_id_and_complete(self):
        self.assertEqual(self.registry.list(), ())
        ids = [sid(number) for number in (0xc0ffee, 3, 0xab, 1, 2 ** 128 - 1)]
        created = {snapshot_id: self.registry.create(record(snapshot_id)) for snapshot_id in ids}
        created[ids[1]] = self.step(created[ids[1]], VALIDATED)
        listed = self.registry.list()
        self.assertIs(type(listed), tuple)
        self.assertEqual(list(listed), [created[snapshot_id] for snapshot_id in sorted(ids)])
        for item in listed:
            self.assertEqual(self.registry.get(item.snapshot_id), item)

    def test_list_orders_by_snapshot_id_for_ids_of_any_shape(self):
        for number, ids in enumerate((["gold_a", "gold_a-1", "gold_a_1"], ["alpha", "Zeta"])):
            with self.subTest(ids=ids):
                registry = LocalPublicationRegistry(self.tmp / f"control-{number}")
                for snapshot_id in ids:
                    registry.create(record(snapshot_id))
                self.assertEqual([item.snapshot_id for item in registry.list()], sorted(ids))

    def test_corrupt_record_files_are_RegistryConflict(self):
        stored = self.registry.create(record())
        good, body = self.path().read_bytes(), stored.to_dict()
        broken = {
            "empty": b"", "truncated": good[:len(good) // 2], "not json": b"PUBLISHED",
            "list": b"[]", "null": b"null", "byte order mark": b"\xef\xbb\xbf" + good,
            "invalid utf-8": good[:-1] + b"\xff}", "duplicate key": good[:-1] + b',"revision":1}',
            "fractional number": good.replace(b'"record_count":24,', b'"record_count":24.0,'),
            "unknown field": canonical_bytes({**body, "notes": "x"}),
            "missing status": canonical_bytes({k: v for k, v in body.items() if k != "status"}),
            "missing revision": canonical_bytes({k: v for k, v in body.items() if k != "revision"}),
            "unknown status": canonical_bytes({**body, "status": "ACTIVE"}),
            "another snapshot id": canonical_bytes({**body, "snapshot_id": sid(9)})}
        self.assertIn(b'"record_count":24.0,', broken["fractional number"])
        operations = {
            "get": lambda: self.registry.get(SNAPSHOT), "list": self.registry.list,
            "update": lambda: self.registry.update(replace(stored, error_code="NOTE"),
                                                   expected_revision=1),
            "create": lambda: self.registry.create(record())}
        for label, data in broken.items():
            self.path().write_bytes(data)
            for name, operation in operations.items():
                with self.subTest(file=label, operation=name):
                    with self.assertRaises(RegistryConflict):
                        operation()
                    self.assertEqual(self.path().read_bytes(), data)
        self.path().write_bytes(good)
        self.assertEqual(self.registry.list(), (stored,))
        self.path(sid(9)).write_bytes(good)
        for name, operation in (("get", lambda: self.registry.get(sid(9))),
                                ("list", self.registry.list)):
            with self.subTest(file="copied under another name", operation=name):
                with self.assertRaises(RegistryConflict):
                    operation()
        self.assertEqual(self.registry.get(SNAPSHOT), stored)

    def test_record_with_wrong_value_types_is_corrupt(self):
        body = self.registry.create(record()).to_dict()
        wrong = (("revision", "1"), ("revision", None), ("history", None), ("authorizations", {}),
                 ("schema_version", True), ("scope", []), ("record_count", "24"))
        for name, value in wrong:
            with self.subTest(field=name, value=value):
                self.path().write_bytes(canonical_bytes({**body, name: value}))
                with self.assertRaises(RegistryConflict):
                    self.registry.get(SNAPSHOT)

    def test_from_dict_refuses_unknown_missing_and_non_object_bodies(self):
        body = record().to_dict()
        self.assertEqual(PublicationRecord.from_dict(dict(body)), record())
        bad = {"unknown field": {**body, "notes": 1},
               "missing field": {k: v for k, v in body.items() if k != "history"},
               "list": [body], "none": None, "text": "record"}
        for label, value in bad.items():
            with self.subTest(body=label), self.assertRaises(RegistryConflict):
                PublicationRecord.from_dict(value)

    def test_round_trip_preserves_every_value_exactly(self):
        rich = record(
            sources=[{"source_id": "test_publisher", "site_url": "https://publisher.example",
                      "label": "Fixture \u2014 Z\u00fcrich \u6771\u4eac \U0001f600 \"quoted\" \\ /",
                      "link_origins": ["https://publisher.example", "https://example.invalid"]}],
            gold={"run_id": support.RUN_A, "cutoff_us": MAX_SAFE_INTEGER,
                  "context_json": '{"line":"\\n","quote":"\\""}',
                  "nested": {"empty_list": [], "empty_object": {}, "negative": -MAX_SAFE_INTEGER,
                             "zero": 0, "one": 1, "flags": [True, False, None, 0, 1, ""],
                             "": "empty key", "z": [[1, [2, {"k": None}]]]}},
            activation=activation("publish"),
            withdrawal={"target_status": "REVOKED", "reason": "authorization denied",
                        "intended_at": STAMP, "expected_pointer_version": None, "takedown": True,
                        "takedown_completed_at": None, "guard_generation": 3},
            previous_snapshot_id=sid(1), validated_at=LATER, error_code="READBACK_MISMATCH")
        expected = {**rich.to_dict(), "revision": 1}
        stored = self.registry.create(rich)
        loaded = self.registry.get(SNAPSHOT)
        for label, value in (("returned", stored), ("loaded", loaded),
                             ("listed", self.registry.list()[0])):
            with self.subTest(record=label):
                self.assertTrue(exact(value.to_dict(), expected))
        self.assertEqual(self.path().read_bytes(), canonical_bytes(expected))
        self.assertEqual(PublicationRecord.from_dict(loaded.to_dict()), loaded)
        self.registry.update(replace(loaded, error_code=None, updated_at=LATER), expected_revision=1)
        expected.update(error_code=None, updated_at=LATER, revision=2)
        self.assertTrue(exact(self.registry.get(SNAPSHOT).to_dict(), expected))
        self.assertEqual(self.path().read_bytes(), canonical_bytes(expected))

    def test_values_outside_JSON_are_refused_and_nothing_is_stored(self):
        outside = (("float", dict(total_bytes=1.5)), ("bytes", dict(manifest_sha256=b"c" * 64)),
                   ("set", dict(scope={"source_id"})), ("not a number", dict(record_count=float("nan"))))
        for number, (label, changes) in enumerate(outside, 1):
            with self.subTest(value=label):
                with self.assertRaises(PublicationError):
                    self.registry.create(record(sid(number), **changes))
                self.assertIsNone(self.registry.get(sid(number)))
        self.assertEqual(files(self.directory / "records"), [])
        stored = self.registry.create(record())
        before = self.path().read_bytes()
        with self.assertRaises(PublicationError):
            self.registry.update(replace(stored, error_code=1.5), expected_revision=1)
        self.assertEqual(self.path().read_bytes(), before)
        self.assertEqual(files(self.directory / "records"), [f"{SNAPSHOT}.json"])

    def test_concurrent_updates_with_one_expected_revision_have_one_winner(self):
        stored = self.registry.create(record())
        results = race(8, lambda index: self.registry.update(
            replace(stored, error_code=f"WRITER_{index}"), expected_revision=1))
        winners = [(index, value) for index, (kind, value) in enumerate(results) if kind == "ok"]
        self.assertEqual(len(winners), 1)
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {RegistryConflict})
        index, updated = winners[0]
        self.assertEqual((updated.revision, updated.error_code), (2, f"WRITER_{index}"))
        self.assertEqual(self.registry.get(SNAPSHOT), updated)
        self.assertEqual(files(self.directory / "records"), [f"{SNAPSHOT}.json"])


if __name__ == "__main__":
    unittest.main()
