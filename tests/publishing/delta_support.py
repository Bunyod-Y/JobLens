"""A SQLite stand-in for the tables of setup script 19, and the publisher harness over it.

SQLite runs the real statement texts and enforces the real constraints, so conditions,
columns and lost answers are exercised. It proves nothing about Delta conflict handling.
"""
from base64 import b64decode
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path, PurePosixPath
import re
import sqlite3
import tempfile
import threading
from types import SimpleNamespace

from data_platform.publishing.authorization import Channel
from data_platform.publishing.delta_adapters import DeltaSnapshotStorage, open_delta_control
from data_platform.publishing.storage import storage_key
from data_platform.shared.sql_utils import split_statements
from tests.orchestration.support import FakeSpark
from tests.publishing import support

SCRIPT = Path(__file__).resolve().parents[2] / "data_platform" / "setup" / "19_publication_test.sql"
OBJECTS, REGISTRY, GUARD = (f"metadata_{name}" for name in (
    "publication_objects", "publication_registry", "publisher_guard"))


class DeltaError(Exception):
    def __init__(self, condition=None):
        super().__init__("secret statement parameter")
        self.condition = condition

    def getCondition(self):
        return self.condition


def rlike(pattern, value):
    """RLIKE under Java's rules: "$" also matches before one final line terminator of any kind."""
    if pattern.endswith("$"):
        pattern = pattern[:-1] + "(?=(?:\r\n|[\n\r\x85\u2028\u2029])?\\Z)"
    return value is not None and re.search(pattern, value) is not None


class FakeDelta(FakeSpark):
    """Only the tables of script 19. ``plan`` maps the number of a write to a fault:
    "conflict" refuses it, "before" loses it, "after" applies it and loses the answer."""

    def __init__(self):
        self.lock = threading.RLock()
        self.db = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        for name in ("timestamp_micros", "unix_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.db.create_function("unbase64", 1, b64decode)
        self.db.create_function("sha2", 2, lambda data, bits: sha256(data).hexdigest())
        self.db.create_function("regexp", 2, rlike)
        self.tables, self.statements, self.before = {}, [], None
        self.isolation = {}
        self.plan, self.count = {}, 0
        for statement in split_statements(SCRIPT.read_text(encoding="utf-8")):
            self.setup(statement)

    def sql(self, text, args=None):
        if text.startswith("DESCRIBE DETAIL "):
            name = text.split("joblens.test.")[1]
            if name not in self.tables:
                raise DeltaError("TABLE_OR_VIEW_NOT_FOUND")
            row = {"format": "delta", "properties": {"delta.isolationLevel": self.isolation.get(name, "Serializable")}}
            return type("Result", (), {"collect": staticmethod(lambda: [row])})
        if text.startswith("SELECT"):
            return super().sql(text, args)
        self.count += 1
        fault = self.plan.get(self.count)
        if fault == "conflict":
            raise DeltaError("DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES")
        if fault == "before":
            raise DeltaError()
        result = super().sql(text, args)
        if fault == "after":
            raise DeltaError()
        return result


class StoredPath:
    """What the publisher tests need of a path, over the rows of one table: list, look at,
    damage or remove one stored object, or damage one registry record."""

    def __init__(self, spark, key=""):
        self.spark, self.key = spark, key

    def __truediv__(self, part):
        return type(self)(self.spark, f"{self.key}/{part}".lstrip("/"))

    def _row(self):
        rows = self.spark.run(f"SELECT content, version FROM {OBJECTS} WHERE object_key = :key", key=self.key)
        return rows[0] if rows else None

    def rglob(self, pattern):
        assert pattern == "*"
        return [type(self)(self.spark, row[0]) for row in self.spark.run(f"SELECT object_key FROM {OBJECTS}")
                if row[0].startswith(self.key)]

    def __lt__(self, other):
        return self.key < other.key

    def relative_to(self, root):
        return PurePosixPath(self.key).relative_to(root.key)

    @property
    def name(self):
        return PurePosixPath(self.key).name

    def exists(self):
        return self._row() is not None

    is_file = exists

    def read_bytes(self):
        return bytes(self._row()["content"])

    def stat(self):
        """Every write has a new version, so it stands for the modification time."""
        return SimpleNamespace(st_mtime_ns=self._row()["version"])

    def write_bytes(self, data):
        self.spark.run(f"DELETE FROM {OBJECTS} WHERE object_key = :key", key=self.key)
        self.spark.run(f"INSERT INTO {OBJECTS} VALUES (:key, :data, :size, :sha, 'x', :token, 0, 0)", key=self.key,
                       data=data, size=len(data), sha=sha256(data).hexdigest(),
                       token=sha256(b"outside" + data).hexdigest()[:32])

    def unlink(self):
        assert self.exists()
        self.spark.run(f"DELETE FROM {OBJECTS} WHERE object_key = :key", key=self.key)


class RecordPath(StoredPath):
    @property
    def stem(self):
        return PurePosixPath(self.key).stem

    def glob(self, pattern):
        assert (self.key, pattern) == ("records", "*.json")
        return [self / f"{row[0]}.json" for row in self.spark.run(f"SELECT snapshot_id FROM {REGISTRY}")]

    def read_bytes(self):
        return self.spark.run(f"SELECT record_json FROM {REGISTRY} WHERE snapshot_id = :id",
                              id=self.stem)[0][0].encode()

    def write_bytes(self, data):
        assert PurePosixPath(self.key).parts[0] == "records"
        self.spark.run(f"UPDATE {REGISTRY} SET record_json = :body WHERE snapshot_id = :id",
                       body=data.decode(), id=self.stem)


class SettledStorage(DeltaSnapshotStorage):
    """The shared scenarios assume that a failed write is dead. The adapter does not promise
    that; test_delta_adapters.py covers the difference."""

    @property
    def capabilities(self):
        return replace(super().capabilities, settled_writes=True)


class DeltaHarness(support.Harness):
    """The harness of the publisher tests over the Delta adapters."""

    def __init__(self, test, *snapshots, sources=("test_publisher",), channel=Channel.TEST,
                 app_settings=None, storage_plan=None, ttl=None, settled=True):
        self.clock = support.FixedClock()
        self.gold = support.FakeGold(*(snapshots or (support.make_gold(),)))
        self.authority = support.FakeAuthority(sources)
        self.spark = FakeDelta()
        self.local, self.registry, self.guard = open_delta_control(self.spark, self.clock)
        if settled:
            self.local = SettledStorage(self.spark, self.clock)
        self.storage = support.FaultyStorage(self.local, storage_plan)
        self.site, self.control = StoredPath(self.spark), RecordPath(self.spark)
        temp = tempfile.TemporaryDirectory()  # for tests that add a second, local control plane
        test.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.settings = app_settings or support.settings()
        self.channel, self.ttl = channel, ttl
        self.publisher = self.new_publisher()

    def path(self, public_path):
        return StoredPath(self.spark, storage_key(public_path))

    def pointer(self):
        path = self.path("/data/current.json")
        return json.loads(path.read_bytes()) if path.exists() else None

    def files(self):
        return {"/" + row[0]: bytes(row[1]) for row in self.spark.run(
            f"SELECT object_key, content FROM {OBJECTS} ORDER BY object_key")}
