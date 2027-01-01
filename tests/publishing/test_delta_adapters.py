"""The Delta adapters themselves: setup script, refusals, conflicts, lost answers and a kill
at every statement. A local stand-in runs the SQL; real Delta conflicts are not proven here."""
from dataclasses import replace
from datetime import timedelta
import hashlib
import logging.config
import re
import sqlite3
import sys
import threading
import traceback
import unittest
from unittest import mock

from data_platform.config import settings as repository_settings
from data_platform.gold import inputs
from data_platform.publishing import delta_adapters as da
from data_platform.publishing.authorization import Channel, environment_problems
from data_platform.publishing.errors import (
    ObjectExists, ObjectNotFound, OwnershipLost, PreconditionFailed, PublicationBlocked, PublisherBusy,
    RegistryConflict, StorageError, UnsettledWrite, UnsupportedCapability)
from data_platform.publishing.guard import TERMINATION_CONFIRMED
from data_platform.publishing.registry import PUBLISHED, REVOKED, SUPERSEDED
from data_platform.publishing.storage import POINTER_CACHE, immutable_cache
from data_platform.shared.sql_utils import split_statements
from tests.publishing import support
from tests.publishing.delta_support import GUARD, OBJECTS, REGISTRY, SCRIPT, DeltaError, DeltaHarness, FakeDelta
from tests.publishing.support import RUN_A, RUN_B
from tests.publishing.test_storage_guard_registry import INVALID_IDS, UNSAFE_KEYS, race, record, sid

KEY = "data/current.json"
JOBS = "data/v/gold_one/jobs.json"
A, B = (f"gold_{run.replace('-', '')}" for run in (RUN_A, RUN_B))


def context_loggers(test):
    """The two PySpark loggers, enabled for the test and put back afterwards."""
    try:
        from pyspark.logger import PySparkLogger
    except ImportError:
        test.skipTest("pyspark is not installed")
    loggers = [PySparkLogger.getLogger(name) for name in ("SQLQueryContextLogger", "DataFrameQueryContextLogger")]
    for logger in loggers:
        test.addCleanup(setattr, logger, "disabled", logger.disabled)
        logger.disabled = False
    return loggers


class Case(unittest.TestCase):
    def setUp(self):
        self.spark, self.clock = FakeDelta(), support.FixedClock()
        self.storage, self.registry, self.guard = da.open_delta_control(self.spark, self.clock)

    def fault(self, kind, write=1):
        self.spark.plan, self.spark.count = {write: kind}, 0

    def create(self, key=JOBS, data=b"{}"):
        return self.storage.create(key, data, cache_control=immutable_cache(60))

    def swap(self, data, expected):
        return self.storage.replace(KEY, data, expected_version=expected, cache_control=POINTER_CACHE)


class SetupScript(Case):
    def test_it_creates_exactly_three_unapplied_serializable_test_tables(self):
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertTrue(text.startswith("-- PROPOSED - NOT APPLIED."))
        statements = [re.sub(r"--[^\n]*", "", part).strip() for part in split_statements(text)]
        created = [part for part in statements if part.startswith("CREATE TABLE IF NOT EXISTS joblens.test.")]
        altered = [part for part in statements if part.startswith("ALTER TABLE joblens.test.")]
        self.assertEqual((len(statements), len(created), len(altered)), (8, 3, 5))
        self.assertEqual(set(self.spark.tables), {OBJECTS, REGISTRY, GUARD})
        for part in created:
            self.assertIn("'delta.isolationLevel' = 'Serializable'", part)
        self.assertEqual(self.guard.inspect(), {"resource": "publisher", "generation": 0, "owner": None})

    def test_gold_does_not_pin_the_tables(self):
        self.assertFalse({f"joblens.test.{name}" for name in (OBJECTS, REGISTRY, GUARD)}
                         & set(inputs.dependencies().values()))

    def test_constraints_reject_damaged_rows(self):
        self.create()
        self.registry.create(record())
        bad = {
            OBJECTS: ("object_key = 'data/other.txt'", "object_key = 'data/v/x/Jobs.json'", "byte_count = 3",
                      "content_sha256 = 'x'", "content = x'00'", "version = '1'", "content = NULL"),
            REGISTRY: ("status = 'LIVE'", "channel = 'public'", "revision = 0", "expires_at = published_at",
                       "write_token = 'x'"),
            GUARD: ("resource = 'gold'", "generation = -1", "owner = 'a'", "holder = 'h'", "acquired_at = 1")}
        for table, changes in bad.items():
            for change in changes:
                with self.subTest(table=table, change=change), self.assertRaises(sqlite3.IntegrityError):
                    self.spark.run(f"UPDATE {table} SET {change}")

    def stored(self, key):
        """Whether the table itself accepts the key, without the adapter."""
        try:
            self.spark.run(f"INSERT INTO {OBJECTS} VALUES (:key, x'', 0, :sha, 'x', :token, 0, 0)", key=key,
                           sha=hashlib.sha256(b"").hexdigest(), token="a" * 32)
        except sqlite3.IntegrityError:
            return False
        self.spark.run(f"DELETE FROM {OBJECTS}")
        return True

    def test_the_adapter_and_the_constraint_accept_the_same_keys(self):
        valid = (KEY, JOBS, "data/v/a/manifest.json", f"data/v/{'a' * 64}/jobs.json", "data/v/COM1/jobs.json")
        breaks = ("\n", "\r", "\r\n", "\n\n", "\x0b", "\x0c", "\x85", "\u2028", "\u2029", " ", "\t")
        invalid = [key for key in UNSAFE_KEYS if type(key) is str and key not in valid]
        invalid += ["data/v/-a/jobs.json", "data/v/a/b/c.json", f"data/v/{'a' * 65}/jobs.json", "data/current.jso",
                    "data/current.JSON", "data/currentxjson", "xdata/current.json"]
        invalid += [f"{key}{end}" for key in (KEY, JOBS) for end in breaks]
        invalid += [f"{end}{key}" for key in (KEY, JOBS) for end in breaks]
        invalid += [f"{KEY}\n{KEY}", f"{KEY}\nx.json", "data/v/a\n/jobs.json"]
        for expected, keys in ((True, valid), (False, invalid)):
            for key in keys:
                with self.subTest(key=ascii(key)):
                    self.assertIs(da._KEY.fullmatch(key) is not None, expected)
                    self.assertIs(self.stored(key), expected)


class Opening(Case):
    def test_missing_or_not_serializable_tables_are_refused(self):
        for name in (OBJECTS, REGISTRY, GUARD):
            with self.subTest(missing=name):
                spark = FakeDelta()
                del spark.tables[name]
                with self.assertRaises(StorageError):
                    da.open_delta_control(spark)
            with self.subTest(weak=name):
                spark = FakeDelta()
                spark.isolation[name] = "WriteSerializable"
                with self.assertRaises(StorageError):
                    da.open_delta_control(spark)

    def test_a_production_environment_is_refused_before_any_statement(self):
        from data_platform.shared import metadata_reader
        for copy in (repository_settings, metadata_reader._settings):
            spark = mock.Mock()
            with mock.patch.object(copy, "ENVIRONMENT", "production"), self.assertRaises(StorageError):
                da.open_delta_control(spark)
            spark.sql.assert_not_called()

    def test_an_open_safety_switch_stops_a_publication_but_never_a_takedown(self):
        for name in ("ALLOW_PUBLICATION", "ALLOW_EXTERNAL_CALLS", "ALLOW_PUBLIC_METRICS"):
            h = DeltaHarness(self, support.make_gold(RUN_A), support.make_gold(RUN_B), settled=False)
            h.publisher.publish(RUN_A)
            with self.subTest(switch=name), mock.patch.object(repository_settings, name, True):
                control = da.open_delta_control(h.spark, h.clock)
                publisher = h.new_publisher(storage=control.storage, registry=control.registry, guard=control.guard)
                with self.assertRaises(PublicationBlocked):
                    publisher.publish(RUN_B)
                self.assertEqual(publisher.revoke(A, reason="legal takedown").status, REVOKED)
                self.assertEqual(h.files(), {})

    def test_opening_writes_nothing_and_the_test_channel_accepts_the_storage(self):
        self.assertEqual(self.spark.count, 0)
        capabilities = self.storage.capabilities
        self.assertEqual((capabilities.visibility, capabilities.settled_writes, capabilities.purge),
                         ("test", False, False))
        self.assertEqual(list(environment_problems(support.settings(), Channel.TEST, capabilities)), [])
        self.assertTrue(environment_problems(support.settings(), Channel.PUBLIC, capabilities))
        with self.assertRaises(UnsupportedCapability):
            self.storage.purge([KEY])


class Storage(Case):
    def test_objects_are_exact_bytes_with_write_unique_versions(self):
        data = bytes(range(256)) * 3
        first = self.create(data=data)
        self.assertEqual(self.storage.read(JOBS), da.StoredObject(JOBS, data, first))
        self.assertIs(type(self.storage.read(JOBS).data), bytes)
        one = self.swap(b"same", None)
        two = self.swap(b"same", one)
        self.assertNotEqual(one, two)
        with self.assertRaises(PreconditionFailed):  # equal bytes do not bring an old version back
            self.swap(b"late", one)
        row = self.spark.run(f"SELECT * FROM {OBJECTS} WHERE object_key = :key", key=KEY)[0]
        self.assertEqual((row["cache_control"], row["byte_count"], row["updated_at"]),
                         (POINTER_CACHE, 4, 1772334000250000))

    def test_create_is_create_only_and_version_folders_never_change(self):
        version = self.create(data=b"first")
        for operation, failure in (
                (lambda: self.create(data=b"first"), ObjectExists), (lambda: self.create(data=b"other"), ObjectExists),
                (lambda: self.storage.replace(JOBS, b"x", expected_version=version, cache_control="x"), StorageError),
                (lambda: self.storage.replace(JOBS, b"x", expected_version=None, cache_control="x"), StorageError)):
            with self.assertRaises(failure):
                operation()
        self.swap(b"pointer", None)
        with self.assertRaises(PreconditionFailed):
            self.swap(b"again", None)
        self.assertEqual(self.storage.read(JOBS).data, b"first")

    def test_unsafe_keys_and_other_types_never_reach_a_statement(self):
        before = len(self.spark.statements)
        for key in (*UNSAFE_KEYS, None, b"data/current.json", 1):
            if key == "data/v/COM1/jobs.json":
                continue  # a Windows device name: refused as a local file, harmless as a row key
            for operation in (lambda: self.create(key), lambda: self.storage.read(key),
                              lambda: self.storage.replace(key, b"", expected_version=None, cache_control=""),
                              lambda: self.storage.delete(key, expected_version="x")):
                with self.subTest(key=ascii(key)), self.assertRaises(StorageError):
                    operation()
        for data in ("text", bytearray(b"x"), None):
            with self.assertRaises(StorageError):
                self.create(data=data)
        self.assertEqual(len(self.spark.statements), before)

    def test_create_race_has_exactly_one_winner(self):
        results = race(8, lambda index: self.create(data=b"%d" % index))
        self.assertEqual(sorted(kind == "ok" for kind, _ in results), [False] * 7 + [True])
        self.assertEqual({kind for kind, _ in results} - {"ok"}, {ObjectExists})

    def test_a_duplicated_key_is_an_error_not_a_guess(self):
        self.create()
        self.spark.run(f"INSERT INTO {OBJECTS} SELECT * FROM {OBJECTS}")
        with self.assertRaises(StorageError):
            self.storage.read(JOBS)


class Conflicts(Case):
    """Delta refused the statement: it has no effect, so the condition is judged again."""

    def test_a_conflict_is_repeated_while_the_condition_still_holds(self):
        self.fault("conflict")
        version = self.create(KEY, b"1")
        self.fault("conflict")
        version = self.swap(b"2", version)
        self.fault("conflict")
        stored = self.registry.create(record())
        self.fault("conflict")
        stored = self.registry.update(replace(stored, error_code="NOTE"), expected_revision=1)
        self.assertEqual((self.storage.read(KEY).data, self.registry.get(stored.snapshot_id)), (b"2", stored))
        self.fault("conflict")
        self.storage.delete(KEY, expected_version=version)
        with self.assertRaises(ObjectNotFound):
            self.storage.read(KEY)

    def lose_to(self, rival, failure=DeltaError("DELTA_CONCURRENT_APPEND")):
        """`rival` commits right before the first write of the caller. Then Delta refuses that
        write, or runs it (failure None): it finds its condition no longer true."""
        real, done = self.spark.sql, []

        def sql(text, args=None):
            if not text.startswith(("SELECT", "DESCRIBE")) and not done:
                done.append(text)
                rival()
                if failure:
                    raise failure
            return real(text, args)
        return mock.patch.object(self.spark, "sql", sql)

    def test_a_lost_race_is_the_matching_refusal_and_keeps_the_winner(self):
        for failure in (DeltaError("DELTA_CONCURRENT_APPEND.WITHOUT_HINT"), None):
            with self.subTest(refused=failure is not None):
                self.setUp()
                other = da.open_delta_control(self.spark, self.clock)

                def lost(rival, refusal, operation):
                    with self.lose_to(rival, failure), self.assertRaises(refusal) as caught:
                        operation()
                    return str(caught.exception)

                lost(lambda: other.storage.create(JOBS, b"theirs", cache_control="x"), ObjectExists,
                     lambda: self.create(data=b"ours"))
                self.assertEqual(self.storage.read(JOBS).data, b"theirs")
                version = self.swap(b"1", None)
                lost(lambda: other.storage.replace(KEY, b"theirs", expected_version=version, cache_control="x"),
                     PreconditionFailed, lambda: self.swap(b"ours", version))
                version = self.storage.read(KEY).version
                lost(lambda: other.storage.replace(KEY, b"newer", expected_version=version, cache_control="x"),
                     PreconditionFailed, lambda: self.storage.delete(KEY, expected_version=version))
                self.assertEqual(self.storage.read(KEY).data, b"newer")
                lost(lambda: other.registry.create(record(record_count=1)), RegistryConflict,
                     lambda: self.registry.create(record()))
                stored = self.registry.get(record().snapshot_id)
                self.assertEqual(stored.record_count, 1)
                lost(lambda: other.registry.update(replace(stored, error_code="THEIRS"), expected_revision=1),
                     RegistryConflict, lambda: self.registry.update(replace(stored, error_code="OURS"),
                                                                    expected_revision=1))
                self.assertEqual(self.registry.get(stored.snapshot_id).error_code, "THEIRS")
                self.assertIn("theirs", lost(lambda: other.guard.acquire("theirs"), PublisherBusy,
                                             lambda: self.guard.acquire("ours")))
                self.assertEqual(self.guard.inspect()["owner"]["holder"], "theirs")

    def test_a_release_never_frees_a_later_owner(self):
        claim, other = self.guard.acquire("ours"), da.open_delta_control(self.spark, self.clock)

        def rival():
            other.guard.force_release(generation=claim.generation, token=claim.token, holder=claim.holder,
                                      confirmation=TERMINATION_CONFIRMED)
            other.guard.acquire("theirs")
        with self.lose_to(rival, None):
            self.guard.release(claim)
        self.assertEqual(self.guard.inspect()["owner"]["holder"], "theirs")

    def test_two_deletes_of_one_version(self):
        version = self.create()
        other = da.open_delta_control(self.spark, self.clock)
        with self.lose_to(lambda: other.storage.delete(JOBS, expected_version=version)), \
                self.assertRaises(ObjectNotFound):
            self.storage.delete(JOBS, expected_version=version)

    def test_endless_conflicts_stop(self):
        self.spark.plan = {number: "conflict" for number in range(1, 99)}
        for operation in (self.create, lambda: self.registry.create(record())):
            self.spark.count = 0
            with self.assertRaises(StorageError):
                operation()
            self.assertEqual(self.spark.count, da.ATTEMPTS)
        self.spark.count = 0
        with self.assertRaises(PublisherBusy):
            self.guard.acquire("publish")
        self.assertEqual(self.spark.count, 1)  # a publisher never waits for the guard

    def test_conflict_allowlist(self):
        self.assertCountEqual(da.CONFLICT_TYPES, [
            "ConcurrentWriteException", "ConcurrentAppendException",
            "ConcurrentDeleteReadException", "ConcurrentDeleteDeleteException",
        ])
        self.assertSetEqual(da.CONFLICTS, {
            "DELTA_CONCURRENT_WRITE",
            "DELTA_CONCURRENT_APPEND",
            "DELTA_CONCURRENT_APPEND.ALLOTTED_TIME_EXCEEDED",
            "DELTA_CONCURRENT_APPEND.CHANGE_TYPE_COLUMN",
            "DELTA_CONCURRENT_APPEND.METADATA_CHANGE",
            "DELTA_CONCURRENT_APPEND.PARTITIONED_TABLE_WITHOUT_MERGE_SOURCE",
            "DELTA_CONCURRENT_APPEND.PREDICATES_NEED_REWRITE",
            "DELTA_CONCURRENT_APPEND.PROTOCOL_CHANGE",
            "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES",
            "DELTA_CONCURRENT_APPEND.WHOLE_TABLE_READ",
            "DELTA_CONCURRENT_APPEND.WHOLE_TABLE_REPLACE",
            "DELTA_CONCURRENT_APPEND.WITHOUT_HINT",
            "DELTA_CONCURRENT_APPEND.WITH_PARTITION_HINT",
            "DELTA_CONCURRENT_DELETE_READ",
            "DELTA_CONCURRENT_DELETE_READ.ALLOTTED_TIME_EXCEEDED",
            "DELTA_CONCURRENT_DELETE_READ.CHANGE_TYPE_COLUMN",
            "DELTA_CONCURRENT_DELETE_READ.EMPTY_READ_PREDICATES",
            "DELTA_CONCURRENT_DELETE_READ.METADATA_CHANGE",
            "DELTA_CONCURRENT_DELETE_READ.PARTITIONED_TABLE_WITHOUT_MERGE_SOURCE",
            "DELTA_CONCURRENT_DELETE_READ.PREDICATES_NEED_REWRITE",
            "DELTA_CONCURRENT_DELETE_READ.PROTOCOL_CHANGE",
            "DELTA_CONCURRENT_DELETE_READ.ROW_LEVEL_CHANGES",
            "DELTA_CONCURRENT_DELETE_READ.WHOLE_TABLE_READ",
            "DELTA_CONCURRENT_DELETE_READ.WHOLE_TABLE_REPLACE",
            "DELTA_CONCURRENT_DELETE_READ.WITHOUT_HINT",
            "DELTA_CONCURRENT_DELETE_READ.WITH_PARTITION_HINT",
            "DELTA_CONCURRENT_DELETE_DELETE",
            "DELTA_CONCURRENT_DELETE_DELETE.ALLOTTED_TIME_EXCEEDED",
            "DELTA_CONCURRENT_DELETE_DELETE.CHANGE_TYPE_COLUMN",
            "DELTA_CONCURRENT_DELETE_DELETE.EMPTY_READ_PREDICATES",
            "DELTA_CONCURRENT_DELETE_DELETE.METADATA_CHANGE",
            "DELTA_CONCURRENT_DELETE_DELETE.PARTITIONED_TABLE_WITHOUT_MERGE_SOURCE",
            "DELTA_CONCURRENT_DELETE_DELETE.PREDICATES_NEED_REWRITE",
            "DELTA_CONCURRENT_DELETE_DELETE.PROTOCOL_CHANGE",
            "DELTA_CONCURRENT_DELETE_DELETE.ROW_LEVEL_CHANGES",
            "DELTA_CONCURRENT_DELETE_DELETE.WHOLE_TABLE_READ",
            "DELTA_CONCURRENT_DELETE_DELETE.WHOLE_TABLE_REPLACE",
            "DELTA_CONCURRENT_DELETE_DELETE.WITHOUT_HINT",
            "DELTA_CONCURRENT_DELETE_DELETE.WITH_PARTITION_HINT",
        })

    def test_only_exact_conflict_conditions_count(self):
        for condition in ("DELTA_CONCURRENT", "DELTA_CONCURRENT_APPEND_X", "DELTA_CONCURRENT_APPEND.OTHER",
                          "DELTA_CONCURRENT_APPEND.EMPTY_READ_PREDICATES", "DELTA_CONCURRENT_WRITE.WITHOUT_HINT",
                          "DELTA_CONCURRENT_TRANSACTION", "DELTA_METADATA_CHANGED",
                          "delta_concurrent_append", "", None, 5):
            spark = mock.Mock()
            spark.sql.side_effect = type("E", (Exception,), {"getCondition": lambda self: condition})()
            self.storage._spark = spark
            with self.subTest(condition=condition), self.assertRaises(StorageError):
                self.storage._write("UPDATE")


    def typed(self, name, condition=None, message="[DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES] secret parameter"):
        """An exception as Databricks Connect builds it: the right class, but no condition name."""
        try:
            from delta import exceptions
        except ImportError:
            self.skipTest("the delta package is not installed")
        error = type(name, (getattr(exceptions, name),), {"getCondition": lambda self: condition})
        return error(message)

    def test_a_typed_conflict_without_a_name_is_a_conflict(self):
        for name in da.CONFLICT_TYPES:
            with self.subTest(name=name):
                self.setUp()
                other = da.open_delta_control(self.spark, self.clock)
                with self.lose_to(lambda: other.storage.create(JOBS, b"theirs", cache_control="x"), self.typed(name)), \
                        self.assertRaises(ObjectExists):
                    self.create()
                with self.lose_to(lambda: other.guard.acquire("theirs"), self.typed(name)), self.assertRaises(PublisherBusy):
                    self.guard.acquire("ours")
                self.assertEqual((self.storage.open_writes, self.guard.open_writes), (0, 0))
                self.assertEqual((self.storage.unresolved_writes(), self.guard.unresolved_writes()), ((), ()))
                # Without a winner the write is repeated.
                with self.lose_to(lambda: None, self.typed(name)):
                    self.registry.create(record())

    def test_other_typed_failures_and_a_name_that_contradicts_the_class_stay_unknown(self):
        cases = [(name, None) for name in ("DeltaConcurrentModificationException", "MetadataChangedException",
                                           "ProtocolChangedException", "ConcurrentTransactionException")]
        cases += [("ConcurrentAppendException", name) for name in ("DELTA_NEW", "", "DELTA_CONCURRENT_APPEND.NEW")]
        for name, condition in cases:
            with self.subTest(name=name, condition=condition):
                self.setUp()
                with self.lose_to(lambda: None, self.typed(name, condition)), self.assertRaises(StorageError) as caught:
                    self.create()
                self.assertEqual(len(self.storage.unresolved_writes()), 1)
                self.assertNotIn("secret", str(caught.exception) + caught.exception.detail)
                self.assertIn(condition or name, caught.exception.detail)

    def test_a_failure_carries_the_name_or_the_class_but_never_the_message(self):
        for error, detail in ((DeltaError("INSUFFICIENT_PERMISSIONS"), "INSUFFICIENT_PERMISSIONS"),
                              (DeltaError(), "tests.publishing.delta_support.DeltaError")):
            for part in (self.storage, self.registry, self.guard):
                part._spark = mock.Mock(**{"sql.side_effect": error})
                for operation in (part._query, part._write):
                    with self.assertRaises(Exception) as caught:
                        operation("SELECT")
                    self.assertEqual(caught.exception.detail, detail)

    def test_without_the_delta_package_nothing_is_guessed(self):
        error = self.typed("ConcurrentAppendException")
        with mock.patch.dict(sys.modules, {"delta": None}):
            self.assertIsNone(da._refusal(error))
        with mock.patch.dict(sys.modules, {"delta": mock.Mock(exceptions=object())}):
            self.assertIsNone(da._refusal(error))
        self.assertIsNotNone(da._refusal(error))

    def test_a_conflict_named_only_in_the_message_stays_unknown(self):
        """Local PySpark raises a Java error like this one. The adapter never parses text."""
        class JavaError(Exception):
            pass
        for failure in (JavaError("[DELTA_CONCURRENT_APPEND.WITHOUT_HINT] Transaction conflict detected"),
                        type("Broken", (Exception,), {"getCondition": "DELTA_CONCURRENT_APPEND"})()):
            with mock.patch.object(self.spark, "sql", side_effect=failure), self.assertRaises(StorageError) as caught:
                self.storage._write("UPDATE x")
            self.assertNotIn("DELTA", str(caught.exception))


class LostAnswers(Case):
    """Any other failure: the statement may or may not have taken effect. Never repeated."""

    def test_broken_delta_import_preserves_unknown_writes(self):
        original = __import__

        def broken_import(name, *args, **kwargs):
            if name == "delta":
                raise AttributeError("incompatible PySpark")
            return original(name, *args, **kwargs)

        self.fault("before")
        with self.subTest(write="storage"), mock.patch("builtins.__import__", broken_import):
            with self.assertRaises(StorageError):
                self.create()
            self.assertEqual(self.storage.open_writes, 1)
            self.assertEqual(len(self.storage.unresolved_writes()), 1)

        for number in (1, 2, 3, 4, 9):
            with self.subTest(write=number):
                h = DeltaHarness(self, settled=False)
                h.spark.plan = {number: "before"}
                with mock.patch("builtins.__import__", broken_import), self.assertRaises(UnsettledWrite):
                    h.publisher.publish(RUN_A)
                owner = h.guard.inspect()["owner"]
                if number == 1:  # acquisition itself
                    self.assertIsNone(owner)
                else:
                    self.assertEqual(owner["holder"], f"publish:{A}")

    def test_storage_and_registry_writes_fail_once_and_leak_nothing(self):
        version = self.swap(b"1", None)
        stored = self.registry.create(record())
        operations = {
            "create": lambda: self.create(), "replace": lambda: self.swap(b"2", version),
            "delete": lambda: self.storage.delete(KEY, expected_version=version),
            "registry create": lambda: self.registry.create(record(sid(5))),
            "registry update": lambda: self.registry.update(replace(stored, error_code="X"), expected_revision=1)}
        for name, operation in operations.items():
            with self.subTest(operation=name):
                self.fault("before")
                with self.assertRaises(StorageError) as caught:
                    operation()
                self.assertEqual(self.spark.count, 1)
                text = "".join(traceback.format_exception(caught.exception))
                self.assertNotIn("secret", text)  # the driver's message can quote parameters

    def test_a_read_that_fails_is_an_error_and_not_an_absent_object(self):
        self.spark.before = mock.Mock(side_effect=RuntimeError("secret"))
        for operation, failure in (
                (lambda: self.storage.read(KEY), StorageError), (lambda: self.registry.get(sid(1)), RegistryConflict),
                (self.registry.list, RegistryConflict), (self.guard.inspect, StorageError),
                (lambda: self.guard.acquire("publish"), StorageError)):
            with self.assertRaises(failure) as caught:
                operation()
            self.assertNotIn("secret", "".join(traceback.format_exception(caught.exception)))

    def test_guard_resolves_a_lost_answer_by_looking(self):
        self.fault("after")
        claim = self.guard.acquire("publish")
        self.guard.check(claim)
        self.fault("after")
        self.guard.release(claim)
        self.assertEqual(self.guard.inspect(), {"resource": "publisher", "generation": 1, "owner": None})
        self.fault("before")
        with self.assertRaises(StorageError):
            self.guard.acquire("publish")
        self.assertIsNone(self.guard.inspect()["owner"])
        self.fault(None)
        claim = self.guard.acquire("publish")
        self.fault("before")
        with self.assertRaises(StorageError):
            self.guard.release(claim)
        self.guard.check(claim)  # still owned: nobody else may start

    def test_a_lost_acquisition_is_busy_when_someone_else_visibly_owns_the_guard(self):
        other = da.open_delta_control(self.spark, self.clock)
        real, done = self.spark.sql, []

        def sql(text, args=None):
            if text.startswith("UPDATE") and not done:
                done.append(text)
                other.guard.acquire("theirs")
                raise DeltaError()  # unknown, but the generation has moved: it can no longer land
            return real(text, args)
        with mock.patch.object(self.spark, "sql", sql), self.assertRaisesRegex(PublisherBusy, "theirs"):
            self.guard.acquire("ours")

    def test_pyspark_does_not_log_a_failed_statement(self):
        try:
            from pyspark.logger import PySparkLogger
        except ImportError:
            self.skipTest("pyspark is not installed")
        logger = PySparkLogger.getLogger("SQLQueryContextLogger")

        def fail(text, args=None):
            logger.error("secret")
            raise DeltaError()
        with mock.patch.object(self.spark, "sql", fail), mock.patch.object(logger, "handle") as handle:
            for operation in (lambda: self.storage.read(KEY), lambda: self.storage._write("UPDATE x")):
                with self.assertRaises(StorageError):
                    operation()
            handle.assert_not_called()
            logger.error("outside")
            handle.assert_called_once()  # only the adapter's own calls are silent

    def test_overlapping_calls_of_several_threads_stay_silent_until_the_last_one_ends(self):
        """Fixed order: first begins, second begins, first fails, second fails."""
        loggers = context_loggers(self)
        entered = [threading.Event(), threading.Event()]
        leave = [threading.Event(), threading.Event()]
        done, seen = [threading.Event(), threading.Event()], []

        def call(number):
            def sql(text, args=None):
                entered[number].set()
                assert leave[number].wait(20)
                loggers[0].error("secret of %d", number)
                raise DeltaError()
            table = da.open_delta_control(FakeDelta(), self.clock).storage
            with mock.patch.object(table._spark, "sql", sql):
                try:
                    table._write("UPDATE x")
                except StorageError:
                    pass
            done[number].set()

        with mock.patch.object(loggers[0], "handle", side_effect=lambda item: seen.append(item.getMessage())):
            threads = [threading.Thread(target=call, args=(number,)) for number in (0, 1)]
            try:
                threads[0].start()
                self.assertTrue(entered[0].wait(20))
                threads[1].start()
                self.assertTrue(entered[1].wait(20))
                leave[0].set()
                self.assertTrue(done[0].wait(20))
                self.assertEqual([logger.disabled for logger in loggers], [True, True])  # the second still runs
            finally:
                for event in leave:
                    event.set()
                for thread in threads:
                    if thread.ident:
                        thread.join(20)
            self.assertEqual(seen, [])
            self.assertEqual([logger.disabled for logger in loggers], [False, False])
            loggers[0].error("outside")
            self.assertEqual(seen, ["outside"])

    def test_silence_restores_each_original_state_after_nesting_and_failures(self):
        loggers = context_loggers(self)
        for original in ((False, False), (True, False), (False, True), (True, True)):
            for failure in (None, ValueError, Killed):
                with self.subTest(original=original, failure=failure):
                    for logger, disabled in zip(loggers, original):
                        logger.disabled = disabled
                    try:
                        with da._unlogged():
                            try:
                                with da._unlogged():
                                    if failure:
                                        raise failure()
                            finally:
                                self.assertEqual([logger.disabled for logger in loggers], [True, True])
                            if failure:
                                raise failure()
                    except (ValueError, Killed):
                        pass
                    self.assertEqual(tuple(logger.disabled for logger in loggers), original)
                    self.assertEqual(da._silence._active, 0)

    def test_a_failure_while_silencing_changes_nothing_and_does_not_count(self):
        loggers = context_loggers(self)
        with mock.patch.object(da._Silence, "_loggers", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            with da._unlogged():
                self.fail("not reached")
        self.assertEqual((da._silence._active, [logger.disabled for logger in loggers]), (0, [False, False]))
        with da._unlogged():
            self.assertEqual([logger.disabled for logger in loggers], [True, True])
        self.assertEqual([logger.disabled for logger in loggers], [False, False])

    def slow_silence(self):
        """A silence over one logger whose next change of ``disabled`` waits for ``go``."""
        class Slow:
            value, armed = False, False
            waiting, go = threading.Event(), threading.Event()

            @property
            def disabled(self):
                return self.value

            @disabled.setter
            def disabled(self, value):
                if Slow.armed:
                    Slow.armed = False
                    Slow.waiting.set()
                    assert Slow.go.wait(20)
                self.value = value
        logger, silence = Slow(), da._Silence()
        silence._loggers = lambda: [logger]
        return Slow, logger, silence

    def overtake(self, slow, first, second):
        """Start `second` while `first` is in the middle of its change. It has to wait."""
        slow.armed, ended = True, threading.Event()
        threads = [threading.Thread(target=first), threading.Thread(target=lambda: (second(), ended.set()))]
        try:
            threads[0].start()
            self.assertTrue(slow.waiting.wait(20))
            threads[1].start()
            self.assertFalse(ended.wait(0.3), "a second thread got into the critical section")
        finally:
            slow.go.set()
            for thread in threads:
                if thread.ident:
                    thread.join(20)
        self.assertTrue(ended.is_set())

    def test_a_beginning_context_is_never_overtaken(self):
        slow, logger, silence = self.slow_silence()
        self.overtake(slow, silence.begin, silence.begin)
        self.assertEqual((logger.disabled, silence._active), (True, 2))
        silence.end()
        self.assertTrue(logger.disabled)
        silence.end()
        self.assertEqual((logger.disabled, silence._active), (False, 0))

    def test_a_restoring_context_never_enables_a_logger_for_a_new_one(self):
        slow, logger, silence = self.slow_silence()
        silence.begin()
        self.overtake(slow, silence.end, silence.begin)
        self.assertEqual((logger.disabled, silence._active), (True, 1))
        silence.end()
        self.assertEqual((logger.disabled, silence._active), (False, 0))

    def test_loggers_enabled_by_other_code_are_silenced_by_the_next_context(self):
        loggers = context_loggers(self)
        with da._unlogged():
            logging.config.dictConfig({"version": 1, "disable_existing_loggers": False})
            self.assertEqual([logger.disabled for logger in loggers], [False, False])
            with da._unlogged():
                self.assertEqual([logger.disabled for logger in loggers], [True, True])
        self.assertEqual([logger.disabled for logger in loggers], [False, False])

    def test_many_threads_always_end_with_the_original_state(self):
        loggers, loud = context_loggers(self), []
        self.addCleanup(sys.setswitchinterval, sys.getswitchinterval())
        sys.setswitchinterval(1e-6)  # switch threads inside the critical sections too

        def work(index):
            for _ in range(200):
                try:
                    with da._unlogged():
                        loud.extend(1 for logger in loggers if not logger.disabled)
                        if index % 2:
                            raise ValueError()
                except ValueError:
                    pass
        race(8, work)
        self.assertEqual((loud, da._silence._active), ([], 0))
        self.assertEqual([logger.disabled for logger in loggers], [False, False])

    def test_a_denied_live_snapshot_is_withdrawn_although_the_registry_cannot_be_listed(self):
        h = DeltaHarness(self, support.make_gold(RUN_A), support.make_gold(RUN_B), settled=False)
        h.publisher.publish(RUN_A)
        h.clock.advance(minutes=5)
        h.publisher.publish(RUN_B)
        h.authority.revoke("test_publisher", "PUBLIC_LISTINGS")
        real, seen = h.spark.sql, []

        def sql(text, args=None):
            if "WHERE 1 = 1" in text:
                seen.append(text)
                if len(seen) == 2:  # after the reconciliation, in the sweep
                    raise DeltaError()
            return real(text, args)
        with mock.patch.object(h.spark, "sql", sql), self.assertRaises(RegistryConflict):
            h.publisher.enforce()
        self.assertIsNone(h.pointer())
        self.assertEqual(h.record(B).status, REVOKED)
        h.publisher.enforce()
        self.assertEqual((h.record(A).status, h.files()), (REVOKED, {}))

    def test_an_unknown_change_of_a_live_pointer_keeps_the_guard(self):
        for name, (live, operation) in KilledPublisher.OPERATIONS.items():
            if not live:
                continue
            clean = KilledPublisher.world(self, live)
            clean.spark.statements.clear()
            operation(clean)
            writes = [text for text in clean.spark.statements if not text.startswith("SELECT")]
            pointer = [number for number, text in enumerate(writes, 1)
                       if OBJECTS in text and text.startswith("UPDATE")] or [
                next(number for number, text in enumerate(writes, 1) if text.startswith("DELETE"))]
            for fault in ("before", "after"):
                h = KilledPublisher.world(self, live)
                h.spark.plan = {pointer[0]: fault}
                with self.subTest(operation=name, fault=fault):
                    if fault == "after":  # it landed, and the publisher sees that
                        operation(h)
                        self.assertEqual(h.files(), clean.files())
                    else:
                        with self.assertRaises(UnsettledWrite):
                            operation(h)
                        self.assertIsNotNone(h.guard.inspect()["owner"])

    def test_an_unknown_pointer_or_artifact_write_keeps_the_guard(self):
        clean = DeltaHarness(self, settled=False)
        clean.publisher.publish(RUN_A)
        texts = [text for text in clean.spark.statements if not text.startswith("SELECT")]
        for number, text in enumerate(texts, 1):
            if OBJECTS not in text:
                continue
            h = DeltaHarness(self, settled=False)
            h.spark.plan = {number: "before"}
            with self.subTest(statement=number), self.assertRaises(UnsettledWrite):
                h.publisher.publish(RUN_A)
            owner = h.guard.inspect()
            self.assertEqual(owner["owner"]["holder"], f"publish:{A}")
            with self.assertRaises(PublisherBusy):
                h.publisher.enforce()
            h.guard.force_release(generation=owner["generation"], token=owner["owner"]["token"],
                                  holder=owner["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)
            self.assertEqual(h.publisher.publish(RUN_A).status, PUBLISHED)
            landed = DeltaHarness(self, settled=False)
            landed.spark.plan = {number: "after"}
            self.assertEqual(landed.publisher.publish(RUN_A).status, PUBLISHED)  # seen on readback
            self.assertEqual(landed.files(), clean.files())


class Registry(Case):
    def test_damaged_rows_are_refused_as_corrupt(self):
        stored = self.registry.create(record())
        good = self.spark.run(f"SELECT * FROM {REGISTRY}")[0]
        body = good["record_json"]
        damage = {"not json": ("record_json", "{"), "empty": ("record_json", ""),
                  "another id inside": ("record_json", body.replace(stored.snapshot_id, sid(9))),
                  "status inside": ("record_json", body.replace('"status":"VALIDATING"', '"status":"PUBLISHED"')),
                  "unknown field": ("record_json", body[:-1] + ',"zz":1}'), "status column": ("status", "PUBLISHED"),
                  "revision column": ("revision", 7), "expiry column": ("expires_at", good["expires_at"] + 1),
                  "run column": ("run_id", "other")}
        for label, (column, value) in damage.items():
            self.spark.run(f"UPDATE {REGISTRY} SET {column} = :value", value=value)
            for operation in (lambda: self.registry.get(stored.snapshot_id), self.registry.list,
                              lambda: self.registry.update(stored, expected_revision=1)):
                with self.subTest(damage=label), self.assertRaises(RegistryConflict):
                    operation()
            self.spark.run(f"UPDATE {REGISTRY} SET {column} = :value", value=good[column])
        self.assertEqual(self.registry.list(), (stored,))

    def test_invalid_ids_never_reach_a_statement(self):
        before = len(self.spark.statements)
        for bad in INVALID_IDS:
            if type(bad) is str and bad.isalnum() and bad.isascii() and len(bad) <= 64:
                continue  # Windows device names: refused as local files, harmless as row keys
            for operation in (lambda: self.registry.get(bad), lambda: self.registry.create(record(bad)),
                              lambda: self.registry.update(record(bad), expected_revision=1)):
                with self.subTest(snapshot_id=ascii(bad)), self.assertRaises(RegistryConflict):
                    operation()
        self.assertEqual(len(self.spark.statements), before)

    def test_list_is_sorted_and_an_unstorable_value_writes_nothing(self):
        for name in ("b", "B", "a-1", "a"):
            self.registry.create(record(name))
        self.assertEqual([item.snapshot_id for item in self.registry.list()], ["B", "a", "a-1", "b"])
        count = self.spark.count
        with self.assertRaises(RegistryConflict):
            self.registry.create(record("c", total_bytes=1.5))
        with self.assertRaises(RegistryConflict):
            self.registry.create(record("c", expires_at="tomorrow"))
        self.assertEqual(self.spark.count, count)


class Guard(Case):
    def test_missing_doubled_or_damaged_state_fails_closed_and_is_never_recreated(self):
        damage = (f"DELETE FROM {GUARD}", f"INSERT INTO {GUARD} SELECT * FROM {GUARD}")
        for text in damage:
            spark = FakeDelta()
            guard = da.DeltaPublisherGuard(spark, self.clock)
            spark.run(text)
            for operation in (guard.inspect, lambda: guard.acquire("publish")):
                with self.subTest(damage=text), self.assertRaises(OwnershipLost):
                    operation()
            self.assertEqual(spark.count, 0)

    def test_it_is_not_the_gold_guard(self):
        claim = self.guard.acquire("publish")
        self.assertTrue(all("gold_writer_guard" not in text for text in self.spark.statements))
        self.guard.release(claim)


class Killed(BaseException):
    """The process is gone: this statement and every later one never return."""


class KilledPublisher(unittest.TestCase):
    """The connection dies before or right after each statement of each operation."""

    OPERATIONS = {
        "first publication": (0, lambda h: h.publisher.publish(RUN_A)),
        "next publication": (1, lambda h: h.publisher.publish(RUN_B)),
        "rollback": (2, lambda h: h.publisher.rollback(A, reason="bad build")),
        "revocation of the live snapshot": (2, lambda h: h.publisher.revoke(B, reason="legal takedown"))}
    STATUS = {"first publication": {A: PUBLISHED}, "next publication": {A: SUPERSEDED, B: PUBLISHED},
              "rollback": {A: PUBLISHED, B: SUPERSEDED},
              "revocation of the live snapshot": {A: SUPERSEDED, B: REVOKED}}

    def world(self, live):
        h = DeltaHarness(self, support.make_gold(RUN_A), support.make_gold(RUN_B), settled=False)
        for run in (RUN_A, RUN_B)[:live]:
            h.publisher.publish(run)
            h.clock.advance(minutes=5)
        h.spark.count = 0
        return h

    def kill(self, h, number, after):
        real, dead = h.spark.sql, []

        def sql(text, args=None):
            write = not text.startswith(("SELECT", "DESCRIBE"))
            if dead:
                raise Killed()
            if write and h.spark.count + 1 == number:
                dead.append(True)
                if after:
                    real(text, args)
                raise Killed()
            return real(text, args)
        return mock.patch.object(h.spark, "sql", sql)

    def test_an_interruption_during_a_write_keeps_the_guard_and_is_counted(self):
        for settled in (False, True):
            h = DeltaHarness(self, support.make_gold(RUN_A), settled=settled)
            real = h.spark.sql

            def sql(text, args=None):
                if text.startswith("INSERT") and "publication_registry" in text:
                    raise KeyboardInterrupt()
                return real(text, args)
            with mock.patch.object(h.spark, "sql", sql), self.assertRaises(KeyboardInterrupt):
                h.publisher.publish(RUN_A)
            # What the storage promises about its own writes says nothing about the registry.
            self.assertIsNotNone(h.guard.inspect()["owner"])
            self.assertEqual((h.local.open_writes, h.registry.open_writes, h.guard.open_writes), (0, 1, 0))

    # Every guarded operation, called directly on the publisher and not through the nightly job.
    DIRECT = {**OPERATIONS,
              "revocation of an old snapshot": (2, lambda h: h.publisher.revoke(A, reason="legal takedown")),
              "enforcement after a denial": (2, lambda h: (h.authority.revoke(
                  "test_publisher", "CDN_DISTRIBUTION"), h.publisher.enforce()))}

    def free(self, h):
        """What an operator does after proving that the old publisher and its statements ended."""
        state = h.guard.inspect()
        h.guard.force_release(generation=state["generation"], token=state["owner"]["token"],
                              holder=state["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)

    def lose(self, h, number, landed=False):
        """Write ``number`` gets no answer. Returns the list that receives it, and in which a
        later identical statement would show up as a second entry."""
        real, lost = h.spark.sql, []

        def sql(text, args=None):
            if not text.startswith(("SELECT", "DESCRIBE")) and h.spark.count + 1 == number and not lost:
                lost.append((text, args))
                h.spark.count += 1
                if landed:
                    real(text, args)
                raise DeltaError()
            lost.extend([(text, args)] if (text, args) in lost else [])
            return real(text, args)
        return mock.patch.object(h.spark, "sql", sql), lost

    def writes(self, live, operation):
        h = self.world(live)
        operation(h)
        return h.spark.count, h

    def test_a_direct_caller_never_gives_up_the_guard_while_a_write_may_still_land(self):
        for name, (live, operation) in self.DIRECT.items():
            total, _ = self.writes(live, operation)
            self.assertGreater(total, 4)
            for number in range(1, total + 1):
                with self.subTest(operation=name, write=number):
                    h = self.world(live)
                    before = h.guard.inspect()["generation"]
                    patch, lost = self.lose(h, number)
                    with patch, self.assertRaises(UnsettledWrite):
                        operation(h)
                    state = h.guard.inspect()
                    self.assertEqual(len(lost), 1)  # never sent a second time
                    if number == 1:  # the acquisition itself: nobody owns the guard yet
                        self.assertEqual((state["owner"], state["generation"], h.spark.count), (None, before, 1))
                        h.spark.sql(*lost[0]).collect()
                        state = h.guard.inspect()
                    self.assertEqual(state["generation"], before + 1)
                    with self.assertRaises(PublisherBusy):  # nobody else may act, and it is not stolen
                        h.new_publisher().reconcile()
                    # The late commit arrives while the guard is still owned.
                    h.spark.sql(*lost[0]).collect() if 1 < number else None
                    if number == total:  # it was the release
                        self.assertIsNone(h.guard.inspect()["owner"])
                    else:
                        self.assertEqual(h.guard.inspect(), state)
                        self.free(h)
                    publisher = h.new_publisher()
                    publisher.reconcile()
                    self.assertIsNone(h.guard.inspect()["owner"])
                    self.assertEqual(sum(item.status == PUBLISHED for item in h.registry.list()),
                                     0 if h.pointer() is None else 1)

    def test_a_write_that_landed_without_an_answer_frees_the_guard_as_before(self):
        for name, (live, operation) in self.DIRECT.items():
            total, clean = self.writes(live, operation)
            for number in range(1, total + 1):
                with self.subTest(operation=name, write=number):
                    h = self.world(live)
                    patch, _ = self.lose(h, number, landed=True)
                    try:
                        with patch:
                            operation(h)
                    except UnsettledWrite:
                        self.fail("the write is visible, so its outcome is known")
                    except StorageError:
                        pass
                    self.assertIsNone(h.guard.inspect()["owner"])
                    h.publisher.reconcile()

    def test_an_operation_that_goes_on_after_a_lost_registry_write_still_keeps_the_guard(self):
        """A revocation passes over a failed reconciliation on purpose, and then succeeds."""
        for revoked, dead in ((A, False), (B, True)):
            with self.subTest(revoked=revoked):
                h = self.world(1)
                with mock.patch.object(h.publisher, "_finalize", side_effect=ZeroDivisionError), \
                        self.assertRaises(ZeroDivisionError):
                    h.publisher.publish(RUN_B)  # live, but the registry does not know it yet
                h.spark.count = 0
                patch, lost = self.lose(h, 2)  # the reconciliation writes the record of B
                if dead:  # the revocation wrote the same record: the lost revision is gone for good
                    with patch:
                        self.assertEqual(h.publisher.revoke(B, reason="legal takedown").status, REVOKED)
                    stored = h.registry.get(B)
                    h.spark.sql(*lost[0]).collect()
                    self.assertEqual((h.registry.get(B), h.guard.inspect()["owner"]), (stored, None))
                    continue
                with patch, self.assertRaises(UnsettledWrite):
                    h.publisher.revoke(A, reason="legal takedown")
                self.assertIn("publication_registry", lost[0][0])
                self.assertEqual(h.registry.get(A).status, REVOKED)  # the withdrawal was not held up
                self.assertEqual(h.guard.inspect()["owner"]["holder"], f"revoke:{A}")
                self.assertEqual(len(h.registry.unresolved_writes()), 1)
                h.spark.sql(*lost[0]).collect()
                self.assertEqual(h.registry.unresolved_writes(), ())
                self.assertIsNotNone(h.guard.inspect()["owner"])  # a late commit releases nothing
                self.free(h)
                h.publisher.reconcile()
                self.assertEqual((h.registry.get(B).status, h.pointer()["snapshot_id"]), (PUBLISHED, B))

    def test_a_lost_delete_of_a_pending_takedown_is_not_repeated(self):
        """The reconciliation continues the takedown, fails, and the operation reaches it again."""
        for name, operation in (("revoke", lambda h: h.publisher.revoke(A, reason="legal takedown")),
                                ("enforce", lambda h: h.publisher.enforce())):
            for number in (2, 3, 4):  # the manifest and the two other files
                with self.subTest(operation=name, write=number):
                    h = self.world(2)
                    if name == "enforce":
                        h.authority.revoke("test_publisher", "CDN_DISTRIBUTION")
                    with mock.patch.object(h.publisher, "_takedown", side_effect=ZeroDivisionError), \
                            self.assertRaises(ZeroDivisionError):
                        h.publisher.revoke(A, reason="legal takedown")
                    h.spark.count = 0
                    patch, lost = self.lose(h, number)
                    with patch, self.assertRaises(UnsettledWrite):
                        operation(h)
                    self.assertTrue(lost[0][0].startswith("DELETE"))
                    self.assertEqual((len(lost), h.guard.inspect()["owner"]["holder"].split(":")[0]), (1, name))
                    if name == "enforce":  # the live snapshot does not wait for the old one
                        self.assertIsNone(h.pointer())
                    if number % 2:
                        h.spark.sql(*lost[0]).collect()  # lands late, or never
                    self.free(h)
                    self.assertEqual(h.publisher.revoke(A, reason="legal takedown").status, REVOKED)
                    self.assertFalse([key for key in h.files() if A in key])
                    self.assertIsNone(h.guard.inspect()["owner"])

    def test_a_refusal_whose_release_was_lost_says_so_and_shows_the_owner(self):
        h = self.world(1)
        h.authority.fail = TimeoutError()
        with self.assertRaises(PublicationBlocked):
            h.publisher.publish(RUN_B)
        total, h = h.spark.count, self.world(1)
        h.authority.fail = TimeoutError()
        patch, lost = self.lose(h, total)
        with patch, self.assertRaises(PublicationBlocked) as caught:
            h.publisher.publish(RUN_B)
        self.assertIn("owner = NULL", lost[0][0])
        self.assertIn("guard was not released", caught.exception.__notes__[0])
        self.assertEqual(h.guard.inspect()["owner"]["holder"], f"publish:{B}")

    def test_a_table_that_cannot_be_read_settles_nothing(self):
        h = self.world(0)
        patch, _ = self.lose(h, 2)
        real = da.DeltaPublicationRegistry._query

        def query(adapter, text, **args):
            if h.registry.open_writes:
                raise RegistryConflict("no answer")
            return real(adapter, text, **args)
        with patch, mock.patch.object(da.DeltaPublicationRegistry, "_query", query), \
                self.assertRaises(UnsettledWrite):
            h.publisher.publish(RUN_A)
        self.assertIsNotNone(h.guard.inspect()["owner"])

    def test_only_writes_without_a_known_outcome_are_counted(self):
        h = self.world(1)
        self.assertEqual([part.open_writes for part in (h.local, h.registry, h.guard)], [0, 0, 0])
        with self.assertRaises(ObjectExists):
            h.local.create(next(iter(h.files()))[1:], b"{}", cache_control="x")
        self.assertEqual(h.local.open_writes, 0)

    def test_every_statement_can_be_the_last_one(self):
        cases = 0
        for name, (live, operation) in self.OPERATIONS.items():
            clean = self.world(live)
            operation(clean)
            total = clean.spark.count
            self.assertGreater(total, 5)
            expected = clean.files(), self.STATUS[name]
            self.assertEqual({item.snapshot_id: item.status for item in clean.registry.list()}, expected[1])
            for number in range(1, total + 1):
                for after in (False, True):
                    cases += 1
                    with self.subTest(operation=name, statement=number, after=after):
                        h = self.world(live)
                        before = h.pointer()
                        with self.kill(h, number, after), self.assertRaises(Killed):
                            operation(h)
                        self.assertIn(h.pointer(), (before, clean.pointer()))  # never anything in between
                        state = h.guard.inspect()
                        if state["owner"]:
                            with self.assertRaises(PublisherBusy):
                                h.publisher.reconcile()
                            h.guard.force_release(generation=state["generation"], token=state["owner"]["token"],
                                                  holder=state["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)
                        h.publisher.reconcile()
                        found = {item.snapshot_id: item.status for item in h.registry.list()}
                        if found != expected[1]:
                            operation(h)  # not decided before the kill: simply run it again
                        self.assertEqual({item.snapshot_id: item.status for item in h.registry.list()}, expected[1])
                        self.assertEqual(h.files(), expected[0])
                        self.assertIsNone(h.guard.inspect()["owner"])
        self.assertGreaterEqual(cases, 70)


class WholePublication(unittest.TestCase):
    def test_private_values_stay_out_of_the_object_table(self):
        h = DeltaHarness(self, settled=False)
        h.publisher.publish(RUN_A)
        stored = b"".join(h.files().values())
        self.assertNotIn(b"synthetic-fixture-evidence", stored)
        self.assertNotIn(RUN_A.encode(), stored)
        self.assertIn("synthetic-fixture-evidence", h.spark.run(f"SELECT record_json FROM {REGISTRY}")[0][0])

    def test_a_failed_next_publication_leaves_the_previous_snapshot_live(self):
        h = DeltaHarness(self, support.make_gold(RUN_A), support.make_gold(RUN_B), settled=False,
                         ttl=timedelta(hours=30))
        h.publisher.publish(RUN_A)
        live = h.pointer()
        h.clock.advance(hours=24)
        h.gold.ready[RUN_B] = False
        with self.assertRaises(Exception):
            h.publisher.publish(RUN_B)
        self.assertEqual(h.pointer(), live)
        self.assertEqual((h.record(A).status, h.registry.get(B)), (PUBLISHED, None))
        self.assertIsNone(h.guard.inspect()["owner"])


if __name__ == "__main__":
    unittest.main()
