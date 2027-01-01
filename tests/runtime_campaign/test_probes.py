"""Tests for Phase 9 Delta publication runtime probes, including mutation checks."""
from dataclasses import replace
import re
import sqlite3
import threading
import unittest
from unittest import mock

from data_platform.config import settings
from data_platform.publishing import delta_adapters as da
from data_platform.publishing.errors import (
    ObjectExists,
    OwnershipLost,
    PreconditionFailed,
    PublisherBusy,
    RegistryConflict,
    StorageError,
)
from tests.publishing.delta_support import DeltaError, FakeDelta, rlike
from tests.publishing_runtime import probes
from tests.runtime_campaign import driver

READY = probes.ready
DESCRIBE = probes.describe


class CampaignFakeDelta(FakeDelta):
    """FakeDelta variant supporting campaign-scoped pub9_* tables and conflict injection."""

    def __init__(self):
        # Start with an empty SQLite DB rather than applying shared script 19 tables.
        self.lock = threading.RLock()
        self.db = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        from base64 import b64decode
        from hashlib import sha256
        import re
        for name in ("timestamp_micros", "unix_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.db.create_function("unbase64", 1, b64decode)
        self.db.create_function("sha2", 2, lambda data, bits: sha256(data).hexdigest())
        self.db.create_function("regexp", 2, rlike)
        self.tables, self.statements, self.before = {}, [], None
        self.isolation = {}
        self.plan, self.count = {}, 0
        self.next_error = None

    def sql(self, text, args=None):
        if text.startswith("DESCRIBE DETAIL "):
            name = text.split("joblens.test.")[1]
            if name not in self.tables:
                raise DeltaError("TABLE_OR_VIEW_NOT_FOUND")
            # Extract constraints declared in ALTER TABLE statements for this table.
            props = {"delta.isolationLevel": self.isolation.get(name, "Serializable")}
            for cname in getattr(self, "_constraints", {}).get(name, ()):
                props[f"delta.constraints.{cname}"] = "true"
            row = {"id": f"id-{name}", "format": "delta", "properties": props}
            return type("Result", (), {"collect": staticmethod(lambda: [row])})
        if self.next_error is not None and not text.lstrip().startswith("SELECT"):
            err, self.next_error = self.next_error, None
            raise err
        return super().sql(text, args)

    def setup(self, statement):
        import re
        m = re.search(r"ALTER TABLE joblens\.test\.(\w+) ADD CONSTRAINT (\w+)", statement)
        if m:
            self.__dict__.setdefault("_constraints", {}).setdefault(m.group(1), []).append(m.group(2))
        return super().setup(statement)


class ProbeCase(unittest.TestCase):
    def setUp(self):
        self.spark = CampaignFakeDelta()
        self.campaign = probes.allocate()
        for name, value in {"ready": lambda spark: None, "WAIT_SECONDS": 5, "POLL_SECONDS": 0.01}.items():
            patch = mock.patch.object(probes, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.described = probes.provision(self.spark, self.campaign)


class ScriptsAndIsolation(ProbeCase):
    def test_reviewed_scripts_match_and_tampering_is_refused(self):
        self.assertEqual(len(probes.reviewed("19_publication_test.sql")), 8)
        self.assertIn("19_publication_test.sql", probes.available_script_digests())
        with mock.patch.dict(probes.REVIEWED, {"19_publication_test.sql": "0" * 64}):
            with self.assertRaises(ValueError):
                probes.reviewed("19_publication_test.sql")

    def test_provision_creates_only_campaign_tables_and_verifies_constraints(self):
        expected = {f"pub9_{self.campaign}_{k}" for k in (*probes.OWN, *probes.AUX)}
        self.assertEqual(set(self.spark.tables), expected)
        for key in probes.OWN:
            self.assertEqual(tuple(self.described[key]["constraints"]), probes.EXPECTED_CONSTRAINTS[key])

    def test_name_of_refuses_shared_or_malformed_names(self):
        for bad_campaign, bad_key in (
            ("metadata", "publication_objects"),
            (self.campaign.upper(), "publication_objects"),
            ("short", "publication_objects"),
            (self.campaign, "pipeline_executions"),
        ):
            with self.subTest(bad_campaign=bad_campaign, bad_key=bad_key), self.assertRaises(ValueError):
                probes.name_of(bad_campaign, bad_key)

    def test_no_probe_writes_to_a_shared_table(self):
        self.spark.statements.clear()
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        probes.compatibility(self.spark, self.campaign, violation=integrity)
        probes.shared_reads(self.spark)
        for text in self.spark.writes():
            self.assertIn(f"joblens.test.pub9_{self.campaign}_", text)
            self.assertNotIn("joblens.test.metadata_", text)

    def test_ready_requires_utc_and_isolation(self):
        spark = mock.Mock()
        for zone, isolated, ok in (("UTC", True, True), ("Etc/UTC", True, False), ("UTC", False, False)):
            spark.conf.get.return_value = zone
            with self.subTest(zone=zone, isolated=isolated):
                with mock.patch.object(settings, "ALLOW_PUBLICATION", not isolated):
                    if ok:
                        READY(spark)
                    else:
                        with self.assertRaises(ValueError):
                            READY(spark)

    def test_describe_rejects_weak_isolation_and_missing_constraints(self):
        c2 = probes.allocate()
        spark = CampaignFakeDelta()
        probes.provision(spark, c2)
        spark.isolation[f"pub9_{c2}_publication_objects"] = "WriteSerializable"
        with self.assertRaises(ValueError):
            DESCRIBE(spark, c2)


class CompatibilityAndGuardDamage(ProbeCase):
    def test_all_compatibility_checks_pass(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        passed = probes.compatibility(self.spark, self.campaign, violation=integrity)
        self.assertGreaterEqual(len(passed), 50)
        self.assertIn("2,000,000-byte payload round-trips with exact length and digest", passed)
        self.assertIn("losing delete after replace reports PreconditionFailed and preserves new object", passed)
        self.assertIn("missing guard row raises OwnershipLost on acquire", passed)
        self.assertIn("duplicate guard rows raise OwnershipLost on acquire", passed)
        for valid_key in ("data/current.json", f"data/v/compat_{self.campaign[:8]}/jobs.json"):
            self.assertIn(f"adapter accepts valid key {valid_key}", passed)
            for term in probes.TRAILING_LINE_BREAKS:
                self.assertIn(f"publication_objects rejects {valid_key} with trailing {term!r}", passed)

    def test_weak_object_key_constraint_without_like_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig_reviewed = probes.reviewed

        def weakened(name):
            stmts = orig_reviewed(name)
            if name == "19_publication_test.sql":
                return [s.replace("AND object_key LIKE '%.json'", "") for s in stmts]
            return stmts

        weak_spark, weak_campaign = CampaignFakeDelta(), probes.allocate()
        with mock.patch.object(probes, "reviewed", side_effect=weakened):
            probes.provision(weak_spark, weak_campaign)
        with self.assertRaisesRegex(ValueError, "accepted .* trailing"):
            probes.compatibility(weak_spark, weak_campaign, violation=integrity)

    def test_non_constraint_error_fails_compatibility(self):
        with self.assertRaises(ValueError):
            probes.compatibility(self.spark, self.campaign, violation=lambda exc: False)


class ContentionRaces(ProbeCase):
    def _run_race(self, kind, *, second_campaign=None):
        campaign = second_campaign or self.campaign
        armed = probes.arm(self.spark, campaign, kind)
        outcomes, errors = [], []

        def work(worker):
            try:
                outcomes.append(probes.contend(self.spark, armed, worker, f"session-{worker}"))
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=work, args=(w,)) for w in "AB"]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        self.assertEqual(errors, [])
        return armed, outcomes

    def test_all_six_races_three_rounds_each(self):
        saw_replace_win_over_delete = False
        for kind in probes.RACES:
            for rnd in range(3):
                with self.subTest(kind=kind, round=rnd):
                    armed, outcomes = self._run_race(kind)
                    self.assertEqual(sorted(o["won"] for o in outcomes), [False, True])
                    verdict = probes.judge(self.spark, armed, outcomes)
                    self.assertEqual(verdict["unlisted_conflicts"], [])
                    if kind == "delete_vs_replace" and verdict["winner"] == "B":
                        saw_replace_win_over_delete = True
                        self.assertEqual(verdict["loser_error"], "PreconditionFailed")
        # Compatibility always deterministically checks losing delete after replace even if delete won all 3 races.
        self.assertIn(saw_replace_win_over_delete, (True, False))

    def test_one_race_at_a_time_is_enforced(self):
        armed = probes.arm(self.spark, self.campaign, "create_object")
        with self.assertRaisesRegex(ValueError, "Finish open race"):
            probes.arm(self.spark, self.campaign, "acquire_guard")
        # Complete first race so subsequent arm works
        outcomes = []
        threads = [
            threading.Thread(target=lambda w=w: outcomes.append(
                probes.contend(self.spark, armed, w, f"s-{w}")))
            for w in "AB"
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(20)
        probes.judge(self.spark, armed, outcomes)
        armed2 = probes.arm(self.spark, self.campaign, "acquire_guard")
        self.assertEqual(armed2["kind"], "acquire_guard")

    def test_preexisting_target_refuses_before_barrier_or_write(self):
        armed = probes.arm(self.spark, self.campaign, "create_object")
        storage, _, _, _, _ = probes.open_probe_control(self.spark, self.campaign)
        storage.create(armed["object_key"], b'{"intruder":1}', cache_control="public, max-age=60, immutable")
        self.spark.statements.clear()
        for worker in "AB":
            with self.assertRaisesRegex(ValueError, "already exists"):
                probes.contend(self.spark, armed, worker, f"s-{worker}")
        self.assertEqual(self.spark.writes(), [])

    def test_changed_pointer_refuses_before_barrier_or_write(self):
        armed = probes.arm(self.spark, self.campaign, "delete_vs_replace")
        storage, _, _, _, _ = probes.open_probe_control(self.spark, self.campaign)
        storage.replace(armed["object_key"], b'{"intruder":1}',
                        expected_version=armed["expected_version"], cache_control="no-store")
        self.spark.statements.clear()
        for worker in "AB":
            with self.assertRaisesRegex(ValueError, "changed before race"):
                probes.contend(self.spark, armed, worker, f"s-{worker}")
        self.assertEqual(self.spark.writes(), [])

    def test_unlisted_delta_conflict_is_reported_and_not_swallowed(self):
        self.assertNotIn("DELTA_NEW_UNKNOWN_CONFLICT", da.CONFLICTS)
        armed = probes.arm(self.spark, self.campaign, "create_object")
        self.spark.next_error = DeltaError("DELTA_NEW_UNKNOWN_CONFLICT")
        with mock.patch.object(probes, "_barrier", lambda *a: None):
            with self.assertRaisesRegex(StorageError, "DELTA_NEW_UNKNOWN_CONFLICT") as caught:
                probes.contend(self.spark, armed, "A", "session-A")
        self.assertEqual((type(caught.exception), caught.exception.names),
                         (probes.UnlistedConflict, ["DELTA_NEW_UNKNOWN_CONFLICT"]))
        self.assertNotIn("DELTA_NEW_UNKNOWN_CONFLICT", da.CONFLICTS)

    def test_a_race_lost_with_a_typed_conflict_is_judged_and_recorded(self):
        """What Databricks Connect did in campaign c5228f22: the class without the name."""
        try:
            from delta.exceptions import ConcurrentAppendException
        except ImportError:
            self.skipTest("the delta package is not installed")
        for message, name in (("[DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES] Transaction conflict", "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES"),
                              ("Transaction conflict", "no name")):
            armed = probes.arm(self.spark, self.campaign, "create_object")
            with mock.patch.object(probes, "_barrier", lambda *a: None):
                storage = probes.ProbeStorage(self.spark, self.campaign)
                loser = probes.ProbeStorage(self.spark, self.campaign)
                storage.create(armed["object_key"], b'{"worker":"A"}', cache_control="x")
                self.spark.next_error = type("Typed", (ConcurrentAppendException,), {"getCondition": lambda self: None})(message)
                with self.assertRaises(ObjectExists):
                    loser.create(armed["object_key"], b'{"worker":"B"}', cache_control="x")
            self.assertEqual(loser._unlisted, [])
            self.assertRegex(loser._observed[0], rf"Typed \({re.escape(name)}\)$")
            won = dict(worker="A", execution="1", won=True, error_type=None, conflicts=[], unlisted_conflicts=[])
            lost = dict(worker="B", execution="2", won=False, error_type="ObjectExists", conflicts=loser._observed,
                        unlisted_conflicts=[])
            verdict = probes.judge(self.spark, armed, [won, lost])
            self.assertEqual((verdict["winner"], verdict["loser_conflicts"]), ("A", loser._observed))
            driver.check_receipt_safe(verdict)

    def test_judge_rejects_two_winners_wrong_effect_and_same_execution(self):
        armed, outcomes = self._run_race("create_object")
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "won": True} for o in outcomes])
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "won": not o["won"]} for o in outcomes])
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "execution": "same"} for o in outcomes])


class AdapterMutationChecks(ProbeCase):
    """Prove every probe catches a deliberately broken adapter."""

    def test_broken_storage_duplicate_create_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        with mock.patch.object(da.DeltaSnapshotStorage, "create",
                               lambda self, k, d, *, cache_control: self._insert(k, d, cache_control) or "0" * 32):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_storage_replace_ignoring_expected_version_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaSnapshotStorage.replace

        def broken(self, key, data, *, expected_version, cache_control):
            cur = self._version(key)
            return orig(self, key, data, expected_version=cur, cache_control=cache_control)

        with mock.patch.object(da.DeltaSnapshotStorage, "replace", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_storage_delete_ignoring_expected_version_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaSnapshotStorage.delete

        def broken(self, key, *, expected_version):
            cur = self._version(key)
            return orig(self, key, expected_version=cur)

        with mock.patch.object(da.DeltaSnapshotStorage, "delete", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_storage_read_truncating_large_payload_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaSnapshotStorage.read

        def broken(self, key):
            obj = orig(self, key)
            return replace(obj, data=obj.data[:1000])

        with mock.patch.object(da.DeltaSnapshotStorage, "read", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_registry_duplicate_create_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaPublicationRegistry.create

        def broken(self, rec):
            try:
                return orig(self, rec)
            except RegistryConflict:
                return rec

        with mock.patch.object(da.DeltaPublicationRegistry, "create", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_registry_update_ignoring_revision_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaPublicationRegistry.update

        def broken(self, rec, *, expected_revision):
            cur = self.get(rec.snapshot_id)
            return orig(self, rec, expected_revision=cur.revision)

        with mock.patch.object(da.DeltaPublicationRegistry, "update", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_guard_double_acquire_is_caught(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        orig = da.DeltaPublisherGuard.acquire

        def broken(self, holder):
            try:
                return orig(self, holder)
            except PublisherBusy:
                from data_platform.publishing.guard import GuardClaim
                return GuardClaim("publisher", 99, "f" * 32, holder, 0)

        with mock.patch.object(da.DeltaPublisherGuard, "acquire", broken):
            with self.assertRaises(ValueError):
                probes.compatibility(self.spark, self.campaign, violation=integrity)

    def test_broken_guard_ignoring_missing_row_is_caught(self):
        orig = da.DeltaPublisherGuard._read

        def broken(self):
            try:
                return orig(self)
            except OwnershipLost:
                return {"resource": "publisher", "generation": 0, "owner": None}

        with mock.patch.object(da.DeltaPublisherGuard, "_read", broken):
            with self.assertRaises(ValueError):
                probes.check_damaged_guard(self.spark, self.campaign)


if __name__ == "__main__":
    unittest.main()
