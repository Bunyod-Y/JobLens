"""Regression tests for defects found in review of the publisher. Local adapters in temp dirs only."""
from dataclasses import replace
from datetime import timedelta
import json
import os
from pathlib import Path
import unittest
from unittest import mock

from data_platform.publishing import _localfs, exporter as ex
from data_platform.publishing.canonical import canonical_bytes, sha256_hex
from data_platform.publishing.errors import (ContractViolation, PublicationBlocked,
                                             PublicationError, RollbackRefused, StorageError,
                                             UnsettledWrite)
from data_platform.publishing.gold_source import snapshot_id_for
from data_platform.publishing.model import Coverage, FacetOption, PublicSnapshot, SourceEntry
from data_platform.publishing.registry import PUBLISHED, REVOKED, SUPERSEDED, VALIDATED
from data_platform.publishing.storage import POINTER_CACHE, storage_key
from tests.publishing import support

RUN_A, RUN_B = support.RUN_A, support.RUN_B
A, B = snapshot_id_for(RUN_A), snapshot_id_for(RUN_B)
SOURCE = "test_publisher"
POINTER_KEY = storage_key(ex.POINTER_PATH)


class RefusingRegistry:
    """Delegates to a registry; refuses the updates a predicate selects, and logs the rest."""

    def __init__(self, inner, events):
        self.inner, self.events, self.refuse = inner, events, None

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def update(self, record, *, expected_revision):
        if self.refuse and self.refuse(record):
            raise StorageError("injected registry failure")
        self.events.append(("registry", record.snapshot_id, record.status))
        return self.inner.update(record, expected_revision=expected_revision)


class HardeningCase(unittest.TestCase):
    def world(self, **storage_capabilities):
        """A published and superseded by B: A SUPERSEDED, B live."""
        h = support.Harness(self, support.make_gold(RUN_A), support.make_gold(RUN_B))
        if storage_capabilities:
            h.storage = support.FaultyStorage(h.local, **storage_capabilities)
            h.publisher = h.new_publisher()
        h.publisher.publish(RUN_A)
        h.clock.advance(hours=1)
        h.publisher.publish(RUN_B)
        h.clock.advance(minutes=5)
        return h

    def window(self):
        """B's pointer is live but the registry was never finalized: A PUBLISHED, B VALIDATED."""
        h = support.Harness(self, support.make_gold(RUN_A), support.make_gold(RUN_B))
        h.publisher.publish(RUN_A)
        h.clock.advance(hours=1)
        replaces = h.storage.counts.get("replace", 0) + 1

        def die_on_readback():
            h.storage.plan[("read", h.storage.counts.get("read", 0) + 1)] = "before"
        h.storage.hooks[("replace", replaces)] = die_on_readback
        with self.assertRaises(support.InjectedFault):
            h.publisher.publish(RUN_B)
        self.assertEqual((h.pointer()["snapshot_id"], h.record(A).status, h.record(B).status),
                         (B, PUBLISHED, VALIDATED))
        return h

    @staticmethod
    def fail_next_read(h):
        """The next operation's internal reconciliation fails on its first storage read."""
        h.storage.plan[("read", h.storage.counts.get("read", 0) + 1)] = "before"

    def statuses(self, h):
        return {record.snapshot_id: record.status for record in h.registry.list()}


class PendingRevocation(HardeningCase):
    def test_published_record_with_a_revocation_intent_is_revoked_not_superseded(self):
        h = self.world()
        # Two PUBLISHED records, as after a finalization that died between its two writes,
        # and A carries a durable revocation intent that was never completed.
        stored = h.record(A)
        entry = {**stored.history[-1], "from": SUPERSEDED, "to": PUBLISHED}
        h.registry.update(replace(
            stored, status=PUBLISHED, history=stored.history + [entry],
            activation={"kind": "rollback", "finalized": True},
            withdrawal={"target_status": REVOKED, "reason": "legal takedown", "takedown": True,
                        "takedown_completed_at": None, "intended_at": stored.updated_at,
                        "expected_pointer_version": None, "guard_generation": 1}),
            expected_revision=stored.revision)
        report = h.publisher.reconcile()
        self.assertEqual(self.statuses(h), {A: REVOKED, B: PUBLISHED})
        self.assertIn(f"{A}: PUBLISHED -> REVOKED", report.actions)
        self.assertFalse([path for path in h.files() if A in path])  # the pending takedown ran
        with self.assertRaises(RollbackRefused):
            h.publisher.rollback(A, reason="must stay revoked")
        self.assertEqual(h.pointer()["snapshot_id"], B)

    def test_activation_refuses_a_record_whose_revocation_is_pending(self):
        h = self.world()
        stored = h.record(A)
        h.registry.update(replace(stored, withdrawal={
            "target_status": REVOKED, "reason": "legal takedown", "takedown": False,
            "takedown_completed_at": None, "intended_at": stored.updated_at,
            "expected_pointer_version": None, "guard_generation": 1}),
            expected_revision=stored.revision)
        claim = h.guard.acquire("probe")  # the guard below the public API, as a second barrier
        self.addCleanup(h.guard.release, claim)
        with self.assertRaises(PublicationBlocked) as caught:
            h.publisher._activate(h.record(A), b"", {}, claim, "rollback", "x")
        self.assertRegex(str(caught.exception), "revocation of this snapshot is pending")
        self.assertEqual(h.pointer()["snapshot_id"], B)


class ReconciledRemovalsReportPurge(HardeningCase):
    def interrupted_revoke(self, h):
        h.storage.plan[("delete", h.storage.counts.get("delete", 0) + 1)] = "before"
        with self.assertRaises(support.InjectedFault):
            h.publisher.revoke(B, reason="legal takedown")
        self.assertEqual((h.record(B).status, h.pointer()["snapshot_id"]), (PUBLISHED, B))

    def test_reconcile_that_completes_a_revocation_reports_purge_required(self):
        h = self.world()
        self.interrupted_revoke(h)
        report = h.publisher.reconcile()
        self.assertTrue(report.purge_required)
        self.assertEqual((h.record(B).status, h.pointer()), (REVOKED, None))
        self.assertTrue(h.publisher.reconcile().purge_required)  # owed until a purge succeeds

    def test_reconcile_purges_what_it_removed_when_the_adapter_can(self):
        h = self.world(purge=True)
        self.interrupted_revoke(h)
        del h.storage.purged[:]
        report = h.publisher.reconcile()
        self.assertFalse(report.purge_required)
        purged = {key for keys in h.storage.purged for key in keys}
        self.assertEqual(purged, {POINTER_KEY, *(storage_key(ex.version_path(B, name))
                                                 for name in ("manifest", "jobs", "facets"))})

    def test_enforce_reports_the_revocation_its_reconciliation_completes(self):
        # Interrupted before the pointer removal, before the status change and at each file.
        every = {POINTER_KEY, *(storage_key(ex.version_path(B, name))
                                for name in ("manifest", "jobs", "facets"))}
        points = {f"delete {number} {moment}": (number, moment)
                  for number in (1, 2, 3, 4) for moment in ("before", "after") if (number, moment) != (1, "after")}
        for purge in (False, True):
            for label, (number, moment) in points.items():
                with self.subTest(label, purge=purge):
                    h = self.world(purge=purge)
                    h.storage.plan[("delete", h.storage.counts.get("delete", 0) + number)] = moment
                    with self.assertRaises(support.InjectedFault):
                        h.publisher.revoke(B, reason="legal takedown")
                    del h.storage.purged[:]
                    withdrawn = h.publisher.enforce()
                    self.assertEqual([(result.snapshot_id, result.status, result.purge_required)
                                      for result in withdrawn], [(B, REVOKED, not purge)])
                    self.assertEqual(withdrawn[0].activated, number == 1)
                    self.assertEqual({key for keys in h.storage.purged for key in keys},
                                     every if purge else set())
                    self.assertEqual((h.pointer(), self.statuses(h)), (None, {A: SUPERSEDED, B: REVOKED}))
                    self.assertFalse([path for path in h.files() if B in path])
                    self.assertEqual(h.publisher.enforce(), ())  # reported once

    def test_purge_obligation_survives_failed_purges_and_crashes_until_a_purge_succeeds(self):
        every = {POINTER_KEY, *(storage_key(ex.version_path(B, name))
                                for name in ("manifest", "jobs", "facets"))}

        def purge_fails(h, broken):
            broken.side_effect = StorageError("purge API unavailable")
            return h.publisher.revoke(B, reason="legal takedown")

        def dies_before_the_purge(h, broken):
            broken.side_effect = KeyboardInterrupt()
            with self.assertRaises(KeyboardInterrupt):
                h.publisher.revoke(B, reason="legal takedown")

        for interrupt in (purge_fails, dies_before_the_purge):
            with self.subTest(interrupt.__name__):
                h = self.world(purge=True)
                with mock.patch.object(h.storage, "purge") as broken:
                    result = interrupt(h, broken)
                    self.assertTrue(result is None or result.purge_required)
                    self.assertEqual(self.statuses(h), {A: SUPERSEDED, B: REVOKED})
                    self.assertTrue(h.publisher.status()["records"][B]["purge_pending"])
                    broken.side_effect = StorageError("purge API unavailable")
                    self.assertTrue(h.publisher.reconcile().purge_required)
                    with self.assertRaises(RollbackRefused):  # an operation that fails after
                        h.publisher.rollback(B, reason="must stay revoked")  # its reconciliation
                    self.assertTrue(h.publisher.status()["records"][B]["purge_pending"])
                del h.storage.purged[:]
                h.publisher.enforce()  # the purge API is back: the scheduled job settles the debt
                self.assertEqual({key for keys in h.storage.purged for key in keys}, every)
                self.assertFalse(h.publisher.status()["records"][B]["purge_pending"])
                del h.storage.purged[:]
                self.assertFalse(h.publisher.reconcile().purge_required)
                self.assertEqual(h.storage.purged, [])

    def test_repeated_revoke_reports_the_purge_still_owed_when_its_reconciliation_failed(self):
        every = [POINTER_KEY, *(storage_key(ex.version_path(B, name))
                                for name in ("facets", "jobs", "manifest"))]

        def retry(h):
            """Revoke again; its internal reconciliation fails on a storage read and is passed over."""
            self.fail_next_read(h)
            result = h.publisher.revoke(B, reason="again")
            self.assertEqual((result.status, result.activated), (REVOKED, False))
            self.assertEqual(result.purge_required, h.publisher.status()["records"][B]["purge_pending"])
            return result.purge_required

        with self.subTest("storage cannot purge"):
            h = self.world()
            self.assertTrue(h.publisher.revoke(B, reason="legal takedown").purge_required)
            debt = h.record(B).withdrawal
            self.assertTrue(retry(h))
            self.assertTrue(retry(h))
            self.assertEqual(h.record(B).withdrawal, debt)  # the obligation itself is untouched
        with self.subTest("purge failed, fails again, then succeeds"):
            h = self.world(purge=True)
            with mock.patch.object(h.storage, "purge", side_effect=StorageError("purge API unavailable")):
                self.assertTrue(h.publisher.revoke(B, reason="legal takedown").purge_required)
                debt = h.record(B).withdrawal
                self.assertTrue(retry(h))
                self.assertEqual(h.record(B).withdrawal, debt)
            del h.storage.purged[:]
            self.assertFalse(retry(h))
            self.assertEqual(h.storage.purged, [sorted(every)])
        with self.subTest("already purged: nothing is owed, purged or written again"):
            settled = h.record(B)
            self.assertFalse(retry(h))
            self.assertEqual((h.storage.purged, h.record(B)), ([sorted(every)], settled))

    def test_late_pointer_on_a_purged_revocation_owes_its_purge_again(self):
        h = self.world(purge=True)
        pointer = h.local.read(POINTER_KEY).data
        h.publisher.revoke(B, reason="legal takedown")
        self.assertFalse(h.publisher.status()["records"][B]["purge_pending"])
        h.local.replace(POINTER_KEY, pointer, expected_version=None, cache_control=POINTER_CACHE)
        del h.storage.purged[:]
        withdrawn = h.publisher.enforce()
        self.assertEqual([(result.snapshot_id, result.status) for result in withdrawn], [(B, REVOKED)])
        self.assertEqual(h.storage.purged, [[POINTER_KEY]])
        self.assertIsNone(h.pointer())

    def test_enforce_reports_a_reversible_withdrawal_its_reconciliation_completes(self):
        h = self.world()
        h.authority.fail = RuntimeError("authority unavailable")
        registry = RefusingRegistry(h.registry, [])
        registry.refuse = lambda record: record.snapshot_id == B and record.status == SUPERSEDED
        with self.assertRaises(StorageError):
            h.new_publisher(registry=registry).enforce()
        self.assertEqual((h.pointer(), h.record(B).status), (None, PUBLISHED))
        h.authority.fail = None
        withdrawn = h.publisher.enforce()
        self.assertEqual([(result.snapshot_id, result.status, result.purge_required)
                          for result in withdrawn], [(B, SUPERSEDED, True)])
        self.assertEqual(h.publisher.rollback(B, reason="rights confirmed").status, PUBLISHED)

    def test_an_operation_passes_on_the_purge_flag_of_its_internal_reconciliation(self):
        h = self.world()
        self.interrupted_revoke(h)
        result = h.publisher.revoke(A, reason="also withdrawn")  # its reconcile finishes B
        self.assertEqual(self.statuses(h), {A: REVOKED, B: REVOKED})
        self.assertTrue(result.purge_required)


class RepairBeforePointerRemoval(HardeningCase):
    def test_withdrawal_repairs_the_registry_before_it_removes_the_pointer(self):
        h = self.window()
        events = []
        registry = RefusingRegistry(h.registry, events)
        publisher = h.new_publisher(registry=registry)
        self.fail_next_read(h)  # the internal reconciliation fails and is passed over
        publisher.revoke(B, reason="legal takedown")
        self.assertIn(("registry", A, SUPERSEDED), events)
        self.assertEqual(self.statuses(h), {A: SUPERSEDED, B: REVOKED})
        self.assertIsNone(h.pointer())
        # A crash between the two steps must leave the pointer in place, never a
        # PUBLISHED record without one: refuse the repair and the pointer survives.
        h2 = self.window()
        registry = RefusingRegistry(h2.registry, [])
        registry.refuse = lambda record: record.snapshot_id == A and record.status == SUPERSEDED
        self.fail_next_read(h2)
        with self.assertRaises(StorageError):
            h2.new_publisher(registry=registry).revoke(B, reason="legal takedown")
        self.assertEqual(h2.pointer()["snapshot_id"], B)
        self.assertEqual(h2.record(A).status, PUBLISHED)

    def test_enforce_in_the_window_revokes_every_snapshot_without_a_registry_conflict(self):
        h = self.window()
        h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        self.fail_next_read(h)
        withdrawn = h.publisher.enforce()
        self.assertEqual(self.statuses(h), {A: REVOKED, B: REVOKED})
        self.assertEqual({result.snapshot_id for result in withdrawn}, {A, B})
        self.assertIsNone(h.pointer())
        self.assertEqual(h.files(), {})


class ReasonsAndUnsettledUploads(HardeningCase):
    def test_a_reason_that_cannot_be_recorded_is_refused_before_anything_changes(self):
        h = self.world()
        before = (h.files(), self.statuses(h), h.guard.inspect())
        for reason in ("bad \ud800", "", "   ", None, 7):
            with self.subTest(reason=ascii(reason)):
                with self.assertRaises(RollbackRefused):
                    h.publisher.rollback(A, reason=reason)
                with self.assertRaises(PublicationBlocked):
                    h.publisher.revoke(B, reason=reason)
                self.assertEqual((h.files(), self.statuses(h), h.guard.inspect()), before)

    def test_artifact_write_with_unknown_outcome_keeps_the_guard_on_unsettled_storage(self):
        h = support.Harness(self)
        h.storage = support.FaultyStorage(h.local, {("create", 1): "before"}, settled_writes=False)
        with self.assertRaises(UnsettledWrite):
            h.new_publisher().publish(RUN_A)
        self.assertEqual(h.guard.inspect()["owner"]["holder"], f"publish:{A}")
        self.assertIsNone(h.pointer())

    def test_artifact_write_that_landed_despite_an_error_continues(self):
        for settled in (True, False):
            with self.subTest(settled_writes=settled):
                h = support.Harness(self)
                h.storage = support.FaultyStorage(h.local, {("create", 2): "after"},
                                                  settled_writes=settled)
                self.assertEqual(h.new_publisher().publish(RUN_A).status, PUBLISHED)
                self.assertIsNone(h.guard.inspect()["owner"])

    def test_artifact_write_that_failed_on_settled_storage_releases_the_guard_and_resumes(self):
        h = support.Harness(self)
        h.storage = support.FaultyStorage(h.local, {("create", 1): "before"})
        with self.assertRaises(support.InjectedFault):
            h.new_publisher().publish(RUN_A)
        self.assertIsNone(h.guard.inspect()["owner"])
        self.assertEqual(h.new_publisher(storage=h.local).publish(RUN_A).status, PUBLISHED)


class ModelShape(unittest.TestCase):
    def test_wrongly_typed_facet_name_or_coverage_is_a_contract_violation(self):
        gold = support.make_gold()
        entry = support.SYNTHETIC_SOURCE_POLICY[SOURCE]
        published = max(card.published_at_us for card in gold.jobs)

        def model(**changes):
            base = dict(snapshot_id=gold.lineage.snapshot_id, published_at_us=published,
                        expires_at_us=published + 1000, jobs=gold.jobs, facets=gold.facets,
                        sources=(entry,), coverage=Coverage(("GB",), ("data_engineer",)))
            return PublicSnapshot(**{**base, **changes})

        exporter = ex.JsonSnapshotExporter()
        exporter.export(model())  # control
        bad_facet = (FacetOption(["role"], "data_engineer", "Data Engineer", 0, (0,)),)
        for label, snapshot in (("facet name is a list", model(facets=bad_facet)),
                                ("coverage is a dict", model(coverage={"countries": ["GB"],
                                                                        "roles": ["data_engineer"]}))):
            with self.subTest(label), self.assertRaises(ContractViolation):
                exporter.export(snapshot)
        self.assertTrue(issubclass(ContractViolation, PublicationError))


class PermissiveSchema:
    """Stands in for the contract schema and accepts everything, so that each of the
    exporter's own layers has to refuse on its own."""

    def validate(self, definition, instance):
        return []


class IndependentLayers(unittest.TestCase):
    def setUp(self):
        self.gold = support.make_gold()
        self.exporter = ex.JsonSnapshotExporter(schema=PermissiveSchema())
        self.published = max(card.published_at_us for card in self.gold.jobs)

    def model(self, **changes):
        base = dict(snapshot_id=self.gold.lineage.snapshot_id, published_at_us=self.published,
                    expires_at_us=self.published + 1000, jobs=self.gold.jobs,
                    facets=self.gold.facets, sources=(support.SYNTHETIC_SOURCE_POLICY[SOURCE],))
        return PublicSnapshot(**{**base, **changes})

    def stored_with_job_field(self, name):
        """A stored version whose first job carries one extra field; descriptors stay consistent."""
        bundle = self.exporter.export(self.model())
        files = {artifact.path: artifact.data for artifact in bundle.immutable}
        jobs_path, manifest_path = bundle.data[0].path, bundle.manifest.path
        jobs = json.loads(files[jobs_path])
        jobs["jobs"][0][name] = "x"
        files[jobs_path] = canonical_bytes(jobs)
        manifest = json.loads(files[manifest_path])
        manifest["files"]["jobs"].update(bytes=len(files[jobs_path]), sha256=sha256_hex(files[jobs_path]))
        files[manifest_path] = canonical_bytes(manifest)
        return bundle.pointer.data, files.__getitem__

    def test_forbidden_field_scan_refuses_without_schema_or_allowlist(self):
        pointer, fetch = self.stored_with_job_field("salary_min")
        with mock.patch.object(ex.JsonSnapshotExporter, "_only", staticmethod(lambda *_: None)):
            with self.assertRaises(ContractViolation) as caught:
                self.exporter.verify(pointer, fetch)
        self.assertTrue(any("forbidden field" in reason for reason in caught.exception.reasons))

    def test_explicit_allowlist_refuses_without_schema_or_forbidden_scan(self):
        pointer, fetch = self.stored_with_job_field("harmless_note")
        with mock.patch.object(ex, "forbidden_keys", lambda *_: []):
            with self.assertRaises(ContractViolation) as caught:
                self.exporter.verify(pointer, fetch)
        self.assertTrue(any("export allowlist" in reason for reason in caught.exception.reasons))

    def test_SNAP_02_blocked_sources_are_refused_by_the_exporter_itself(self):
        for name in ("adzuna", "Adzuna", "REMOTIVE"):
            with self.subTest(source=name), self.assertRaises(ContractViolation) as caught:
                self.exporter.export(self.model(jobs=(), facets=(), sources=(SourceEntry(
                    name, "Label", "https://publisher.example", ("https://publisher.example",)),)))
            self.assertTrue(any("not publishable" in reason for reason in caught.exception.reasons))
        self.exporter.export(self.model(jobs=(), facets=()))  # control

    def test_control_characters_anywhere_in_text_are_refused(self):
        first = self.gold.jobs[0]
        for label, card in (("tab in title", replace(first, title="Data\tEngineer")),
                            ("newline in company", replace(first, company="Fixture\nCompany")),
                            ("delete in location", replace(first, location="Test\x7fLondon")),
                            ("nul in title", replace(first, title="Data\x00Engineer"))):
            with self.subTest(label), self.assertRaises(ContractViolation):
                ex.JsonSnapshotExporter().export(self.model(jobs=(card, *self.gold.jobs[1:])))
        ex.JsonSnapshotExporter().export(self.model())  # control


class LateChecks(HardeningCase):
    def test_activation_is_refused_when_the_snapshot_expires_during_the_preflight(self):
        h = support.Harness(self, ttl=timedelta(hours=48))

        def slow_authority(call):
            if call == 4:  # first right of the activation evaluation
                h.clock.advance(hours=49)
        h.authority.before_evaluate = slow_authority
        with self.assertRaises(PublicationBlocked) as caught:
            h.publisher.publish(RUN_A)
        self.assertRegex(str(caught.exception), "expired before it could be activated")
        self.assertIsNone(h.pointer())
        self.assertEqual(h.record(A).status, VALIDATED)
        self.assertIsNone(h.guard.inspect()["owner"])

    def test_closed_gate_refuses_a_rollback_before_the_guard_is_taken(self):
        h = self.world()
        before = (h.guard.inspect(), h.files(), self.statuses(h))
        closed = h.new_publisher(settings=support.settings(ALLOW_PUBLIC_METRICS=True))
        with self.assertRaises(PublicationBlocked):
            closed.rollback(A, reason="gate is closed")
        with self.assertRaises(PublicationBlocked):
            closed.publish(RUN_B)
        self.assertEqual((h.guard.inspect(), h.files(), self.statuses(h)), before)  # generation too

    def test_status_still_answers_when_the_stored_pointer_is_unreadable(self):
        h = support.Harness(self)
        h.publisher.publish(RUN_A)
        version = h.local.read(POINTER_KEY).version
        h.local.replace(POINTER_KEY, b"{", expected_version=version, cache_control=POINTER_CACHE)
        status = h.publisher.status()
        self.assertEqual((status["pointer"]["snapshot_id"], status["pointer"]["unreadable"]),
                         (None, True))
        self.assertEqual(status["records"][A]["status"], PUBLISHED)

    @unittest.skipUnless(os.name == "nt", "extended-length path prefixes exist on Windows only")
    def test_resolved_paths_are_compared_without_the_extended_length_prefix(self):
        plain = ("C:\\", "site", "data", "current.json")
        self.assertEqual(_localfs._plain_parts("\\\\?\\C:\\site\\data\\current.json"), plain)
        self.assertEqual(_localfs._plain_parts(Path("C:/site/data/current.json")), plain)
        self.assertEqual(_localfs._plain_parts("\\\\?\\UNC\\host\\share\\site\\x.json"),
                         Path("//host/share/site/x.json").parts)


if __name__ == "__main__":
    unittest.main(verbosity=2)
