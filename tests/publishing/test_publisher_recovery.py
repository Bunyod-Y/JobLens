"""Publisher crash consistency, reconciliation and ownership: local adapters in temp directories only."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
import shutil
import subprocess
import sys
from threading import Barrier
import unittest

from data_platform.publishing.authorization import SYNTHETIC_SOURCE_POLICY
from data_platform.publishing.canonical import utc_micros
from data_platform.publishing.errors import (
    ArtifactIntegrityError, ConcurrentPointerChange, LineageConflict, ObjectNotFound,
    OwnershipLost, PublicationBlocked, PublisherBusy, RegistryConflict, RegistryInconsistent,
    RollbackRefused, StorageError, UnsettledWrite)
from data_platform.publishing.exporter import JsonSnapshotExporter
from data_platform.publishing.gold_source import snapshot_id_for
from data_platform.publishing.guard import TERMINATION_CONFIRMED, LocalPublisherGuard, PublisherGuard
from data_platform.publishing.publisher import SnapshotPublisher
from data_platform.publishing.registry import (
    EXPIRED, FAILED, PUBLISHED, REVOKED, SUPERSEDED, VALIDATED, VALIDATING,
    LocalPublicationRegistry, PublicationRegistry)
from data_platform.publishing.storage import POINTER_CACHE, LocalSnapshotStorage
from tests.publishing import support
from tests.publishing.support import RUN_A, RUN_B, RUN_C, FaultyStorage, InjectedFault, make_gold

REPO = Path(__file__).resolve().parents[2]
RUNS = (RUN_A, RUN_B, RUN_C)
A, B, C = (snapshot_id_for(run) for run in RUNS)
POINTER = "/data/current.json"
KEY = "data/current.json"
REASON = "takedown request"
EXPORTER = JsonSnapshotExporter()
VOLATILE = ("history", "updated_at", "revision")
MUTATIONS = ("create", "replace", "delete", "update")


class TracedStorage(FaultyStorage):
    """FaultyStorage that also records its calls on a timeline shared with the registry."""

    def __init__(self, inner, plan=None, timeline=None, **capabilities):
        super().__init__(inner, plan, **capabilities)
        self.timeline = [] if timeline is None else timeline

    def _step(self, method, key):
        self.timeline.append(("storage", (method, self.counts.get(method, 0) + 1)))
        return super()._step(method, key)


class FaultyRegistry(PublicationRegistry):
    """Wraps a registry and fails chosen calls before or after they took effect.

    plan maps (method, call_number) to "before" or "after"; hooks maps the same
    key to a callable run before the call. refuse(method, *args) fails the
    first call it accepts, before the call.
    """

    def __init__(self, inner, plan=None, timeline=None):
        self.inner, self.plan, self.refuse, self.hooks = inner, dict(plan or {}), None, {}
        self.counts = Counter()
        self.timeline = [] if timeline is None else timeline

    @property
    def location(self):
        return self.inner.location

    def _run(self, method, *args, **options):
        self.counts[method] += 1
        step = method, self.counts[method]
        self.timeline.append(("registry", step))
        if step in self.hooks:
            self.hooks[step]()
        action = self.plan.get(step)
        if self.refuse and self.refuse(method, *args):
            self.refuse, action = None, "before"
        if action == "before":
            raise InjectedFault(f"injected failure before registry {method}")
        result = getattr(self.inner, method)(*args, **options)
        if action == "after":
            raise InjectedFault(f"injected failure after registry {method}")
        return result

    def get(self, snapshot_id):
        return self._run("get", snapshot_id)

    def create(self, record):
        return self._run("create", record)

    def update(self, record, *, expected_revision):
        return self._run("update", record, expected_revision=expected_revision)

    def list(self):
        return self._run("list")

    def unresolved_writes(self):
        return self.inner.unresolved_writes()


class StuckGuard(PublisherGuard):
    """A guard whose release fails, as a guard store that became unreachable would."""

    def __init__(self, inner, failure):
        self.inner, self.failure = inner, failure

    @property
    def location(self):
        return self.inner.location

    def acquire(self, holder):
        return self.inner.acquire(holder)

    def check(self, claim):
        return self.inner.check(claim)

    def release(self, claim):
        raise self.failure

    def inspect(self):
        return self.inner.inspect()

    def force_release(self, **evidence):
        return self.inner.force_release(**evidence)

    def unresolved_writes(self):
        return self.inner.unresolved_writes()


def world(test, live=0):
    """A harness with `live` snapshots published five minutes apart; the last one is live."""
    h = support.Harness(test, *(make_gold(run) for run in RUNS))
    for run in RUNS[:live]:
        h.publisher.publish(run)
        h.clock.advance(minutes=5)
    return h


def clone(test, origin):
    """The same stored bytes in other directories, with independent fakes."""
    h = world(test)
    for name in ("site", "control"):
        shutil.copytree(origin.root / name, h.root / name, dirs_exist_ok=True,
                        ignore=shutil.ignore_patterns("*.lock"))
    h.clock.at = origin.clock.at
    return h


def fresh(h, storage_plan=None, registry_plan=None, **capabilities):
    """A new publisher with new adapter instances over the same directories."""
    timeline = []
    return h.new_publisher(
        storage=TracedStorage(LocalSnapshotStorage(h.site), storage_plan, timeline, **capabilities),
        registry=FaultyRegistry(LocalPublicationRegistry(h.control), registry_plan, timeline),
        guard=LocalPublisherGuard(h.control, clock=h.clock))


def pointer_bytes(h):
    path = h.path(POINTER)
    return path.read_bytes() if path.exists() else None


def records(h):
    return {path.stem: path.read_bytes() for path in sorted((h.control / "records").glob("*.json"))}


def state(h):
    return h.files(), records(h)


def owner(h):
    return h.guard.inspect()["owner"]


def stable(record):
    """A record without the fields that legitimately differ between two paths to the same state."""
    return {name: value for name, value in record.to_dict().items() if name not in VOLATILE}


def pointer_of(record, shift_us=0):
    return EXPORTER.pointer_bytes(record.snapshot_id, utc_micros(record.published_at),
                                  utc_micros(record.expires_at) + shift_us)


def plant(h, data):
    """Change the pointer outside the protocol, as a manual or foreign write would."""
    try:
        version = h.local.read(KEY).version
    except ObjectNotFound:
        version = None
    if data is None:
        h.local.delete(KEY, expected_version=version)
    else:
        h.local.replace(KEY, data, expected_version=version, cache_control=POINTER_CACHE)


def evidence(h):
    guard = h.guard.inspect()
    return dict(generation=guard["generation"], token=guard["owner"]["token"],
                holder=guard["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)


def takeover(h):
    """An operator declares the owner dead and another publisher takes the guard."""
    h.guard.force_release(**evidence(h))
    return h.guard.acquire("takeover")


def raising(failure):
    def fail(*_):
        raise failure
    return fail


def refuse_finalization(publisher):
    publisher.registry.refuse = (
        lambda method, *args: method == "update" and args[0].status == PUBLISHED)


def lose_readback(publisher):
    """The first pointer read after the pointer write fails: the write landed unseen."""
    storage = publisher.storage
    storage.hooks[("replace", 1)] = lambda: storage.plan.update(
        {("read", storage.counts.get("read", 0) + 1): "before"})


def lose_answer_and_readback(publisher):
    publisher.storage.plan[("replace", 1)] = "after"
    lose_readback(publisher)


AFTER_ACTIVATION = {"registry finalization failed": refuse_finalization,
                    "pointer readback failed": lose_readback,
                    "write answer and readback both lost": lose_answer_and_readback}


def every_operation(publisher):
    return {"publish same": lambda: publisher.publish(RUN_B),
            "publish other": lambda: publisher.publish(RUN_C),
            "rollback": lambda: publisher.rollback(reason=REASON),
            "revoke": lambda: publisher.revoke(A, reason=REASON),
            "enforce": publisher.enforce, "reconcile": publisher.reconcile}


class RecoveryCase(unittest.TestCase):
    def assert_pointer(self, h, *allowed):
        """The pointer is one of the allowed states and, if present, names a complete version."""
        stored = pointer_bytes(h)
        self.assertIn(stored, allowed)
        if stored is not None:
            def fetch(path):
                try:
                    return h.path(path).read_bytes()
                except FileNotFoundError:
                    raise ObjectNotFound(path) from None
            EXPORTER.verify(stored, fetch)

    def assert_free(self, h):
        self.assertIsNone(owner(h))

    def assert_busy(self, h):
        before = state(h)
        for name, call in every_operation(fresh(h)).items():
            with self.subTest(blocked=name), self.assertRaises(PublisherBusy):
                call()
        self.assertEqual(state(h), before)

    def assert_settled(self, h, live):
        """Pointer and registry agree, nothing is pending and nobody owns the guard."""
        status = h.publisher.status()
        self.assertEqual(status["pointer"] and status["pointer"]["snapshot_id"], live)
        self.assertEqual([snapshot_id for snapshot_id, body in status["records"].items()
                          if body["status"] == PUBLISHED], [live] if live else [])
        self.assertFalse([snapshot_id for snapshot_id, body in status["records"].items()
                          if body["takedown_pending"]])
        self.assertIsNone(status["guard_holder"])

    def assert_same_records(self, h, control):
        self.assertEqual({snapshot_id: stable(h.record(snapshot_id)) for snapshot_id in records(h)},
                         {snapshot_id: stable(control.record(snapshot_id))
                          for snapshot_id in records(control)})

    def each_fault(self, base, clean, attempt, check):
        """Every storage and registry call of a clean run, failed before and after it took effect."""
        self.assertGreater(len(clean.storage.timeline), 5)
        for store, step in clean.storage.timeline:
            # A registry read changes nothing, so failing after it equals failing before it.
            queries = store == "registry" and step[0] in ("get", "list")
            for action in ("before",) if queries else ("before", "after"):
                with self.subTest(store=store, step=step, action=action):
                    h = clone(self, base)
                    try:
                        outcome = attempt(fresh(h, **{f"{store}_plan": {step: action}}))
                    except InjectedFault:
                        outcome = None
                    check(h, outcome)

    def each_takeover(self, base, steps, attempt, check):
        """Ownership passes to another publisher during one storage call or registry write."""
        steps = [(store, step) for store, step in steps
                 if store == "storage" or step[0] in MUTATIONS]
        self.assertTrue(steps)
        for store, step in steps:
            with self.subTest(store=store, step=step):
                h, seen = clone(self, base), {}
                publisher = fresh(h)
                timeline = publisher.storage.timeline
                getattr(publisher, store).hooks[step] = lambda: seen.update(
                    claim=takeover(h), at=len(timeline))
                with self.assertRaises(OwnershipLost):
                    attempt(publisher)
                # Only the call that was already in flight may still take effect.
                self.assertEqual([call for call in timeline[seen["at"]:]
                                  if call[1][0] in MUTATIONS], [])
                h.guard.check(seen["claim"])  # the loser never releases the new owner
                h.guard.release(seen["claim"])
                check(h, (store, step))

    def interrupted(self, base, how, attempt):
        h = clone(self, base)
        publisher = fresh(h)
        AFTER_ACTIVATION[how](publisher)
        with self.assertRaises(InjectedFault):
            attempt(publisher)
        return h


class InterruptedPublication(RecoveryCase):
    """Publication of B over a live A, interrupted."""

    def setUp(self):
        self.base = world(self, 1)
        self.control = clone(self, self.base)
        self.clean = fresh(self.control)
        self.clean.publish(RUN_B)
        self.old, self.new = pointer_bytes(self.base), pointer_bytes(self.control)

    def after_activation(self, how):
        return self.interrupted(self.base, how, lambda publisher: publisher.publish(RUN_B))

    def test_SNAP_08_activated_pointer_with_unfinalized_registry_is_a_recognisable_state(self):
        self.assertNotEqual(self.old, self.new)
        for how in AFTER_ACTIVATION:
            with self.subTest(how=how):
                h = self.after_activation(how)
                self.assert_pointer(h, self.new)
                record = h.record(B)
                self.assertEqual((record.status, record.activation["kind"],
                                  record.activation["expected_pointer_snapshot_id"]),
                                 (VALIDATED, "publish", A))
                self.assertEqual(h.record(A).status, PUBLISHED)
                self.assertEqual(h.publisher.status()["pointer"]["snapshot_id"], B)
                self.assert_free(h)

    def test_reconcile_finalizes_an_activation_exactly_like_the_uninterrupted_path(self):
        for how in AFTER_ACTIVATION:
            with self.subTest(how=how):
                h = self.after_activation(how)
                report = fresh(h).reconcile()
                self.assertEqual(report.pointer_snapshot_id, B)
                self.assertTrue([action for action in report.actions
                                 if B in action and PUBLISHED in action], report.actions)
                expected = self.control.record(B)
                self.assertEqual((h.record(B).status, h.record(B).previous_snapshot_id,
                                  h.record(B).activated_at),
                                 (PUBLISHED, A, expected.activated_at))
                self.assertEqual((h.record(A).status, h.record(A).superseded_by), (SUPERSEDED, B))
                self.assert_same_records(h, self.control)
                self.assertEqual(h.files(), self.control.files())
                self.assert_settled(h, B)

    def test_reconcile_is_idempotent(self):
        h = self.after_activation("registry finalization failed")
        self.assertTrue(fresh(h).reconcile().actions)
        before = state(h)
        for _ in range(2):
            report = fresh(h).reconcile()
            self.assertEqual((report.pointer_snapshot_id, report.actions), (B, ()))
        self.assertEqual(state(h), before)
        self.assert_settled(h, B)

    def test_publish_retry_after_an_unfinalized_activation_is_a_replay(self):
        for how in AFTER_ACTIVATION:
            with self.subTest(how=how):
                h = self.after_activation(how)
                h.clock.advance(seconds=30)
                result = fresh(h).publish(RUN_B)
                self.assertEqual((result.status, result.replayed, result.activated,
                                  result.previous_snapshot_id), (PUBLISHED, True, False, A))
                self.assertEqual(pointer_bytes(h), self.new)
                self.assert_same_records(h, self.control)
                self.assert_settled(h, B)

    def test_first_publication_interrupted_after_activation_is_finalized_without_a_predecessor(self):
        h = self.interrupted(world(self), "registry finalization failed",
                             lambda publisher: publisher.publish(RUN_A))
        self.assert_pointer(h, self.old)
        self.assertEqual(h.record(A).status, VALIDATED)
        self.assertEqual(fresh(h).reconcile().pointer_snapshot_id, A)
        self.assertEqual((h.record(A).status, h.record(A).previous_snapshot_id), (PUBLISHED, None))
        self.assert_same_records(h, self.base)
        self.assert_settled(h, A)

    def test_revocation_during_the_window_wins_over_finalization(self):
        def retry(publisher):
            with self.assertRaises(PublicationBlocked):
                publisher.publish(RUN_B)
        for name, converge in (("reconcile", lambda publisher: publisher.reconcile()),
                               ("publish retry", retry)):
            with self.subTest(converge=name):
                h = self.after_activation("registry finalization failed")
                h.authority.revoke("test_publisher", "CDN_DISTRIBUTION")
                converge(fresh(h))
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual(h.record(B).status, REVOKED)
                self.assertFalse([path for path in h.files() if B in path])
                self.assert_settled(h, None)

    def test_other_operations_entering_the_window_reconcile_before_they_act(self):
        table = {
            "enforce": (lambda p: p.enforce(), B, {A: SUPERSEDED, B: PUBLISHED}),
            "revoke the new snapshot": (lambda p: p.revoke(B, reason=REASON), None,
                                        {A: SUPERSEDED, B: REVOKED}),
            "revoke the old snapshot": (lambda p: p.revoke(A, reason=REASON), B,
                                        {A: REVOKED, B: PUBLISHED}),
            "rollback": (lambda p: p.rollback(reason=REASON), A, {A: PUBLISHED, B: SUPERSEDED}),
            "publish the next snapshot": (lambda p: p.publish(RUN_C), C,
                                          {A: SUPERSEDED, B: SUPERSEDED, C: PUBLISHED}),
        }
        for name, (operation, live, statuses) in table.items():
            with self.subTest(operation=name):
                h = self.after_activation("registry finalization failed")
                h.clock.advance(minutes=5)
                operation(fresh(h))
                self.assertEqual({snapshot_id: h.record(snapshot_id).status
                                  for snapshot_id in records(h)}, statuses)
                self.assert_pointer(h, *([None] if live is None else
                                         [pointer_of(h.record(live))]))
                if statuses[A] == REVOKED:
                    self.assertFalse([path for path in h.files() if A in path])
                if live == C:
                    self.assertEqual(h.record(C).previous_snapshot_id, B)
                self.assert_settled(h, live)

    def test_revoke_in_the_window_with_a_failing_reconcile_never_strands_the_previous_snapshot(self):
        window = self.after_activation("registry finalization failed")
        clean = fresh(clone(self, window))
        clean.revoke(B, reason=REASON)
        timeline = clean.storage.timeline
        reconciliation = timeline[:timeline.index(("registry", ("get", 1)))]
        self.assertIn(("registry", ("update", 1)), reconciliation)
        for store, step in reconciliation:
            with self.subTest(store=store, step=step):
                h = clone(self, window)
                try:
                    fresh(h, **{f"{store}_plan": {step: "before"}}).revoke(B, reason=REASON)
                except InjectedFault:
                    pass
                self.assert_pointer(h, self.new, None)
                self.assertEqual(fresh(h).revoke(B, reason=REASON).status, REVOKED)
                fresh(h).reconcile()
                self.assertEqual((h.record(B).status, h.record(A).status), (REVOKED, SUPERSEDED))
                self.assert_settled(h, None)

    def test_SNAP_08_publish_interrupted_at_every_storage_and_registry_call(self):
        def check(h, outcome):
            self.assert_pointer(h, self.old, self.new)
            self.assert_free(h)
            moved = pointer_bytes(h) == self.new
            record = h.record(B)
            if outcome is not None:
                self.assertEqual((outcome.status, moved), (PUBLISHED, True))
            if moved:
                self.assertEqual(record.activation["kind"], "publish")
            if record is not None:
                h.clock.advance(seconds=30)  # a resumed publication keeps its pinned times
            retry = fresh(h).publish(RUN_B)
            self.assertEqual((retry.status, retry.activated, retry.replayed),
                             (PUBLISHED, not moved, moved))
            self.assertEqual(h.files(), self.control.files())
            self.assertEqual((h.record(B).previous_snapshot_id, h.record(A).status,
                              h.record(A).superseded_by), (A, SUPERSEDED, B))
            self.assert_settled(h, B)

        self.assertIn(("storage", ("replace", 1)), self.clean.storage.timeline)
        self.assertIn(("registry", ("create", 1)), self.clean.storage.timeline)
        self.each_fault(self.base, self.clean, lambda publisher: publisher.publish(RUN_B), check)

    def test_reconcile_interrupted_at_every_call_is_completed_by_the_next_reconcile(self):
        window = self.after_activation("registry finalization failed")
        control = clone(self, window)
        clean = fresh(control)
        clean.reconcile()

        def check(h, outcome):
            self.assert_pointer(h, self.new)
            self.assert_free(h)
            fresh(h).reconcile()
            self.assert_same_records(h, control)
            self.assertEqual(h.files(), control.files())
            self.assert_settled(h, B)

        self.assertIn("update", [step[0] for _, step in clean.storage.timeline])
        self.each_fault(window, clean, lambda publisher: publisher.reconcile(), check)


class InterruptedRollback(RecoveryCase):
    """Rollback from a live B to the superseded A, interrupted."""

    def setUp(self):
        self.base = world(self, 2)
        self.control = clone(self, self.base)
        self.clean = fresh(self.control)
        self.clean.rollback(reason=REASON)
        self.old, self.new = pointer_bytes(self.base), pointer_bytes(self.control)

    def test_reconcile_finalizes_a_rollback_interrupted_after_the_pointer_swap(self):
        self.assertEqual(self.new, pointer_of(self.base.record(A)))
        for how in AFTER_ACTIVATION:
            with self.subTest(how=how):
                h = self.interrupted(self.base, how, lambda p: p.rollback(reason=REASON))
                self.assert_pointer(h, self.new)
                self.assertEqual((h.record(A).status, h.record(A).activation["kind"],
                                  h.record(B).status), (SUPERSEDED, "rollback", PUBLISHED))
                self.assert_free(h)
                report = fresh(h).reconcile()
                self.assertEqual(report.pointer_snapshot_id, A)
                self.assertTrue([action for action in report.actions
                                 if A in action and PUBLISHED in action], report.actions)
                self.assertEqual((h.record(A).status, h.record(B).status,
                                  h.record(B).superseded_by), (PUBLISHED, SUPERSEDED, A))
                self.assert_same_records(h, self.control)
                self.assertEqual(fresh(h).reconcile().actions, ())
                self.assert_settled(h, A)

    def test_SNAP_08_rollback_interrupted_at_every_storage_and_registry_call(self):
        def check(h, outcome):
            self.assert_pointer(h, self.old, self.new)
            self.assert_free(h)
            moved = pointer_bytes(h) == self.new
            if outcome is not None:
                self.assertEqual((outcome.status, moved), (PUBLISHED, True))
            if moved:
                self.assertEqual(h.record(A).activation["kind"], "rollback")
                fresh(h).reconcile()
            else:
                self.assertEqual(h.record(B).status, PUBLISHED)
                self.assertEqual(fresh(h).rollback(reason=REASON).status, PUBLISHED)
            self.assertEqual(h.files(), self.control.files())
            self.assertEqual((h.record(A).status, h.record(B).status, h.record(B).superseded_by),
                             (PUBLISHED, SUPERSEDED, A))
            self.assert_settled(h, A)

        self.assertIn(("storage", ("replace", 1)), self.clean.storage.timeline)
        self.each_fault(self.base, self.clean, lambda p: p.rollback(reason=REASON), check)

    def test_repeating_an_interrupted_rollback_with_its_target_converges(self):
        for how in AFTER_ACTIVATION:
            with self.subTest(how=how):
                h = self.interrupted(self.base, how, lambda p: p.rollback(A, reason=REASON))
                try:
                    again = fresh(h).rollback(A, reason=REASON)
                except RollbackRefused:
                    again = None  # refusing a target that is already live is a legitimate answer
                self.assertIn(again and again.status, (None, PUBLISHED))
                self.assert_pointer(h, self.new)
                self.assertEqual((h.record(A).status, h.record(B).status), (PUBLISHED, SUPERSEDED))
                self.assert_settled(h, A)

    def test_repeating_an_interrupted_default_rollback_does_not_roll_back_twice(self):
        base = world(self, 3)
        control = clone(self, base)
        self.assertEqual(fresh(control).rollback(reason=REASON).snapshot_id, B)
        h = self.interrupted(base, "pointer readback failed", lambda p: p.rollback(reason=REASON))
        self.assert_pointer(h, pointer_bytes(control))
        try:
            fresh(h).rollback(reason=REASON)
        except RollbackRefused:
            pass
        self.assert_pointer(h, pointer_bytes(control))
        self.assertEqual({snapshot_id: h.record(snapshot_id).status for snapshot_id in (A, B, C)},
                         {A: SUPERSEDED, B: PUBLISHED, C: SUPERSEDED})
        self.assert_settled(h, B)


class InterruptedWithdrawal(RecoveryCase):
    """Revocation of the live B (A stays superseded), interrupted."""

    def setUp(self):
        self.base = world(self, 2)
        self.control = clone(self, self.base)
        self.clean = fresh(self.control)
        self.clean.revoke(B, reason=REASON)
        self.old = pointer_bytes(self.base)

    def assert_withdrawn(self, h):
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.files(), self.control.files())
        self.assertFalse([path for path in h.files() if B in path])
        # No automatic fallback: the older snapshot is not republished by a withdrawal.
        self.assertEqual((h.record(B).status, h.record(A).status), (REVOKED, SUPERSEDED))
        self.assert_settled(h, None)

    def test_revoke_interrupted_at_every_storage_and_registry_call_is_completed(self):
        def check(h, outcome):
            # While the pointer is there its version is complete: artifacts go only after it.
            self.assert_pointer(h, self.old, None)
            self.assert_free(h)
            removed = pointer_bytes(h) is None
            if outcome is not None:
                self.assertEqual((outcome.status, removed), (REVOKED, True))
            left = [path for path in h.files() if B in path]
            if [path for path in left if path.endswith("manifest.json")]:
                self.assertEqual(len(left), 3)  # the manifest goes first: no version loads half
            completions = {"repeated revoke": lambda p: p.revoke(B, reason=REASON)}
            if removed:
                self.assertEqual(h.record(B).withdrawal["target_status"], REVOKED)
            if h.record(B).withdrawal:  # once the intent is durable, reconcile alone finishes it
                completions["reconcile"] = lambda p: p.reconcile()
            for name, complete in completions.items():
                with self.subTest(completed_by=name):
                    twin = clone(self, h)
                    complete(fresh(twin))
                    self.assert_withdrawn(twin)

        self.assertEqual([step[0] for _, step in self.clean.storage.timeline].count("delete"), 4)
        self.each_fault(self.base, self.clean, lambda p: p.revoke(B, reason=REASON), check)

    def test_next_publication_completes_a_takedown_that_was_interrupted(self):
        def manifest_removed(publisher):
            publisher.storage.plan[("delete", 2)] = "after"

        def completion_not_recorded(publisher):
            publisher.registry.refuse = lambda method, *args: method == "update" and bool(
                (args[0].withdrawal or {}).get("takedown_completed_at"))

        for interrupt, left in ((manifest_removed, 2), (completion_not_recorded, 0)):
            with self.subTest(interrupted=interrupt.__name__):
                h = clone(self, self.base)
                publisher = fresh(h)
                interrupt(publisher)
                with self.assertRaises(InjectedFault):
                    publisher.revoke(B, reason=REASON)
                self.assertEqual(len(h.files()), len(self.control.files()) + left)
                self.assertTrue(h.publisher.status()["records"][B]["takedown_pending"])
                self.assertEqual(fresh(h).publish(RUN_C).status, PUBLISHED)
                self.assertFalse([path for path in h.files() if B in path])
                self.assertEqual((h.record(B).status, h.record(C).previous_snapshot_id),
                                 (REVOKED, None))
                self.assert_settled(h, C)

    def revocation_interrupted_before_the_status_change(self, h, snapshot_id):
        publisher = fresh(h)
        publisher.registry.refuse = (
            lambda method, *args: method == "update" and args[0].status == REVOKED)
        with self.assertRaises(InjectedFault):
            publisher.revoke(snapshot_id, reason=REASON)
        self.assertEqual(h.record(snapshot_id).withdrawal["target_status"], REVOKED)
        self.assertNotEqual(h.record(snapshot_id).status, REVOKED)

    def test_live_snapshot_with_a_pending_revocation_intent_is_withdrawn_by_the_next_operation(self):
        operations = {"reconcile": lambda p: p.reconcile(), "enforce": lambda p: p.enforce(),
                      "publish": lambda p: p.publish(RUN_C),
                      "rollback": lambda p: p.rollback(A, reason=REASON)}
        for name, operation in operations.items():
            with self.subTest(next_operation=name):
                h = clone(self, self.base)
                with self.assertRaises(InjectedFault):
                    fresh(h, {("delete", 1): "before"}).revoke(B, reason=REASON)
                self.assert_pointer(h, self.old)
                operation(fresh(h))
                self.assertEqual(h.record(B).status, REVOKED)
                self.assertFalse([path for path in h.files() if B in path])
                self.assertNotEqual((h.pointer() or {}).get("snapshot_id"), B)

    def test_pending_revocation_intent_wins_for_a_snapshot_that_is_not_live(self):
        with self.subTest(snapshot="superseded, then rolled back to"):
            h = clone(self, self.base)
            self.revocation_interrupted_before_the_status_change(h, A)
            fresh(h).reconcile()
            try:
                fresh(h).rollback(A, reason=REASON)
            except RollbackRefused:
                pass
            self.assertEqual(h.pointer()["snapshot_id"], B)
            self.assertNotEqual(h.record(A).status, PUBLISHED)
        with self.subTest(snapshot="validated, then published again"):
            h = clone(self, self.base)
            with self.assertRaises(InjectedFault):
                fresh(h, {("replace", 1): "before"}).publish(RUN_C)
            self.assertEqual(h.record(C).status, VALIDATED)
            self.revocation_interrupted_before_the_status_change(h, C)
            fresh(h).reconcile()
            try:
                fresh(h).publish(RUN_C)
            except PublicationBlocked:
                pass
            self.assertEqual(h.pointer()["snapshot_id"], B)
            self.assertNotEqual(h.record(C).status, PUBLISHED)
        # Control: without the intent the same snapshot is restorable.
        self.assertEqual(fresh(clone(self, self.base)).rollback(A, reason=REASON).snapshot_id, A)

    def test_enforcement_withdrawal_interrupted_after_the_pointer_removal_reaches_its_target(self):
        def unverified(h):
            h.authority.fail = RuntimeError("authority unavailable")

        def denied(h):
            h.authority.revoke("test_publisher", "PUBLIC_LISTINGS")

        base = world(self, 1)
        for name, arrange, target in (("unverified", unverified, SUPERSEDED),
                                      ("denied", denied, REVOKED)):
            with self.subTest(answer=name):
                h = clone(self, base)
                arrange(h)
                publisher = fresh(h)
                publisher.registry.refuse = (
                    lambda method, *args: method == "update" and args[0].status == target)
                with self.assertRaises(InjectedFault):
                    publisher.enforce()
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual((h.record(A).status, h.record(A).withdrawal["target_status"]),
                                 (PUBLISHED, target))
                self.assert_free(h)
                report = fresh(h).reconcile()
                self.assertTrue([action for action in report.actions if target in action])
                self.assertEqual(h.record(A).status, target)
                self.assert_settled(h, None)
                self.assertEqual(fresh(h).reconcile().actions, ())
                if target == REVOKED:
                    self.assertEqual(h.files(), {})
                else:  # nothing was taken down: the snapshot is restorable once rights are confirmed
                    self.assertEqual(len(h.files()), 3)
                    h.authority.fail = None
                    self.assertEqual(fresh(h).rollback(A, reason=REASON).status, PUBLISHED)
                    self.assert_pointer(h, pointer_bytes(base))
                    self.assert_settled(h, A)


class ReconcileRefusals(RecoveryCase):
    """States no protocol step produces: reconcile refuses and changes nothing."""

    def setUp(self):
        self.base = world(self, 2)

    def stopped_before_activation(self, h):
        def stop(run_id, number):
            if number == 2:
                raise PublicationBlocked("stopped before activation")
        h.gold.before_load = stop
        with self.assertRaises(PublicationBlocked):
            fresh(h).publish(RUN_C)
        h.gold.before_load = None

    def unregistered(self, h):
        return EXPORTER.pointer_bytes("gold_" + "0" * 32, utc_micros(h.record(B).published_at),
                                      utc_micros(h.record(B).expires_at))

    def other_digest(self, h):
        return pointer_of(h.record(B), shift_us=1000)

    def not_a_pointer(self, h):
        return b'{"snapshot_id":"' + B.encode() + b'"}'

    def validating(self, h):
        with self.assertRaises(InjectedFault):
            fresh(h, {("create", 1): "before"}).publish(RUN_C)
        return self.named(h, C, VALIDATING)

    def validated_without_intent(self, h):
        self.stopped_before_activation(h)
        self.assertIsNone(h.record(C).activation)
        return self.named(h, C, VALIDATED)

    def failed(self, h):
        with self.assertRaises(ArtifactIntegrityError):
            fresh(h, {("create", 1): "corrupt"}).publish(RUN_C)
        return self.named(h, C, FAILED)

    def expired(self, h):
        self.stopped_before_activation(h)
        h.clock.advance(hours=49)
        with self.assertRaises(PublicationBlocked):
            fresh(h).publish(RUN_C)
        return self.named(h, C, EXPIRED)

    def superseded(self, h):
        return self.named(h, A, SUPERSEDED)

    def named(self, h, snapshot_id, status):
        self.assertEqual(h.record(snapshot_id).status, status)
        return pointer_of(h.record(snapshot_id))

    def test_pointer_written_outside_the_protocol_is_refused_and_nothing_changes(self):
        for build in (self.unregistered, self.other_digest, self.not_a_pointer, self.validating,
                      self.validated_without_intent, self.failed, self.expired, self.superseded):
            with self.subTest(pointer=build.__name__):
                h = clone(self, self.base)
                plant(h, build(h))
                before = state(h)
                operations = every_operation(fresh(h))
                for name in ("reconcile", "publish other", "rollback"):
                    with self.subTest(operation=name), self.assertRaises(RegistryInconsistent):
                        operations[name]()
                self.assertEqual(state(h), before)
                self.assert_free(h)
                plant(h, pointer_of(h.record(B)))  # control: the registered pointer is accepted
                report = fresh(h).reconcile()
                self.assertEqual((report.pointer_snapshot_id, report.actions), (B, ()))
                self.assertEqual(records(h), before[1])

    def test_published_snapshot_without_pointer_or_withdrawal_intent_is_refused(self):
        def withdrawn_and_restored_earlier(h):
            fresh(h).rollback(reason=REASON)
            h.authority.fail = RuntimeError("authority unavailable")
            self.assertEqual([result.status for result in fresh(h).enforce()], [SUPERSEDED])
            h.authority.fail = None
            fresh(h).rollback(A, reason=REASON)  # that completed intent excuses no later loss
            return A

        for name, arrange in (("never withdrawn", lambda h: B),
                              ("withdrawn and restored earlier", withdrawn_and_restored_earlier)):
            with self.subTest(snapshot=name):
                h = clone(self, self.base)
                live = arrange(h)
                self.assert_settled(h, live)
                plant(h, None)
                before = state(h)
                operations = every_operation(fresh(h))
                for operation in ("reconcile", "publish other"):
                    with self.subTest(operation=operation), self.assertRaises(RegistryInconsistent):
                        operations[operation]()
                self.assertEqual(state(h), before)
                self.assert_free(h)
                # The documented exit: revoke the stranded snapshot, then publish a new one.
                self.assertEqual(fresh(h).revoke(live, reason=REASON).status, REVOKED)
                self.assert_settled(h, None)
                h.clock.advance(minutes=5)
                self.assertEqual(fresh(h).publish(RUN_C).status, PUBLISHED)
                self.assert_settled(h, C)

    def test_pointer_naming_a_revoked_snapshot_is_removed(self):
        h = world(self, 1)
        pointer = pointer_bytes(h)
        fresh(h).revoke(A, reason=REASON)
        self.assertEqual(fresh(h).reconcile().actions, ())
        plant(h, pointer)
        report = fresh(h).reconcile()
        self.assertEqual(report.pointer_snapshot_id, None)
        self.assertTrue([action for action in report.actions if A in action], report.actions)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(A).status, REVOKED)
        self.assertEqual(fresh(h).reconcile().actions, ())
        self.assert_settled(h, None)

    def test_corrupt_unrelated_record_blocks_reconcile_but_never_a_revocation(self):
        h = clone(self, self.base)
        (h.control / "records" / f"{A}.json").write_bytes(b"{")
        with self.assertRaises(RegistryConflict):
            h.registry.list()
        for name in ("reconcile", "publish other"):
            with self.subTest(operation=name), self.assertRaises(RegistryConflict):
                every_operation(fresh(h))[name]()
        self.assert_pointer(h, pointer_bytes(self.base))
        self.assert_free(h)
        self.assertEqual(fresh(h).revoke(B, reason=REASON).status, REVOKED)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(B).status, REVOKED)
        self.assertFalse([path for path in h.files() if B in path])
        self.assert_free(h)

    def test_revocation_is_not_blocked_by_an_unparseable_pointer(self):
        h = clone(self, self.base)
        plant(h, b"{")
        with self.assertRaises(RegistryInconsistent):
            fresh(h).reconcile()
        fresh(h).revoke(B, reason=REASON)
        self.assertEqual(h.record(B).status, REVOKED)
        self.assertFalse([path for path in h.files() if B in path])
        self.assert_free(h)

    def test_reconcile_does_not_reuse_a_rollback_intent_that_was_already_completed(self):
        h = clone(self, self.base)
        fresh(h).rollback(reason=REASON)
        restored = pointer_bytes(h)
        h.clock.advance(minutes=5)
        fresh(h).publish(RUN_C)
        self.assertEqual({sid: h.record(sid).status for sid in (A, C)},
                         {A: SUPERSEDED, C: PUBLISHED})
        plant(h, restored)
        before = state(h)
        with self.assertRaises(RegistryInconsistent):
            fresh(h).reconcile()
        self.assertEqual(state(h), before)


class GuardOwnership(RecoveryCase):
    def setUp(self):
        self.base = world(self, 1)
        self.control = clone(self, self.base)
        self.clean = fresh(self.control)
        self.clean.publish(RUN_B)
        self.old, self.new = pointer_bytes(self.base), pointer_bytes(self.control)

    def test_second_publisher_inside_the_critical_section_is_refused(self):
        def gold_hook(h, number, intrude):
            h.gold.before_load = lambda run_id, count: count == number and intrude()

        def authority_hook(h, number, intrude):
            h.authority.before_evaluate = lambda count: count == number and intrude()

        for name, install, number in (("first Gold read", gold_hook, 1),
                                      ("Gold re-read before activation", gold_hook, 2),
                                      ("authorization of the intent", authority_hook, 1),
                                      ("authorization of the activation", authority_hook, 4)):
            with self.subTest(inside=name):
                h, seen = clone(self, self.base), {}

                def intrude():
                    seen["holder"] = owner(h)["holder"]
                    before = state(h)
                    for operation, call in every_operation(fresh(h)).items():
                        try:
                            seen[operation] = call()
                        except Exception as refused:
                            seen[operation] = refused
                    seen["unchanged"] = state(h) == before
                install(h, number, intrude)
                result = fresh(h).publish(RUN_B)
                self.assertEqual(seen.pop("holder"), f"publish:{B}")
                self.assertTrue(seen.pop("unchanged"))
                self.assertEqual(len(seen), 6)
                self.assertEqual({operation: type(answer) for operation, answer in seen.items()},
                                 {operation: PublisherBusy for operation in seen})
                self.assertEqual((result.status, result.activated), (PUBLISHED, True))
                self.assertEqual(h.files(), self.control.files())
                self.assert_settled(h, B)

    def test_guard_of_a_dead_owner_blocks_everything_until_the_exact_force_release(self):
        h = clone(self, self.base)
        h.guard.acquire(f"publish:{B}")
        exact = evidence(h)
        self.assertEqual(h.publisher.status()["guard_holder"], f"publish:{B}")
        self.assert_busy(h)
        at = h.clock.at
        h.clock.advance(days=400)  # ownership never expires
        self.assert_busy(h)
        h.clock.at = at
        for name, wrong in (("generation", {"generation": exact["generation"] + 1}),
                            ("earlier generation", {"generation": exact["generation"] - 1}),
                            ("token", {"token": "0" * 32}), ("holder", {"holder": "publish"}),
                            ("confirmation", {"confirmation": "probably terminated"})):
            with self.subTest(wrong=name), self.assertRaises(OwnershipLost):
                h.guard.force_release(**{**exact, **wrong})
        self.assert_busy(h)
        self.assertEqual(state(h), state(self.base))
        h.guard.force_release(**exact)
        self.assertEqual(h.guard.inspect(), {"resource": "publisher", "owner": None,
                                             "generation": exact["generation"]})
        self.assertEqual(fresh(h).reconcile().actions, ())
        self.assertEqual(fresh(h).publish(RUN_B).status, PUBLISHED)
        self.assertEqual(h.guard.inspect()["generation"], exact["generation"] + 2)
        self.assertEqual(h.files(), self.control.files())
        self.assert_settled(h, B)

    def test_ownership_lost_between_staging_and_activation_never_touches_the_pointer(self):
        h = clone(self, self.base)
        publisher = fresh(h)
        h.gold.before_load = lambda run_id, count: count == 2 and h.guard.force_release(**evidence(h))
        with self.assertRaises(OwnershipLost):
            publisher.publish(RUN_B)
        self.assertNotIn("replace", [method for method, _ in publisher.storage.log])
        self.assert_pointer(h, self.old)
        self.assertEqual((h.record(B).status, h.record(B).activation, h.record(A).status),
                         (VALIDATED, None, PUBLISHED))
        self.assert_free(h)
        h.gold.before_load = None
        self.assertEqual(fresh(h).publish(RUN_B).status, PUBLISHED)
        self.assertEqual(h.files(), self.control.files())
        self.assert_settled(h, B)

    def test_publish_stops_at_every_call_where_ownership_passes_to_another_publisher(self):
        steps = self.clean.storage.timeline
        swap = steps.index(("storage", ("replace", 1)))

        def check(h, step):
            self.assert_pointer(h, self.old, self.new)
            if steps.index(step) < swap:
                self.assertEqual(pointer_bytes(h), self.old)
            self.assertEqual(fresh(h).publish(RUN_B).status, PUBLISHED)
            self.assertEqual(h.files(), self.control.files())
            self.assert_settled(h, B)

        self.each_takeover(self.base, steps, lambda p: p.publish(RUN_B), check)

    def test_rollback_stops_at_every_call_where_ownership_passes_to_another_publisher(self):
        base = world(self, 2)
        control = clone(self, base)
        clean = fresh(control)
        clean.rollback(reason=REASON)
        old, new = pointer_bytes(base), pointer_bytes(control)
        steps = clean.storage.timeline
        swap = steps.index(("storage", ("replace", 1)))

        def check(h, step):
            self.assert_pointer(h, old, new)
            if steps.index(step) < swap:
                self.assertEqual(pointer_bytes(h), old)
                fresh(h).rollback(reason=REASON)
            else:
                fresh(h).reconcile()
            self.assertEqual(h.files(), control.files())
            self.assert_settled(h, A)

        self.each_takeover(base, steps, lambda p: p.rollback(reason=REASON), check)

    def test_revoke_and_takedown_stop_at_every_call_where_ownership_passes_to_another_publisher(self):
        base = world(self, 2)
        control = clone(self, base)
        clean = fresh(control)
        clean.revoke(B, reason=REASON)
        steps = clean.storage.timeline
        removal = steps.index(("storage", ("delete", 1)))

        def check(h, step):
            self.assert_pointer(h, pointer_bytes(base), None)
            if steps.index(step) < removal:
                self.assertEqual(pointer_bytes(h), pointer_bytes(base))
            self.assertEqual(fresh(h).revoke(B, reason=REASON).status, REVOKED)
            self.assertEqual(h.files(), control.files())
            self.assert_settled(h, None)

        self.assertEqual([step[0] for _, step in steps[removal:]].count("delete"), 4)
        self.each_takeover(base, steps, lambda p: p.revoke(B, reason=REASON), check)

    def test_pointer_cas_refuses_a_publisher_when_the_pointer_changed_under_it(self):
        foreign = EXPORTER.pointer_bytes("gold_" + "0" * 32,
                                         utc_micros(self.base.record(A).published_at),
                                         utc_micros(self.base.record(A).expires_at))
        for name, base, run, sid in (("over a live snapshot", self.base, RUN_B, B),
                                     ("first publication", world(self), RUN_A, A)):
            with self.subTest(case=name):
                h = clone(self, base)
                before = pointer_bytes(h)
                publisher = fresh(h)
                publisher.storage.hooks[("replace", 1)] = lambda: plant(h, foreign)
                with self.assertRaises(ConcurrentPointerChange):
                    publisher.publish(run)
                self.assertEqual(pointer_bytes(h), foreign)
                record = h.record(sid)
                self.assertEqual((record.status, record.activation["kind"]), (VALIDATED, "publish"))
                self.assertEqual([call for call in publisher.storage.log if call[0] == "replace"],
                                 [("replace", KEY)])
                self.assert_free(h)
                with self.assertRaises(RegistryInconsistent):
                    fresh(h).reconcile()
                plant(h, before)
                self.assertEqual(fresh(h).publish(run).status, PUBLISHED)
                self.assert_settled(h, sid)

    def test_pointer_cas_serializes_a_publisher_that_bypassed_the_guard(self):
        h = clone(self, self.base)
        earlier = support.FixedClock(h.clock.at - timedelta(minutes=1))
        rogue = h.new_publisher(
            storage=LocalSnapshotStorage(h.site), registry=LocalPublicationRegistry(h.control),
            guard=LocalPublisherGuard.provision(h.root / "second-guard", clock=earlier),
            clock=earlier)
        publisher, seen = fresh(h), []
        publisher.storage.hooks[("replace", 1)] = lambda: seen.append(rogue.publish(RUN_C))
        with self.assertRaises(ConcurrentPointerChange):
            publisher.publish(RUN_B)
        self.assertEqual((seen[0].status, seen[0].activated), (PUBLISHED, True))
        self.assert_pointer(h, pointer_of(h.record(C)))
        self.assertEqual({sid: h.record(sid).status for sid in (A, B, C)},
                         {A: SUPERSEDED, B: VALIDATED, C: PUBLISHED})
        self.assertEqual(h.record(B).activation["kind"], "publish")
        self.assert_settled(h, C)
        result = fresh(h).publish(RUN_B)
        self.assertEqual((result.status, result.previous_snapshot_id), (PUBLISHED, C))
        self.assertEqual({path: data for path, data in h.files().items() if C not in path},
                         self.control.files())
        self.assert_settled(h, B)


class UnknownPointerWrite(RecoveryCase):
    """A pointer write that raised: landed, dead, or not known."""

    CASES = {"publish": (1, lambda p: p.publish(RUN_B), ("replace", 1), f"publish:{B}"),
             "rollback": (2, lambda p: p.rollback(reason=REASON), ("replace", 1), "rollback"),
             "revoke": (2, lambda p: p.revoke(B, reason=REASON), ("delete", 1), f"revoke:{B}")}

    def each_case(self, check):
        for name, (live, attempt, write, holder) in self.CASES.items():
            with self.subTest(operation=name):
                base = world(self, live)
                control = clone(self, base)
                attempt(fresh(control))
                check(base, control, attempt, write, holder,
                      control.pointer() and control.pointer()["snapshot_id"])

    def test_write_that_landed_is_completed_in_the_same_call(self):
        def check(base, control, attempt, write, holder, live):
            for settled in (True, False):
                with self.subTest(settled_writes=settled):
                    h = clone(self, base)
                    result = attempt(fresh(h, {write: "after"}, settled_writes=settled))
                    self.assertEqual(result.status, control.record(result.snapshot_id).status)
                    self.assertTrue(result.activated)
                    self.assertEqual(h.files(), control.files())
                    self.assert_same_records(h, control)
                    self.assert_settled(h, live)
        self.each_case(check)

    def test_write_that_failed_on_settled_storage_is_reported_and_retried(self):
        def check(base, control, attempt, write, holder, live):
            h = clone(self, base)
            with self.assertRaisesRegex(InjectedFault, f"before {write[0]}"):
                attempt(fresh(h, {write: "before"}))
            self.assert_pointer(h, pointer_bytes(base))
            self.assert_free(h)
            attempt(fresh(h))
            self.assertEqual(h.files(), control.files())
            self.assert_settled(h, live)
        self.each_case(check)

    def test_unreadable_outcome_on_settled_storage_reports_the_write_failure(self):
        def check(base, control, attempt, write, holder, live):
            h = clone(self, base)
            publisher = fresh(h, {write: "before"})
            storage = publisher.storage
            storage.hooks[write] = lambda: storage.plan.update(
                {("read", storage.counts.get("read", 0) + 1): "before"})
            with self.assertRaisesRegex(InjectedFault, f"before {write[0]}"):
                attempt(publisher)
            self.assert_pointer(h, pointer_bytes(base))
            self.assert_free(h)
        self.each_case(check)

    def test_unsettled_write_keeps_the_guard_until_an_operator_releases_it(self):
        def check(base, control, attempt, write, holder, live):
            h = clone(self, base)
            with self.assertRaises(UnsettledWrite):
                attempt(fresh(h, {write: "before"}, settled_writes=False))
            self.assert_pointer(h, pointer_bytes(base))
            self.assertEqual(h.publisher.status()["guard_holder"], holder)
            self.assert_busy(h)
            h.clock.advance(days=1)  # no timeout ever settles the write
            self.assert_busy(h)
            h.clock.advance(days=-1)
            h.guard.force_release(**evidence(h))
            fresh(h).reconcile()
            self.assert_pointer(h, pointer_bytes(base), pointer_bytes(control))
            attempt(fresh(h))
            self.assertEqual(h.files(), control.files())
            self.assert_settled(h, live)
        self.each_case(check)

    def test_unsettled_write_that_lands_late_is_finalized_by_reconcile(self):
        def check(base, control, attempt, write, holder, live):
            h = clone(self, base)
            with self.assertRaises(UnsettledWrite):
                attempt(fresh(h, {write: "before"}, settled_writes=False))
            plant(h, pointer_bytes(control))
            self.assert_busy(h)
            h.guard.force_release(**evidence(h))
            self.assertTrue(fresh(h).reconcile().actions)
            self.assertEqual(h.files(), control.files())
            self.assertEqual({sid: h.record(sid).status for sid in records(h)},
                             {sid: control.record(sid).status for sid in records(control)})
            self.assertEqual(fresh(h).reconcile().actions, ())
            self.assert_settled(h, live)
        self.each_case(check)

    def test_unsettled_pointer_removal_by_a_denial_sweep_keeps_the_guard(self):
        cases = {"enforce": (1, lambda p: p.enforce(), "enforce"),
                 "publish": (1, lambda p: p.publish(RUN_B), f"publish:{B}"),
                 "rollback": (2, lambda p: p.rollback(reason=REASON), "rollback")}
        for name, (live, attempt, holder) in cases.items():
            with self.subTest(operation=name):
                h = world(self, live)
                before = pointer_bytes(h)
                h.authority.revoke("test_publisher", "PUBLIC_LISTINGS")
                with self.assertRaises(UnsettledWrite):
                    attempt(fresh(h, {("delete", 1): "before"}, settled_writes=False))
                self.assert_pointer(h, before)
                self.assertEqual(h.publisher.status()["guard_holder"], holder)
                self.assert_busy(h)

    def test_late_pointer_of_a_revoked_candidate_leaves_the_displaced_snapshot_restorable(self):
        base = world(self, 1)
        h = clone(self, base)
        with self.assertRaises(UnsettledWrite):
            fresh(h, {("replace", 1): "before"}, settled_writes=False).publish(RUN_B)
        h.guard.force_release(**evidence(h))
        self.assertEqual(fresh(h).revoke(B, reason=REASON).status, REVOKED)
        self.assert_settled(h, A)
        plant(h, pointer_of(h.record(B)))  # the unsettled write lands after all
        fresh(h).reconcile()
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.record(B).status, h.record(A).status), (REVOKED, SUPERSEDED))
        self.assert_settled(h, None)
        self.assertEqual(fresh(h).rollback(A, reason=REASON).status, PUBLISHED)
        self.assert_pointer(h, pointer_bytes(base))
        self.assert_settled(h, A)

    def test_late_pointer_never_overrides_a_pending_revocation_intent(self):
        cases = {"publication candidate": (1, lambda p: p.publish(RUN_B), B),
                 "rollback target": (2, lambda p: p.rollback(reason=REASON), A)}
        for name, (live, attempt, sid) in cases.items():
            with self.subTest(snapshot=name):
                h = world(self, live)
                before = pointer_bytes(h)
                with self.assertRaises(UnsettledWrite):
                    attempt(fresh(h, {("replace", 1): "before"}, settled_writes=False))
                h.guard.force_release(**evidence(h))
                publisher = fresh(h)
                publisher.registry.refuse = (
                    lambda method, *args: method == "update" and args[0].status == REVOKED)
                with self.assertRaises(InjectedFault):
                    publisher.revoke(sid, reason=REASON)
                self.assertEqual(h.record(sid).withdrawal["target_status"], REVOKED)
                self.assert_pointer(h, before)
                plant(h, pointer_of(h.record(sid)))  # the unsettled write lands after all
                fresh(h).reconcile()
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual(h.record(sid).status, REVOKED)
                self.assert_settled(h, None)


class GuardRelease(RecoveryCase):
    def setUp(self):
        self.base = world(self, 1)

    def test_guard_is_released_after_every_kind_of_failure(self):
        def gold_not_ready(h, p):
            h.gold.ready[RUN_B] = False
            p.publish(RUN_B)

        def gold_unreadable(h, p):
            h.gold.before_load = raising(RuntimeError("driver"))
            p.publish(RUN_B)

        def gold_changed_after_staging(h, p):
            staged = h.gold.snapshots[RUN_B]
            h.gold.before_load = lambda run_id, count: count == 2 and h.gold.add(
                support.with_cards(staged, staged.jobs[:-1]))
            p.publish(RUN_B)

        def right_denied(h, p):
            h.authority.revoke("test_publisher", "PUBLIC_JSON_REDISTRIBUTION")
            p.publish(RUN_B)

        def authority_unavailable(h, p):
            h.authority.fail = RuntimeError("authority unavailable")
            p.publish(RUN_B)

        def corrupt_upload(h, p):
            p.storage.plan[("create", 1)] = "corrupt"
            p.publish(RUN_B)

        def pointer_changed(h, p):
            p.storage.hooks[("replace", 1)] = lambda: plant(h, None)
            p.publish(RUN_B)

        def pointer_missing(h, p):
            plant(h, None)
            p.reconcile()

        def record_corrupt(h, p):
            (h.control / "records" / f"{A}.json").write_bytes(b"{")
            p.publish(RUN_B)

        def no_rollback_target(h, p):
            p.rollback(reason=REASON)

        def unknown_snapshot(h, p):
            p.revoke(C, reason=REASON)

        def storage_failure(h, p):
            p.storage.plan[("create", 2)] = "before"  # an 'after' fault has landed and is absorbed
            p.publish(RUN_B)

        def registry_failure(h, p):
            p.registry.plan[("update", 1)] = "before"
            p.revoke(A, reason=REASON)

        def ownership_lost(h, p):
            p.storage.hooks[("create", 1)] = lambda: h.guard.force_release(**evidence(h))
            p.publish(RUN_B)

        def interrupted_by_the_operator(h, p):
            p.storage.hooks[("create", 3)] = raising(KeyboardInterrupt())
            p.publish(RUN_B)

        def adapter_bug(h, p):
            p.storage.hooks[("read", 2)] = raising(ZeroDivisionError())
            p.publish(RUN_B)

        table = ((gold_not_ready, PublicationBlocked), (gold_unreadable, PublicationBlocked),
                 (gold_changed_after_staging, LineageConflict), (right_denied, PublicationBlocked),
                 (authority_unavailable, PublicationBlocked),
                 (corrupt_upload, ArtifactIntegrityError),
                 (pointer_changed, ConcurrentPointerChange), (pointer_missing, RegistryInconsistent),
                 (record_corrupt, RegistryConflict), (no_rollback_target, RollbackRefused),
                 (unknown_snapshot, PublicationBlocked), (storage_failure, InjectedFault),
                 (registry_failure, InjectedFault), (ownership_lost, OwnershipLost),
                 (interrupted_by_the_operator, KeyboardInterrupt), (adapter_bug, ZeroDivisionError))
        for failure, expected in table:
            with self.subTest(failure=failure.__name__):
                h, seen = clone(self, self.base), {}
                generation = h.guard.inspect()["generation"]
                publisher = fresh(h)
                publisher.storage.hooks[("read", 1)] = lambda: seen.update(owner=owner(h))
                with self.assertRaises(expected) as caught:
                    failure(h, publisher)
                self.assertIs(type(caught.exception), expected)
                self.assertIsNotNone(seen["owner"])  # the guard was held while the operation ran
                self.assertEqual(h.guard.inspect(), {"resource": "publisher", "owner": None,
                                                     "generation": generation + 1})
                h.guard.release(h.guard.acquire("next publisher"))

    def test_release_failure_never_masks_the_primary_failure(self):
        for failure in (OwnershipLost("stale or missing publisher ownership"),
                        StorageError("lock wait timed out"),
                        RuntimeError("guard store unreachable"), OSError("connection reset")):
            with self.subTest(release=type(failure).__name__):
                h = clone(self, self.base)
                with self.assertRaises(type(failure)):  # control: alone, the release failure shows
                    h.new_publisher(guard=StuckGuard(h.guard, failure)).reconcile()
                h = clone(self, self.base)
                with self.assertRaisesRegex(InjectedFault, "before create"):
                    h.new_publisher(storage=FaultyStorage(h.local, {("create", 1): "before"}),
                                    guard=StuckGuard(h.guard, failure)).publish(RUN_B)
                self.assertEqual(h.record(B).status, VALIDATING)


class ConcurrentPublishers(RecoveryCase):
    """Real threads, each with its own adapters over the same directories. Invariants only."""

    ROUNDS = 3

    def race(self, h, *jobs):
        barrier = Barrier(len(jobs))

        def attempt(run_id, clock):
            publisher = SnapshotPublisher(
                gold=support.FakeGold(*(make_gold(run) for run in RUNS)),
                authority=support.FakeAuthority(), storage=LocalSnapshotStorage(h.site),
                registry=LocalPublicationRegistry(h.control),
                guard=LocalPublisherGuard(h.control, clock=clock),
                source_policy=SYNTHETIC_SOURCE_POLICY, settings=support.settings(), clock=clock)
            barrier.wait(timeout=60)
            try:
                return publisher.publish(run_id)
            except (PublisherBusy, ConcurrentPointerChange, PublicationBlocked) as refused:
                return refused

        with ThreadPoolExecutor(len(jobs)) as pool:
            futures = [pool.submit(attempt, *job) for job in jobs]
            return [future.result(timeout=300) for future in futures]

    def test_same_snapshot_published_by_two_publishers_is_activated_once(self):
        expected = world(self, 1)
        for attempt in range(self.ROUNDS):
            with self.subTest(round=attempt):
                h = world(self)
                clock = support.FixedClock(h.clock.at)
                answers = self.race(h, (RUN_A, clock), (RUN_A, clock))
                self.assertEqual([answer.activated for answer in answers
                                  if not isinstance(answer, Exception)].count(True), 1)
                self.assertFalse([answer for answer in answers if isinstance(answer, Exception)
                                  and not isinstance(answer, PublisherBusy)])
                self.assert_pointer(h, pointer_bytes(expected))
                self.assertEqual(h.files(), expected.files())
                self.assert_settled(h, A)
                self.assertTrue(fresh(h).publish(RUN_A).replayed)

    def test_two_snapshots_published_together_leave_one_complete_live_snapshot(self):
        for attempt in range(self.ROUNDS):
            with self.subTest(round=attempt):
                h = world(self)
                later = support.FixedClock(h.clock.at + timedelta(minutes=5))
                answers = self.race(h, (RUN_A, support.FixedClock(h.clock.at)), (RUN_B, later))
                activated = [answer.snapshot_id for answer in answers
                             if not isinstance(answer, Exception) and answer.activated]
                self.assertTrue(activated)
                live = h.pointer()["snapshot_id"]
                self.assertIn(live, activated)
                self.assert_pointer(h, pointer_of(h.record(live)))
                self.assert_settled(h, live)
                self.assertEqual(fresh(h).reconcile().actions, ())


CHILD = """
import os, sys
from datetime import datetime
from pathlib import Path
from data_platform.publishing.authorization import SYNTHETIC_SOURCE_POLICY
from data_platform.publishing.guard import LocalPublisherGuard
from data_platform.publishing.publisher import SnapshotPublisher
from data_platform.publishing.registry import LocalPublicationRegistry
from data_platform.publishing.storage import LocalSnapshotStorage
from tests.publishing import support

root, operation, subject, method, number, at = sys.argv[1:7]


class Dying(support.FaultyStorage):
    def die_after(self, name):
        if (name, self.counts[name]) == (method, int(number)):
            os._exit(70)

    def create(self, key, data, *, cache_control):
        version = super().create(key, data, cache_control=cache_control)
        self.die_after("create")
        return version

    def replace(self, key, data, *, expected_version, cache_control):
        version = super().replace(key, data, expected_version=expected_version,
                                  cache_control=cache_control)
        self.die_after("replace")
        return version

    def delete(self, key, *, expected_version):
        super().delete(key, expected_version=expected_version)
        self.die_after("delete")


clock = support.FixedClock(datetime.fromisoformat(at))
publisher = SnapshotPublisher(
    gold=support.FakeGold(*(support.make_gold(run) for run in
                            (support.RUN_A, support.RUN_B, support.RUN_C))),
    authority=support.FakeAuthority(), storage=Dying(LocalSnapshotStorage(Path(root) / "site")),
    registry=LocalPublicationRegistry(Path(root) / "control"),
    guard=LocalPublisherGuard(Path(root) / "control", clock=clock),
    source_policy=SYNTHETIC_SOURCE_POLICY, settings=support.settings(), clock=clock)
if operation == "publish":
    publisher.publish(subject)
else:
    publisher.revoke(subject, reason="takedown request")
"""


class KilledPublisher(RecoveryCase):
    """A publisher process that dies holding the guard, right after one storage write."""

    def kill(self, h, operation, subject, method, number):
        done = subprocess.run(
            [sys.executable, "-B", "-c", CHILD, str(h.root), operation, subject, method,
             str(number), h.clock.at.isoformat()],
            cwd=REPO, capture_output=True, text=True, timeout=300)
        self.assertEqual(done.returncode, 70, done.stderr)

    def recover(self, h, holder):
        self.assertEqual(h.publisher.status()["guard_holder"], holder)
        self.assert_busy(h)
        h.guard.force_release(**evidence(h))
        return fresh(h)

    def test_SNAP_08_process_killed_right_after_the_pointer_swap_is_finalized_by_reconcile(self):
        base = world(self, 1)
        control = clone(self, base)
        fresh(control).publish(RUN_B)
        h = clone(self, base)
        self.kill(h, "publish", RUN_B, "replace", 1)
        self.assert_pointer(h, pointer_bytes(control))
        self.assertEqual((h.record(B).status, h.record(B).activation["kind"], h.record(A).status),
                         (VALIDATED, "publish", PUBLISHED))
        report = self.recover(h, f"publish:{B}").reconcile()
        self.assertEqual(report.pointer_snapshot_id, B)
        self.assert_same_records(h, control)
        self.assertEqual(h.files(), control.files())
        self.assert_settled(h, B)

    def test_SNAP_08_process_killed_during_upload_leaves_the_previous_snapshot_live(self):
        base = world(self, 1)
        control = clone(self, base)
        fresh(control).publish(RUN_B)
        h = clone(self, base)
        self.kill(h, "publish", RUN_B, "create", 2)
        self.assert_pointer(h, pointer_bytes(base))
        self.assertEqual(h.record(B).status, VALIDATING)
        self.assertEqual(len(h.files()), len(base.files()) + 2)
        publisher = self.recover(h, f"publish:{B}")
        self.assertEqual(publisher.reconcile().actions, ())
        self.assertEqual(publisher.publish(RUN_B).status, PUBLISHED)
        self.assertEqual(h.files(), control.files())
        self.assert_settled(h, B)

    def test_process_killed_right_after_the_pointer_removal_is_completed_by_reconcile(self):
        base = world(self, 2)
        control = clone(self, base)
        fresh(control).revoke(B, reason=REASON)
        h = clone(self, base)
        self.kill(h, "revoke", B, "delete", 1)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.record(B).status, h.record(B).withdrawal["target_status"]),
                         (PUBLISHED, REVOKED))
        self.assertEqual(len(h.files()), len(base.files()) - 1)
        self.assertTrue(self.recover(h, f"revoke:{B}").reconcile().actions)
        self.assertEqual((h.record(B).status, h.record(A).status), (REVOKED, SUPERSEDED))
        self.assertEqual(h.files(), control.files())
        self.assert_settled(h, None)


if __name__ == "__main__":
    unittest.main()
