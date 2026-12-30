"""Publisher rollback, revocation, enforcement, expiry and purge. Local adapters in temp dirs only."""
from datetime import datetime, timedelta, timezone
import json
import unittest

from data_platform.publishing.authorization import PUBLICATION_RIGHTS, SYNTHETIC_SOURCE_POLICY
from data_platform.publishing.canonical import epoch_micros, utc_micros, utc_text
from data_platform.publishing.errors import (ArtifactIntegrityError, ConcurrentPointerChange,
                                             PublicationBlocked, PublicationError,
                                             RollbackRefused, StorageError)
from data_platform.publishing.exporter import POINTER_PATH, JsonSnapshotExporter, version_path
from data_platform.publishing.gold_source import snapshot_id_for
from data_platform.publishing.registry import (EXPIRED, FAILED, PUBLISHED, REVOKED, SUPERSEDED,
                                               VALIDATED, VALIDATING)
from data_platform.publishing.storage import POINTER_CACHE, storage_key
from tests.publishing import support

RUN_A, RUN_B, RUN_C = support.RUN_A, support.RUN_B, support.RUN_C
RUN_D = "44444444-4444-4444-8444-444444444444"
RUN_E = "55555555-5555-4555-8555-555555555555"
RUN_M = "66666666-6666-4666-8666-666666666666"  # always the second source
A, B, C, D, E, M = (snapshot_id_for(run) for run in (RUN_A, RUN_B, RUN_C, RUN_D, RUN_E, RUN_M))
SOURCE, OTHER = "test_publisher", "mocksource"
POINTER_KEY = storage_key(POINTER_PATH)
UNKNOWN = "gold_" + "0" * 32
EVIDENCE = "synthetic-fixture-evidence-do-not-publish"

# Every way the authority can answer "no" for one right of SOURCE: a proven denial.
DENIALS = {f"{right} revoked": (lambda h, right=right: h.authority.revoke(SOURCE, right))
           for right in PUBLICATION_RIGHTS}
DENIALS.update({
    "grant ended": lambda h: h.authority.set(SOURCE, "PUBLIC_LISTINGS",
                                             effective_to_us=epoch_micros(h.clock.at)),
    "record missing": lambda h: h.authority.remove(SOURCE, "PUBLIC_JSON_REDISTRIBUTION"),
    "evidence removed": lambda h: h.authority.set(SOURCE, "CDN_DISTRIBUTION",
                                                  evidence_reference=None)})


class PurgingStorage(support.FaultyStorage):
    """Declares the purge capability and keeps purges in the call log."""

    def __init__(self, inner):
        super().__init__(inner, purge=True)

    def purge(self, keys):
        super().purge(keys)
        self.log.append(("purge", tuple(keys)))


def instant(text):
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=utc_micros(text))


def pointer_bytes(h):
    path = h.path(POINTER_PATH)
    return path.read_bytes() if path.exists() else None


def version_files(h, *snapshots):
    return {path: data for path, data in h.files().items()
            if any(path.startswith(f"/data/v/{snapshot}/") for snapshot in snapshots)}


def version_keys(snapshot):
    return {storage_key(version_path(snapshot, name)) for name in ("manifest", "jobs", "facets")}


def state(h):
    """Everything a refused operation must leave alone: served files and registry records."""
    return h.files(), {record.snapshot_id: record.to_dict() for record in h.registry.list()}


def statuses(h):
    return {record.snapshot_id: record.status for record in h.registry.list()}


def transitions(record):
    return [entry["to"] for entry in record.history if entry["from"] != entry["to"]]


def upcoming(storage, method, offset=1):
    return method, storage.counts.get(method, 0) + offset


def calls(storage, method, since=0):
    return [key for name, key in storage.log[since:] if name == method]


def only_reads(storage, since=0):
    return all(name == "read" for name, _ in storage.log[since:])


def pending(h, snapshot):
    return h.publisher.status()["records"][snapshot]["takedown_pending"]


def foreign_pointer(h, snapshot):
    """A valid pointer to the snapshot that this publisher never wrote."""
    record = h.record(snapshot)
    return JsonSnapshotExporter().pointer_bytes(
        snapshot, utc_micros(record.published_at), utc_micros(record.expires_at) + 1000)


def swap_pointer(h, data):
    """Another writer replaces the pointer behind the publisher's back."""
    h.local.replace(POINTER_KEY, data, cache_control=POINTER_CACHE,
                    expected_version=h.local.read(POINTER_KEY).version)


def stick(h, *keys):
    """From now on the store fails to delete these keys; everything else works."""
    delete = h.storage.delete

    def stuck(key, *, expected_version):
        if key in keys:
            raise support.InjectedFault("injected failure before delete")
        delete(key, expected_version=expected_version)
    h.storage.delete = stuck


def after_evaluations(h, count, action):
    """Run action right before the authority answers evaluation number count + 1 from now."""
    due = len(h.authority.calls) + count + 1

    def hook(number):
        if number == due:
            action()
    h.authority.before_evaluate = hook


class WithdrawalCase(unittest.TestCase):
    def harness(self, *runs):
        snapshots = [support.make_gold(run, source=OTHER if run == RUN_M else SOURCE)
                     for run in runs]
        return support.Harness(self, *snapshots, sources=(SOURCE, OTHER))

    def publish(self, h, *runs):
        """Publish the runs one hour apart. Returns the pointer bytes each activation wrote."""
        pointers = {}
        for run in runs:
            result = h.publisher.publish(run)
            self.assertEqual((result.status, result.activated), (PUBLISHED, True))
            pointers[result.snapshot_id] = pointer_bytes(h)
            h.clock.advance(hours=1)
        return pointers

    def pair(self, *more):
        """A superseded and B live, both of SOURCE."""
        h = self.harness(RUN_A, RUN_B, *more)
        return h, self.publish(h, RUN_A, RUN_B)

    def stage(self, h, run, status):
        """Leave a run in a non-live state through a publish that fails."""
        if status == VALIDATING:   # every version file is stored, then the readback fails
            def fail_readback():
                h.storage.plan[upcoming(h.storage, "read")] = "before"
            h.storage.hooks[upcoming(h.storage, "create", 3)] = fail_readback
        elif status == VALIDATED:  # the pointer write fails before it starts
            h.storage.plan[upcoming(h.storage, "replace")] = "before"
        else:                      # FAILED: the stored jobs differ from the validated bytes
            h.storage.plan[upcoming(h.storage, "create")] = "corrupt"
        with self.assertRaises(ArtifactIntegrityError if status == FAILED else support.InjectedFault):
            h.publisher.publish(run)
        self.assertEqual(h.record(snapshot_id_for(run)).status, status)
        return snapshot_id_for(run)

    def interrupt_after_pointer_write(self, h, run):
        """The pointer moves, then the publisher dies before the registry is finalized."""
        def die_on_readback():
            h.storage.plan[upcoming(h.storage, "read")] = "before"
        h.storage.hooks[upcoming(h.storage, "replace")] = die_on_readback
        with self.assertRaises(support.InjectedFault):
            h.publisher.publish(run)
        snapshot = snapshot_id_for(run)
        self.assertEqual((h.record(snapshot).status, h.pointer()["snapshot_id"]),
                         (VALIDATED, snapshot))
        return snapshot

    def refused(self, h, error, operation, pattern=None, *, unchanged=True):
        before = state(h)
        with self.assertRaises(error) as caught:
            operation()
        if pattern:
            self.assertRegex(str(caught.exception), pattern)
        if unchanged:
            self.assertEqual(state(h), before)
        self.assertIsNone(h.publisher.status()["guard_holder"])
        return caught.exception


class Rollback(WithdrawalCase):
    def test_rollback_restores_previous_snapshot_with_byte_identical_pointer(self):
        h, pointers = self.pair()
        versions, pinned = version_files(h, A, B), h.record(A)
        result = h.publisher.rollback(reason="bad build")
        self.assertEqual(pointer_bytes(h), pointers[A])
        self.assertEqual((h.pointer()["published_at"], h.pointer()["expires_at"]),
                         (pinned.published_at, pinned.expires_at))
        self.assertEqual((result.snapshot_id, result.status, result.activated, result.replayed),
                         (A, PUBLISHED, True, False))
        self.assertEqual(result.pointer_version, h.local.read(POINTER_KEY).version)
        restored, replaced = h.record(A), h.record(B)
        self.assertEqual(transitions(restored),
                         [VALIDATING, VALIDATED, PUBLISHED, SUPERSEDED, PUBLISHED])
        self.assertIn("bad build", restored.history[-1]["reason"])
        self.assertEqual((restored.status, restored.activation["kind"]), (PUBLISHED, "rollback"))
        current = [evaluation for evaluation in restored.authorizations
                   if evaluation["phase"] == "rollback"]
        self.assertEqual([len(evaluation["grants"]) for evaluation in current], [3])
        self.assertIsNone(restored.superseded_by)
        self.assertEqual((replaced.status, replaced.superseded_by), (SUPERSEDED, A))
        self.assertEqual((restored.previous_snapshot_id, replaced.previous_snapshot_id), (None, A))
        self.assertEqual((version_files(h, A, B), len(versions)), (versions, 6))
        verified = JsonSnapshotExporter().verify(pointer_bytes(h),
                                                 lambda path: h.path(path).read_bytes())
        self.assertEqual(verified.snapshot_id, A)

    def test_rollback_keeps_the_targets_original_predecessor(self):
        h = self.harness(RUN_A, RUN_B, RUN_C)
        pointers = self.publish(h, RUN_A, RUN_B, RUN_C)
        self.assertEqual(h.publisher.rollback(reason="C is bad").snapshot_id, B)
        self.assertEqual(pointer_bytes(h), pointers[B])
        self.assertEqual(statuses(h), {A: SUPERSEDED, B: PUBLISHED, C: SUPERSEDED})
        self.assertEqual(h.record(B).previous_snapshot_id, A)
        # A blind repeat must not walk further back: after a rollback the target is named.
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="B is bad too"),
                     "name the target explicitly")
        self.assertEqual(pointer_bytes(h), pointers[B])
        self.assertEqual(h.publisher.rollback(A, reason="B is bad too").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])
        self.assertEqual(statuses(h), {A: PUBLISHED, B: SUPERSEDED, C: SUPERSEDED})
        self.assertEqual([h.record(snapshot).previous_snapshot_id for snapshot in (A, B, C)],
                         [None, A, B])
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="nothing older"))

    def test_rollback_to_explicit_target_and_forward_again(self):
        h = self.harness(RUN_A, RUN_B, RUN_C)
        pointers = self.publish(h, RUN_A, RUN_B, RUN_C)
        self.assertTrue(h.publisher.rollback(A, reason="skip B").activated)
        self.assertEqual(pointer_bytes(h), pointers[A])
        self.assertEqual(statuses(h), {A: PUBLISHED, B: SUPERSEDED, C: SUPERSEDED})
        forward = h.publisher.rollback(C, reason="C was fine after all")
        self.assertEqual((forward.snapshot_id, forward.status, forward.activated),
                         (C, PUBLISHED, True))
        self.assertEqual(pointer_bytes(h), pointers[C])
        self.assertEqual(statuses(h), {A: SUPERSEDED, B: SUPERSEDED, C: PUBLISHED})
        self.assertEqual((h.record(C).previous_snapshot_id, transitions(h.record(C))[-3:]),
                         (B, [PUBLISHED, SUPERSEDED, PUBLISHED]))

    def test_rollback_needs_a_reason(self):
        h, pointers = self.pair()
        for reason in ("", " \t\n", None, 7):
            with self.subTest(reason=reason):
                self.refused(h, RollbackRefused,
                             lambda reason=reason: h.publisher.rollback(reason=reason), "reason")
        self.assertEqual(h.publisher.rollback(reason="operator request").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_without_previous_snapshot_is_refused(self):
        h = self.harness(RUN_A, RUN_B)
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="nothing published"))
        self.publish(h, RUN_A)
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="first snapshot"))
        self.publish(h, RUN_B)
        self.assertEqual(h.publisher.rollback(reason="now there is one").snapshot_id, A)

    def test_rollback_refuses_unknown_target(self):
        h, pointers = self.pair()
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(UNKNOWN, reason="typo"))
        self.assertEqual(h.publisher.rollback(A, reason="control").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_and_revoke_change_nothing_for_malformed_snapshot_ids(self):
        h, pointers = self.pair()
        for target in ("../" + A, "no such snapshot", A + "/manifest", 7):
            with self.subTest(target=target):
                self.refused(h, PublicationError,
                             lambda target=target: h.publisher.rollback(target, reason="typo"))
                self.refused(h, PublicationError,
                             lambda target=target: h.publisher.revoke(target, reason="typo"))
        self.assertEqual(h.publisher.rollback(A, reason="control").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])

    def staged_target_refused(self, status):
        h, pointers = self.pair(RUN_C)
        self.stage(h, RUN_C, status)
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(C, reason="shortcut"), status)
        self.assertEqual(h.publisher.rollback(A, reason="control").snapshot_id, A)
        self.assertEqual((pointer_bytes(h), h.record(C).status), (pointers[A], status))

    def test_rollback_refuses_VALIDATING_target(self):
        self.staged_target_refused(VALIDATING)

    def test_rollback_refuses_VALIDATED_target(self):
        self.staged_target_refused(VALIDATED)

    def test_rollback_refuses_FAILED_target(self):
        self.staged_target_refused(FAILED)

    def test_rollback_refuses_the_live_PUBLISHED_target(self):
        h, pointers = self.pair()
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(B, reason="again"), PUBLISHED)
        self.assertEqual(h.publisher.rollback(A, reason="control").snapshot_id, A)

    def test_rollback_refuses_EXPIRED_target(self):
        h = self.harness(RUN_A, RUN_B, RUN_C)
        self.publish(h, RUN_A)
        h.clock.at = instant(h.record(A).expires_at)
        self.publish(h, RUN_B, RUN_C)  # B replaces the expired A, C replaces B
        self.assertEqual(statuses(h), {A: EXPIRED, B: SUPERSEDED, C: PUBLISHED})
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(A, reason="undo"), EXPIRED)
        self.assertEqual(h.publisher.rollback(B, reason="control").snapshot_id, B)

    def test_rollback_refuses_REVOKED_target(self):
        h = self.harness(RUN_A, RUN_B, RUN_C)
        pointers = self.publish(h, RUN_A, RUN_B, RUN_C)
        h.publisher.revoke(A, reason="legal request", takedown=False)  # its files stay intact
        self.assertEqual(len(version_files(h, A)), 3)
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(A, reason="undo"), REVOKED)
        self.assertEqual(h.publisher.rollback(B, reason="control").snapshot_id, B)
        self.assertEqual((pointer_bytes(h), h.record(A).status), (pointers[B], REVOKED))

    def test_rollback_refuses_REVOKED_target_after_rights_are_granted_again(self):
        h, _ = self.pair(RUN_C)
        h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        self.assertEqual({result.snapshot_id for result in h.publisher.enforce()}, {A, B})
        h.authority.set(SOURCE, "CDN_DISTRIBUTION", permission_status="APPROVED")
        for target in (A, B):
            with self.subTest(target=target):
                self.refused(h, RollbackRefused,
                             lambda target=target: h.publisher.rollback(target, reason="rights are back"),
                             REVOKED)
        self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_A), REVOKED)
        self.assertEqual(h.publisher.publish(RUN_C).status, PUBLISHED)  # the new grant does authorize
        self.assertEqual(statuses(h), {A: REVOKED, B: REVOKED, C: PUBLISHED})

    def test_rollback_to_target_past_its_expiry_is_refused_and_target_becomes_EXPIRED(self):
        h, pointers = self.pair()
        versions, live = version_files(h, A, B), h.record(B).to_dict()
        h.clock.at = instant(h.record(A).expires_at) + timedelta(minutes=30)  # B has time left
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="too late"),
                     unchanged=False)
        self.assertEqual((h.record(A).status, transitions(h.record(A))[-2:]),
                         (EXPIRED, [SUPERSEDED, EXPIRED]))
        self.assertEqual((pointer_bytes(h), h.record(B).to_dict(), version_files(h, A, B)),
                         (pointers[B], live, versions))
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(A, reason="again"), EXPIRED)

    def test_SNAP_08_rollback_never_activates_damaged_artifacts(self):
        def flip(path):
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 1
            path.write_bytes(bytes(data))

        damages = {"jobs byte flipped": ("jobs", flip),
                   "facets truncated": ("facets", lambda path: path.write_bytes(path.read_bytes()[:-1])),
                   "manifest modified": ("manifest", flip),
                   "manifest deleted": ("manifest", lambda path: path.unlink()),
                   "jobs deleted": ("jobs", lambda path: path.unlink()),
                   "facets deleted": ("facets", lambda path: path.unlink())}
        for label, (name, damage) in damages.items():
            with self.subTest(label):
                h, pointers = self.pair()
                path = h.path(version_path(A, name))
                original = path.read_bytes()
                damage(path)
                self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="bad build"),
                             "failed verification")
                self.assertEqual(pointer_bytes(h), pointers[B])
                path.write_bytes(original)
                h.publisher.rollback(reason="artifact intact again")
                self.assertEqual(pointer_bytes(h), pointers[A])

    def test_GL_31_rollback_requires_every_right_now_and_a_proven_denial_takes_the_source_down(self):
        control, pointers = self.pair()
        control.publisher.rollback(reason="rights intact")
        self.assertEqual(pointer_bytes(control), pointers[A])
        for label, deny in DENIALS.items():
            with self.subTest(label):
                h = self.harness(RUN_M, RUN_A, RUN_B)
                self.publish(h, RUN_M, RUN_A, RUN_B)
                other, kept = h.record(M).to_dict(), version_files(h, M)
                deny(h)
                error = self.refused(h, RollbackRefused,
                                     lambda: h.publisher.rollback(reason="bad build"), unchanged=False)
                self.assertTrue(any(reason.startswith(f"{SOURCE}/") for reason in error.reasons))
                self.assertEqual(statuses(h), {M: SUPERSEDED, A: REVOKED, B: REVOKED})
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual((h.files(), len(kept)), (kept, 3))
                self.assertEqual(h.record(M).to_dict(), other)
                self.assertFalse(pending(h, A) or pending(h, B))

    def test_rollback_with_silent_authority_is_refused_and_target_stays_restorable(self):
        h, pointers = self.pair()
        versions = version_files(h, A, B)
        h.authority.fail = RuntimeError("boom")
        error = self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="bad build"),
                             unchanged=False)
        self.assertNotIn("boom", f"{error} {error.reasons!r}")
        self.assertEqual(h.record(A).status, SUPERSEDED)
        self.assertNotIn(REVOKED, statuses(h).values())
        self.assertEqual(version_files(h, A, B), versions)
        h.authority.fail = None
        self.assertEqual(h.publisher.rollback(A, reason="rights confirmed").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_with_silent_authority_blocks_only_the_rollback(self):
        # An unverifiable answer refuses the operation. Whether the live snapshot stays
        # served is decided by enforce(), which withdraws it reversibly.
        h, pointers = self.pair()
        versions = version_files(h, A, B)
        h.authority.fail = RuntimeError("boom")
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="bad build"))
        self.assertEqual(pointer_bytes(h), pointers[B])
        self.assertEqual(statuses(h), {A: SUPERSEDED, B: PUBLISHED})
        (withdrawn,) = h.publisher.enforce()
        self.assertEqual((withdrawn.snapshot_id, withdrawn.status), (B, SUPERSEDED))
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(statuses(h), {A: SUPERSEDED, B: SUPERSEDED})
        self.assertEqual(version_files(h, A, B), versions)
        h.authority.fail = None
        h.publisher.rollback(B, reason="rights confirmed")
        self.assertEqual(pointer_bytes(h), pointers[B])

    def test_rollback_refused_when_required_attribution_differs_from_the_published_one(self):
        entry = SYNTHETIC_SOURCE_POLICY[SOURCE]
        required = {"renamed": ("Renamed Publisher", entry.site_url),
                    "other link": (entry.label, "https://other.example"),
                    "no text": (None, entry.site_url)}
        for label, (text, url) in required.items():
            with self.subTest(label):
                h, pointers = self.pair()
                h.authority.set(SOURCE, "PUBLIC_LISTINGS", attribution_required=True,
                                attribution_text=text, attribution_url=url)
                self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="bad build"),
                             unchanged=False)
                self.assertNotEqual(pointer_bytes(h), pointers[A])
                self.assertNotEqual(h.record(A).status, PUBLISHED)
        h, pointers = self.pair()
        h.authority.set(SOURCE, "PUBLIC_LISTINGS", attribution_required=True,
                        attribution_text=entry.label, attribution_url=entry.site_url)
        h.publisher.rollback(reason="attribution matches")
        self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_refused_when_fresh_grants_end_before_the_pinned_expiry(self):
        for shortfall in (1, 0):  # microseconds; a grant ending exactly at the expiry covers it
            with self.subTest(shortfall=shortfall):
                h, pointers = self.pair()
                h.authority.set(SOURCE, "CDN_DISTRIBUTION",
                                effective_to_us=utc_micros(h.record(A).expires_at) - shortfall)
                if shortfall:
                    self.refused(h, RollbackRefused,
                                 lambda: h.publisher.rollback(reason="bad build"), "pinned expiry")
                    self.assertEqual(pointer_bytes(h), pointers[B])
                else:
                    h.publisher.rollback(reason="bad build")
                    self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_is_gated_by_the_environment(self):
        h, pointers = self.pair()
        for flags in ({"ALLOW_PUBLIC_METRICS": True}, {"ALLOW_PUBLICATION": True},
                      {"ENVIRONMENT": "production"}):
            with self.subTest(flags):
                gated = h.new_publisher(settings=support.settings(**flags))
                self.refused(h, PublicationBlocked, lambda: gated.rollback(reason="bad build"))
        self.assertEqual(h.publisher.rollback(reason="bad build").snapshot_id, A)
        self.assertEqual(pointer_bytes(h), pointers[A])

    def test_rollback_that_loses_the_pointer_race_raises_ConcurrentPointerChange(self):
        h, pointers = self.pair()
        intruder = foreign_pointer(h, B)
        h.storage.hooks[upcoming(h.storage, "replace")] = lambda: swap_pointer(h, intruder)
        self.refused(h, ConcurrentPointerChange, lambda: h.publisher.rollback(reason="bad build"),
                     unchanged=False)
        self.assertEqual(pointer_bytes(h), intruder)
        self.assertEqual(statuses(h), {A: SUPERSEDED, B: PUBLISHED})
        swap_pointer(h, pointers[B])
        h.publisher.rollback(reason="retry")
        self.assertEqual((pointer_bytes(h), statuses(h)), (pointers[A], {A: PUBLISHED, B: SUPERSEDED}))

    def test_rollback_after_a_withdrawal_needs_an_explicit_target_and_recreates_the_pointer(self):
        h, pointers = self.pair()
        h.publisher.revoke(B, reason="legal request")
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(A).status, SUPERSEDED)  # no automatic fallback
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="no live snapshot"))
        result = h.publisher.rollback(A, reason="restore the last good snapshot")
        self.assertEqual((result.status, result.activated), (PUBLISHED, True))
        self.assertEqual(pointer_bytes(h), pointers[A])
        self.assertEqual(statuses(h), {A: PUBLISHED, B: REVOKED})
        self.assertIsNone(h.record(A).previous_snapshot_id)

    def test_rollback_post_activation_check_revokes_the_restored_snapshot(self):
        h, _ = self.pair()
        # three rights authorize the rollback; the fourth evaluation opens the post-activation check
        after_evaluations(h, 3, lambda: h.authority.revoke(SOURCE, "PUBLIC_LISTINGS"))
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(reason="bad build"),
                     unchanged=False)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.record(A).status, transitions(h.record(A))[-2:]),
                         (REVOKED, [PUBLISHED, REVOKED]))
        self.assertEqual(version_files(h, A), {})


class Revoke(WithdrawalCase):
    def test_revoke_live_snapshot_unpublishes_and_takes_the_version_down(self):
        h, _ = self.pair()
        seen = []
        h.storage.hooks[upcoming(h.storage, "delete")] = lambda: seen.append(h.record(B))
        mark = len(h.storage.log)
        result = h.publisher.revoke(B, reason="  legal request 42 ")
        intent = seen[0].withdrawal  # durable before the first deletion
        self.assertEqual((intent["target_status"], intent["takedown"],
                          intent["takedown_completed_at"]), (REVOKED, True, None))
        self.assertIsNone(h.pointer())
        order = calls(h.storage, "delete", mark)
        manifest = storage_key(version_path(B, "manifest"))
        self.assertEqual(order[:2], [POINTER_KEY, manifest])
        self.assertEqual(set(order), {POINTER_KEY, *version_keys(B)})
        self.assertEqual((h.files(), len(h.files())), (version_files(h, A), 3))
        record = h.record(B)
        self.assertEqual((record.status, transitions(record)[-2:]), (REVOKED, [PUBLISHED, REVOKED]))
        self.assertTrue(any(entry["to"] == REVOKED and "legal request 42" in entry["reason"]
                            for entry in record.history))
        self.assertEqual((record.withdrawal["target_status"], record.withdrawal["takedown"]),
                         (REVOKED, True))
        self.assertIn("legal request 42", record.withdrawal["reason"])
        self.assertIsNotNone(record.withdrawal["takedown_completed_at"])
        self.assertEqual((result.snapshot_id, result.status, result.activated,
                          result.purge_required, result.pointer_version),
                         (B, REVOKED, True, True, None))
        self.assertEqual((h.publisher.status()["pointer"], pending(h, B)), (None, False))
        self.assertEqual(h.record(A).status, SUPERSEDED)  # no automatic fallback

    def non_live(self, status):
        """(harness, target, live): a retained target in the given status beside a live snapshot."""
        h = self.harness(RUN_A, RUN_B)
        self.publish(h, RUN_A)
        if status == SUPERSEDED:
            self.publish(h, RUN_B)
        elif status == EXPIRED:
            h.clock.at = instant(h.record(A).expires_at)
            self.publish(h, RUN_B)
        else:
            return h, self.stage(h, RUN_B, status), A
        return h, A, B

    def test_revoke_non_live_snapshot_leaves_the_live_one_alone(self):
        for status in (SUPERSEDED, VALIDATED, VALIDATING, FAILED, EXPIRED):
            with self.subTest(status):
                h, target, live = self.non_live(status)
                self.assertEqual(statuses(h), {target: status, live: PUBLISHED})
                kept = pointer_bytes(h), h.record(live).to_dict(), version_files(h, live)
                self.assertEqual((len(kept[2]), len(version_files(h, target))), (3, 3))
                mark = len(h.storage.log)
                result = h.publisher.revoke(target, reason="legal request")
                self.assertEqual((result.snapshot_id, result.status, result.activated),
                                 (target, REVOKED, False))
                self.assertEqual((h.record(target).status, pending(h, target)), (REVOKED, False))
                self.assertEqual(version_files(h, target), {})
                self.assertEqual(set(calls(h.storage, "delete", mark)), version_keys(target))
                self.assertEqual(calls(h.storage, "replace", mark), [])
                self.assertEqual(
                    (pointer_bytes(h), h.record(live).to_dict(), version_files(h, live)), kept)

    def test_revoke_without_takedown_keeps_the_version_files(self):
        h, pointers = self.pair()
        versions = version_files(h, A, B)
        retained = h.publisher.revoke(A, reason="hold for review", takedown=False)
        self.assertEqual((retained.status, retained.activated, pointer_bytes(h)),
                         (REVOKED, False, pointers[B]))
        live = h.publisher.revoke(B, reason="hold for review", takedown=False)
        self.assertEqual((live.status, live.activated, pointer_bytes(h)), (REVOKED, True, None))
        self.assertEqual((h.files(), len(versions)), (versions, 6))
        self.assertFalse(pending(h, A) or pending(h, B))
        h.publisher.revoke(A, reason="remove it now")
        self.assertEqual(h.files(), version_files(h, B))

    def test_revoke_is_idempotent(self):
        h, _ = self.pair()
        h.publisher.revoke(B, reason="legal request")
        again = h.publisher.revoke(B, reason="legal request")
        self.assertEqual((again.snapshot_id, again.status, again.activated), (B, REVOKED, False))
        record = h.record(B)
        self.assertEqual((record.status, transitions(record).count(REVOKED)), (REVOKED, 1))
        self.assertFalse(pending(h, B))
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.files(), h.record(A).status), (version_files(h, A), SUPERSEDED))

    def test_second_revoke_completes_an_interrupted_takedown(self):
        for survivors in (3, 2, 1):  # version files still stored when the takedown stopped
            with self.subTest(survivors=survivors):
                h, pointers = self.pair()
                h.storage.plan[upcoming(h.storage, "delete", 4 - survivors)] = "before"
                self.refused(h, support.InjectedFault,
                             lambda: h.publisher.revoke(A, reason="legal request"), unchanged=False)
                left = version_files(h, A)
                self.assertEqual((h.record(A).status, len(left), pending(h, A)),
                                 (REVOKED, survivors, True))
                self.assertEqual(version_path(A, "manifest") in left, survivors == 3)
                again = h.publisher.revoke(A, reason="legal request")
                self.assertEqual((again.status, version_files(h, A), pending(h, A)),
                                 (REVOKED, {}, False))
                self.assertEqual((pointer_bytes(h), h.record(B).status), (pointers[B], PUBLISHED))

    def test_revoke_removes_the_pointer_only_by_compare_and_swap(self):
        h, _ = self.pair()
        intruder = foreign_pointer(h, B)
        h.storage.hooks[upcoming(h.storage, "delete")] = lambda: swap_pointer(h, intruder)
        self.refused(h, ConcurrentPointerChange,
                     lambda: h.publisher.revoke(B, reason="legal request"), unchanged=False)
        self.assertEqual((pointer_bytes(h), len(version_files(h, B))), (intruder, 3))
        again = h.publisher.revoke(B, reason="legal request")  # the way out of the inconsistency
        self.assertEqual((again.status, pointer_bytes(h), version_files(h, B)), (REVOKED, None, {}))

    def test_revoke_of_the_live_snapshot_is_not_held_up_by_another_snapshots_stuck_takedown(self):
        h, _ = self.pair()
        stick(h, storage_key(version_path(A, "manifest")))
        self.refused(h, support.InjectedFault, lambda: h.publisher.revoke(A, reason="legal request"),
                     unchanged=False)
        self.assertEqual((h.record(A).status, pending(h, A)), (REVOKED, True))
        try:
            h.publisher.revoke(B, reason="legal request")
        except StorageError:
            pass  # reporting the stuck takedown is fine; leaving the pointer up is not
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(B).status, REVOKED)

    def test_revoke_refuses_unknown_snapshot_and_blank_reason(self):
        h, _ = self.pair()
        self.refused(h, PublicationBlocked, lambda: h.publisher.revoke(UNKNOWN, reason="typo"),
                     "not registered")
        for reason in ("", " \t\n", None, 7):
            with self.subTest(reason=reason):
                self.refused(h, PublicationBlocked,
                             lambda reason=reason: h.publisher.revoke(B, reason=reason), "reason")
        self.assertEqual(h.publisher.revoke(B, reason="legal request").status, REVOKED)

    def test_revoked_snapshot_is_never_published_or_restored(self):
        h, _ = self.pair(RUN_C)
        h.publisher.revoke(A, reason="legal request")
        h.publisher.revoke(B, reason="legal request", takedown=False)
        for run in (RUN_A, RUN_B):
            with self.subTest(run=run):
                self.refused(h, PublicationBlocked, lambda run=run: h.publisher.publish(run), REVOKED)
                self.refused(h, RollbackRefused, lambda run=run: h.publisher.rollback(
                    snapshot_id_for(run), reason="undo"), REVOKED)
        self.assertEqual(h.publisher.publish(RUN_C).status, PUBLISHED)
        self.assertEqual(statuses(h), {A: REVOKED, B: REVOKED, C: PUBLISHED})

    def test_revoke_and_enforce_are_not_blocked_by_the_environment_gate(self):
        def broken():
            raise ValueError("unsafe settings")
        closed = dict(ALLOW_PUBLICATION=True, ENVIRONMENT="production", ALLOW_PUBLIC_METRICS=True,
                      validate_settings=broken)
        for operation in ("revoke", "enforce"):
            with self.subTest(operation):
                h, _ = self.pair(RUN_C)
                gated = h.new_publisher(settings=support.settings(**closed))
                self.refused(h, PublicationBlocked, lambda: gated.publish(RUN_C))
                self.refused(h, PublicationBlocked, lambda: gated.rollback(reason="bad build"))
                before = state(h)
                self.assertEqual(gated.enforce(), ())
                self.assertEqual(state(h), before)
                if operation == "revoke":
                    result = gated.revoke(B, reason="legal request")
                else:
                    h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
                    result = {result.snapshot_id: result for result in gated.enforce()}[B]
                self.assertEqual((result.status, result.activated), (REVOKED, True))
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual((h.record(B).status, version_files(h, B)), (REVOKED, {}))


class Enforce(WithdrawalCase):
    def test_enforce_without_pointer_writes_nothing(self):
        h = self.harness(RUN_A, RUN_B)
        self.assertEqual(h.publisher.enforce(), ())
        self.assertEqual((h.files(), h.registry.list()), ({}, ()))
        self.assertTrue(only_reads(h.storage))
        self.publish(h, RUN_A, RUN_B)
        h.publisher.revoke(B, reason="legal request", takedown=False)  # retained records, no pointer
        before, mark = state(h), len(h.storage.log)
        self.assertEqual(h.publisher.enforce(), ())
        self.assertEqual(state(h), before)
        self.assertTrue(only_reads(h.storage, mark))

    def test_enforce_with_unchanged_grants_writes_nothing(self):
        h, pointers = self.pair()
        before, mark = state(h), len(h.storage.log)
        for _ in range(3):
            h.clock.advance(minutes=10)
            self.assertEqual(h.publisher.enforce(), ())
        self.assertEqual(state(h), before)
        self.assertTrue(only_reads(h.storage, mark))
        self.assertEqual(pointer_bytes(h), pointers[B])

    def test_enforce_records_a_changed_grant_that_still_authorizes_exactly_once(self):
        h, pointers = self.pair()
        retained, earlier = h.record(A).to_dict(), h.record(B).authorizations
        h.authority.set(SOURCE, "PUBLIC_LISTINGS", permission_version=2,
                        permission_id=f"{SOURCE}#PUBLIC_LISTINGS#v2")
        for _ in range(2):
            self.assertEqual(h.publisher.enforce(), ())
        record = h.record(B)
        self.assertEqual(record.authorizations[:-1], earlier)
        latest = record.authorizations[-1]
        self.assertEqual(latest["phase"], "enforce")
        self.assertNotEqual(latest["digest"], earlier[-1]["digest"])
        self.assertEqual({grant["permission_type"]: (grant["decision"], grant["permission_version"])
                          for grant in latest["grants"]},
                         {"PUBLIC_LISTINGS": ("GRANTED", 2),
                          "PUBLIC_JSON_REDISTRIBUTION": ("GRANTED", 1),
                          "CDN_DISTRIBUTION": ("GRANTED", 1)})
        self.assertTrue(all(grant["permission_id"] and grant["evidence_reference"] == EVIDENCE
                            for grant in latest["grants"]))
        self.assertEqual((record.status, pointer_bytes(h), h.record(A).to_dict()),
                         (PUBLISHED, pointers[B], retained))

    def test_GL_31_enforce_proven_denial_revokes_every_snapshot_of_the_source(self):
        for label, deny in DENIALS.items():
            with self.subTest(label):
                h = self.harness(RUN_M, RUN_A, RUN_B)
                self.publish(h, RUN_M, RUN_A, RUN_B)
                self.assertEqual(h.publisher.enforce(), ())
                other, kept = h.record(M).to_dict(), version_files(h, M)
                deny(h)
                results = h.publisher.enforce()
                self.assertEqual({(result.snapshot_id, result.status, result.activated)
                                  for result in results},
                                 {(A, REVOKED, False), (B, REVOKED, True)})
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual((h.files(), len(kept)), (kept, 3))
                self.assertEqual(h.record(M).to_dict(), other)
                for snapshot in (A, B):
                    record = h.record(snapshot)
                    self.assertEqual((record.status, pending(h, snapshot)), (REVOKED, False))
                    self.assertEqual(record.authorizations[-1]["phase"], "enforce")
                    self.assertTrue(any(
                        entry["to"] == REVOKED and f"{SOURCE}/" in entry["reason"]
                        and EVIDENCE not in entry["reason"] for entry in record.history))
                self.assertEqual(h.publisher.enforce(), ())

    def test_enforce_persists_the_denied_evaluation_with_the_revoked_grant(self):
        h, _ = self.pair()
        earlier = {snapshot: h.record(snapshot).authorizations for snapshot in (A, B)}
        h.authority.revoke(SOURCE, "PUBLIC_JSON_REDISTRIBUTION")
        h.publisher.enforce()
        for snapshot in (A, B):
            with self.subTest(snapshot=snapshot):
                record = h.record(snapshot)
                self.assertEqual(record.authorizations[:-1], earlier[snapshot])
                latest = record.authorizations[-1]
                self.assertEqual(latest["phase"], "enforce")
                self.assertRegex(latest["digest"], r"^[a-f0-9]{64}$")
                self.assertNotEqual(latest["digest"], earlier[snapshot][-1]["digest"])
                grants = {grant["permission_type"]: grant for grant in latest["grants"]}
                self.assertEqual(set(grants), set(PUBLICATION_RIGHTS))
                denied = grants.pop("PUBLIC_JSON_REDISTRIBUTION")
                self.assertEqual((denied["source_id"], denied["decision"], denied["permission_status"]),
                                 (SOURCE, "DENIED", "REVOKED"))
                self.assertTrue(all(
                    grant["decision"] == "GRANTED" and grant["permission_id"]
                    and grant["permission_version"] == 1 and grant["evidence_reference"]
                    for grant in grants.values()))

    def test_enforce_proven_denial_reaches_every_retained_status(self):
        h = self.harness(RUN_E, RUN_M, RUN_A, RUN_B, RUN_C, RUN_D)
        self.publish(h, RUN_E, RUN_M, RUN_A)
        h.clock.at = instant(h.record(E).expires_at)  # E is over; M and A have time left
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(E, reason="too late"),
                     unchanged=False)
        h.publisher.publish(RUN_B)
        h.clock.advance(minutes=1)
        self.stage(h, RUN_C, FAILED)
        h.clock.advance(minutes=1)
        self.stage(h, RUN_D, VALIDATED)
        self.assertEqual(statuses(h), {E: EXPIRED, M: SUPERSEDED, A: SUPERSEDED, B: PUBLISHED,
                                       C: FAILED, D: VALIDATED})
        other, kept = h.record(M).to_dict(), version_files(h, M)
        h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        results = h.publisher.enforce()
        self.assertEqual({(result.snapshot_id, result.status, result.activated) for result in results},
                         {(B, REVOKED, True), *((snapshot, REVOKED, False) for snapshot in (A, C, D, E))})
        self.assertEqual(statuses(h), {M: SUPERSEDED, **dict.fromkeys((A, B, C, D, E), REVOKED)})
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.files(), len(kept)), (kept, 3))
        self.assertEqual(h.record(M).to_dict(), other)
        self.assertFalse(any(pending(h, snapshot) for snapshot in (A, B, C, D, E)))

    def test_enforce_unpublishes_the_live_snapshot_even_when_an_older_takedown_fails(self):
        h, _ = self.pair()
        h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        stick(h, storage_key(version_path(A, "manifest")))
        try:
            h.publisher.enforce()
        except StorageError:
            pass  # reporting the stuck takedown is fine; leaving the pointer up is not
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual((h.record(B).status, version_files(h, B)), (REVOKED, {}))
        del h.storage.delete  # the store deletes again
        h.publisher.enforce()
        self.assertEqual((statuses(h), h.files()), ({A: REVOKED, B: REVOKED}, {}))

    def test_enforce_proven_denial_of_a_non_live_source_keeps_the_live_pointer(self):
        h = self.harness(RUN_A, RUN_M)
        pointers = self.publish(h, RUN_A, RUN_M)
        live, kept = h.record(M).to_dict(), version_files(h, M)
        h.authority.revoke(SOURCE, "PUBLIC_LISTINGS")
        results = h.publisher.enforce()
        self.assertEqual([(result.snapshot_id, result.status, result.activated) for result in results],
                         [(A, REVOKED, False)])
        self.assertEqual((pointer_bytes(h), h.record(M).to_dict()), (pointers[M], live))
        self.assertEqual((h.files(), len(kept)), ({POINTER_PATH: pointers[M], **kept}, 3))

    def test_enforce_withdraws_the_live_snapshot_despite_an_unreadable_unrelated_record(self):
        h, _ = self.pair()
        (h.control / "records" / f"{A}.json").write_bytes(b"{")  # A is superseded and now corrupt
        h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        with self.assertRaises(PublicationError):  # the unreadable record is reported...
            h.publisher.enforce()
        self.assertIsNone(pointer_bytes(h))        # ...after the live snapshot was withdrawn
        self.assertEqual(h.record(B).status, REVOKED)
        self.assertEqual(version_files(h, B), {})
        self.assertIsNone(h.guard.inspect()["owner"])

    def test_enforce_reports_withdrawals_made_by_its_own_reconciliation(self):
        for label, silence, status in (
                ("proven denial", lambda h: h.authority.revoke(SOURCE, "PUBLIC_LISTINGS"), REVOKED),
                ("authority silent", lambda h: setattr(h.authority, "fail", RuntimeError("boom")),
                 SUPERSEDED)):
            with self.subTest(label):
                h = self.harness(RUN_A, RUN_B)
                self.publish(h, RUN_A)
                self.interrupt_after_pointer_write(h, RUN_B)  # live, registry not finalized
                silence(h)
                withdrawn = h.publisher.enforce()
                self.assertIn((B, status), [(result.snapshot_id, result.status) for result in withdrawn])
                self.assertTrue(withdrawn[0].purge_required)
                self.assertIsNone(pointer_bytes(h))
                self.assertEqual(h.record(B).status, status)

    def test_enforce_unverified_withdraws_the_pointer_reversibly(self):
        def raises(h):
            h.authority.fail = RuntimeError("boom")

        def answers_nothing(h):
            h.authority.evaluate = lambda source, right, at: None

        def answers_another_question(h):
            evaluate = h.authority.evaluate
            h.authority.evaluate = lambda source, right, at: evaluate(OTHER, right, at)

        def recover(h):
            h.authority.fail = None
            vars(h.authority).pop("evaluate", None)

        for label, silence in (("authority raises", raises), ("no grant returned", answers_nothing),
                               ("grant for another source", answers_another_question)):
            with self.subTest(label):
                h, pointers = self.pair(RUN_C)
                self.stage(h, RUN_C, VALIDATING)
                versions = version_files(h, A, B, C)
                others = {snapshot: h.record(snapshot).to_dict() for snapshot in (A, C)}
                silence(h)
                results = h.publisher.enforce()
                self.assertEqual(
                    [(result.snapshot_id, result.status, result.activated) for result in results],
                    [(B, SUPERSEDED, True)])
                self.assertIsNone(pointer_bytes(h))
                record = h.record(B)
                self.assertEqual((record.status, transitions(record)[-2:]),
                                 (SUPERSEDED, [PUBLISHED, SUPERSEDED]))
                self.assertEqual((version_files(h, A, B, C), len(versions)), (versions, 9))
                self.assertEqual({snapshot: h.record(snapshot).to_dict() for snapshot in (A, C)},
                                 others)
                before = state(h)
                self.assertEqual(h.publisher.enforce(), ())  # still silent: nothing left to withdraw
                self.assertEqual(state(h), before)
                self.refused(h, RollbackRefused, lambda: h.publisher.rollback(B, reason="too early"))
                recover(h)
                restored = h.publisher.rollback(B, reason="rights confirmed")
                self.assertEqual((restored.status, restored.activated, pointer_bytes(h)),
                                 (PUBLISHED, True, pointers[B]))
                self.assertEqual(statuses(h), {A: SUPERSEDED, B: PUBLISHED, C: VALIDATING})

    def test_authority_failure_text_and_evidence_never_leak(self):
        h, _ = self.pair(RUN_C)
        self.assertIn(EVIDENCE, json.dumps(h.record(B).authorizations))  # the private lineage holds it
        said = []

        def blocked(operation):
            error = self.refused(h, PublicationBlocked, operation, unchanged=False)
            said.append(f"{error!r} {error} {error.reasons!r} {error.__cause__!r} {error.__context__!r}")

        h.authority.fail = RuntimeError("boom")
        said.append(repr(h.publisher.enforce()))
        blocked(lambda: h.publisher.publish(RUN_C))
        blocked(lambda: h.publisher.rollback(A, reason="bad build"))
        h.authority.fail = None
        h.authority.revoke(SOURCE, "PUBLIC_LISTINGS")
        said.append(repr(h.publisher.enforce()))
        blocked(lambda: h.publisher.publish(RUN_C))
        said.append(json.dumps(h.publisher.status()))
        for record in h.registry.list():
            self.assertNotIn("boom", json.dumps(record.to_dict()))
            said.append(json.dumps([record.history, record.withdrawal, record.activation,
                                    record.error_code]))
        self.assertEqual(statuses(h), {A: REVOKED, B: REVOKED})
        for text in said:
            self.assertNotIn("boom", text)
            self.assertNotIn(EVIDENCE, text)
        self.assertFalse(any(EVIDENCE.encode() in data or b"boom" in data
                             for data in h.files().values()))

    def test_publish_post_activation_check_revokes_what_was_just_activated(self):
        h = self.harness(RUN_A)
        # three rights at intent, three at activation; the seventh evaluation is the post-activation check
        after_evaluations(h, 6, lambda: h.authority.revoke(SOURCE, "PUBLIC_JSON_REDISTRIBUTION"))
        self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_A), unchanged=False)
        record = h.record(A)
        self.assertEqual((record.status, transitions(record)),
                         (REVOKED, [VALIDATING, VALIDATED, PUBLISHED, REVOKED]))
        self.assertEqual([evaluation["phase"] for evaluation in record.authorizations][:2],
                         ["intent", "activation"])
        self.assertEqual([{grant["decision"] for grant in evaluation["grants"]}
                          for evaluation in record.authorizations],
                         [{"GRANTED"}, {"GRANTED"}, {"GRANTED", "DENIED"}])
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.files(), {})

    def test_publish_post_activation_denial_takes_down_every_snapshot_of_the_source(self):
        h = self.harness(RUN_A, RUN_B)
        self.publish(h, RUN_A)
        after_evaluations(h, 6, lambda: h.authority.revoke(SOURCE, "PUBLIC_JSON_REDISTRIBUTION"))
        self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_B), unchanged=False)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(B).status, REVOKED)
        self.assertEqual(statuses(h), {A: REVOKED, B: REVOKED})
        self.assertEqual(h.files(), {})

    def test_publish_post_activation_authority_failure_withdraws_reversibly(self):
        h = self.harness(RUN_A)
        activated = []
        h.storage.hooks[upcoming(h.storage, "delete")] = lambda: activated.append(pointer_bytes(h))

        def silence():
            h.authority.fail = RuntimeError("boom")
        after_evaluations(h, 6, silence)
        error = self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_A),
                             unchanged=False)
        self.assertNotIn("boom", f"{error} {error.reasons!r}")
        record = h.record(A)
        self.assertEqual((record.status, transitions(record)[-2:]),
                         (SUPERSEDED, [PUBLISHED, SUPERSEDED]))
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(len(version_files(h, A)), 3)
        h.authority.fail = h.authority.before_evaluate = None
        restored = h.publisher.rollback(A, reason="rights confirmed")
        self.assertEqual((restored.status, restored.activated), (PUBLISHED, True))
        self.assertEqual(activated, [pointer_bytes(h)])
        self.assertEqual(pointer_bytes(h), JsonSnapshotExporter().pointer_bytes(
            A, utc_micros(record.published_at), utc_micros(record.expires_at)))

    def test_reconcile_runs_the_post_activation_check_after_finalizing(self):
        def revoke(h):
            h.authority.revoke(SOURCE, "CDN_DISTRIBUTION")

        def silence(h):
            h.authority.fail = RuntimeError("boom")

        for label, change, status, stored in (("rights intact", lambda h: None, PUBLISHED, 3),
                                              ("right revoked", revoke, REVOKED, 0),
                                              ("authority silent", silence, SUPERSEDED, 3)):
            with self.subTest(label):
                h = self.harness(RUN_A)
                self.interrupt_after_pointer_write(h, RUN_A)
                change(h)
                report = h.publisher.reconcile()
                self.assertTrue(any(A in action and PUBLISHED in action for action in report.actions))
                record = h.record(A)
                self.assertEqual(record.status, status)
                self.assertIn(PUBLISHED, transitions(record))
                self.assertEqual(pointer_bytes(h) is not None, status == PUBLISHED)
                self.assertEqual(len(version_files(h, A)), stored)
                self.assertIsNone(h.publisher.status()["guard_holder"])


class Expiry(WithdrawalCase):
    def test_expired_live_snapshot_is_reported_and_its_pointer_is_kept(self):
        h = self.harness(RUN_A)
        pointers = self.publish(h, RUN_A)
        expires = instant(h.record(A).expires_at)
        for at, expired in ((expires - timedelta(milliseconds=1), False), (expires, True),
                            (expires + timedelta(days=7), True)):
            with self.subTest(at=at):
                h.clock.at = at
                before = state(h)
                status = h.publisher.status()
                self.assertEqual(
                    (status["pointer"]["snapshot_id"], status["records"][A]["status"],
                     status["records"][A]["expired"]), (A, PUBLISHED, expired))
                self.assertEqual(h.publisher.enforce(), ())
                self.assertEqual(state(h), before)
                self.assertEqual(pointer_bytes(h), pointers[A])

    def test_superseding_an_expired_live_snapshot_marks_it_EXPIRED(self):
        for late, status in ((timedelta(milliseconds=-1), SUPERSEDED), (timedelta(0), EXPIRED),
                             (timedelta(hours=5), EXPIRED)):
            with self.subTest(late=late):
                h = self.harness(RUN_A, RUN_B)
                pointers = self.publish(h, RUN_A)
                h.clock.at = instant(h.record(A).expires_at) + late
                self.assertEqual(h.publisher.publish(RUN_B).previous_snapshot_id, A)
                live = pointer_bytes(h)
                self.assertEqual(statuses(h), {A: status, B: PUBLISHED})
                if status == SUPERSEDED:
                    h.publisher.rollback(reason="undo")
                    self.assertEqual(pointer_bytes(h), pointers[A])
                    continue
                for target in (None, A):
                    self.refused(h, RollbackRefused,
                                 lambda target=target: h.publisher.rollback(target, reason="undo"))
                self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_A), EXPIRED)
                self.assertEqual(pointer_bytes(h), live)

    def test_activation_is_refused_at_exactly_expires_at(self):
        for early in (timedelta(milliseconds=1), timedelta(0)):
            with self.subTest("rollback", early=early):
                h, pointers = self.pair()
                h.clock.at = instant(h.record(A).expires_at) - early
                if early:
                    self.assertTrue(h.publisher.rollback(reason="bad build").activated)
                    self.assertEqual(pointer_bytes(h), pointers[A])
                else:
                    self.refused(h, RollbackRefused,
                                 lambda: h.publisher.rollback(reason="bad build"), unchanged=False)
                    self.assertEqual((statuses(h), pointer_bytes(h)),
                                     ({A: EXPIRED, B: PUBLISHED}, pointers[B]))
            with self.subTest("resumed publish", early=early):
                h = self.harness(RUN_A, RUN_B)
                pointers = self.publish(h, RUN_A)
                self.stage(h, RUN_B, VALIDATED)
                h.clock.at = instant(h.record(B).expires_at) - early
                if early:
                    self.assertTrue(h.publisher.publish(RUN_B).activated)
                    self.assertEqual((h.pointer()["snapshot_id"], h.record(B).status), (B, PUBLISHED))
                else:
                    self.refused(h, PublicationBlocked, lambda: h.publisher.publish(RUN_B),
                                 unchanged=False)
                    self.assertEqual((h.record(B).status, pointer_bytes(h)), (EXPIRED, pointers[A]))

    def test_rollback_away_from_an_expired_live_snapshot_marks_it_EXPIRED(self):
        h = self.harness(RUN_A, RUN_B)
        pointers = self.publish(h, RUN_A)
        end = h.clock.at + timedelta(hours=6)
        h.authority.set(SOURCE, "CDN_DISTRIBUTION", effective_to_us=epoch_micros(end))
        pointers.update(self.publish(h, RUN_B))  # pinned to the end of the grant, before A's expiry
        self.assertEqual(h.record(B).expires_at, utc_text(epoch_micros(end)))
        h.authority.set(SOURCE, "CDN_DISTRIBUTION", effective_to_us=None)  # the grant is extended
        h.clock.at = end
        self.assertTrue(h.publisher.status()["records"][B]["expired"])
        h.publisher.rollback(reason="B ran out")
        self.assertEqual((pointer_bytes(h), statuses(h)), (pointers[A], {A: PUBLISHED, B: EXPIRED}))
        self.refused(h, RollbackRefused, lambda: h.publisher.rollback(B, reason="forward"), EXPIRED)


class Purge(WithdrawalCase):
    def purging(self, h):
        storage = PurgingStorage(h.local)
        return storage, h.new_publisher(storage=storage)

    def test_purge_capability_is_used_after_every_pointer_activation(self):
        h = self.harness(RUN_A, RUN_B)
        storage, publisher = self.purging(h)
        for label, operation in (("publish", lambda: publisher.publish(RUN_A)),
                                 ("supersede", lambda: publisher.publish(RUN_B)),
                                 ("rollback", lambda: publisher.rollback(reason="bad build"))):
            with self.subTest(label):
                mark, purged = len(storage.log), len(storage.purged)
                result = operation()
                h.clock.advance(hours=1)
                self.assertEqual((result.activated, result.purge_required), (True, False))
                self.assertEqual({key for keys in storage.purged[purged:] for key in keys},
                                 {POINTER_KEY})
                names = [name for name, _ in storage.log[mark:]]
                self.assertLess(names.index("replace"), names.index("purge"))

    def test_purge_capability_covers_the_pointer_and_every_deleted_version_file_on_revoke(self):
        h = self.harness(RUN_A, RUN_B)
        storage, publisher = self.purging(h)
        publisher.publish(RUN_A)
        h.clock.advance(hours=1)
        publisher.publish(RUN_B)
        mark, purged = len(storage.log), len(storage.purged)
        live = publisher.revoke(B, reason="legal request")
        self.assertEqual((live.activated, live.purge_required), (True, False))
        self.assertEqual({key for keys in storage.purged[purged:] for key in keys},
                         {POINTER_KEY, *version_keys(B)})
        names = [name for name, _ in storage.log[mark:]]
        self.assertEqual(names.count("delete"), 4)
        self.assertGreater(names.index("purge"), len(names) - 1 - names[::-1].index("delete"))
        purged = len(storage.purged)
        retained = publisher.revoke(A, reason="legal request")
        self.assertEqual((retained.activated, retained.purge_required), (False, False))
        self.assertLessEqual(version_keys(A), {key for keys in storage.purged[purged:] for key in keys})

    def test_failed_purge_does_not_skip_the_post_activation_check(self):
        h = self.harness(RUN_A)
        storage, publisher = self.purging(h)

        def unreachable(keys):
            raise StorageError("purge endpoint unreachable")
        storage.purge = unreachable
        after_evaluations(h, 6, lambda: h.authority.revoke(SOURCE, "CDN_DISTRIBUTION"))
        with self.assertRaises(PublicationError):
            publisher.publish(RUN_A)
        self.assertIsNone(pointer_bytes(h))
        self.assertEqual(h.record(A).status, REVOKED)

    def test_without_purge_capability_results_ask_for_a_purge_and_purge_is_never_called(self):
        h = self.harness(RUN_A, RUN_B)
        self.assertFalse(h.storage.capabilities.purge)
        results = [h.publisher.publish(RUN_A)]
        h.clock.advance(hours=1)
        results += [h.publisher.publish(RUN_B), h.publisher.rollback(reason="bad build"),
                    h.publisher.revoke(B, reason="legal request"),
                    h.publisher.revoke(A, reason="legal request")]
        self.assertEqual([result.purge_required for result in results], [True] * 5)
        self.assertEqual(h.storage.purged, [])
        self.assertEqual(statuses(h), {A: REVOKED, B: REVOKED})


if __name__ == "__main__":
    unittest.main()
