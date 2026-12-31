"""Snapshot publication: staging, validation, pointer activation, rollback, revocation.

Three stores take part and no transaction spans them: artifact storage, the
publication registry and the Gold layer. The protocol is therefore ordered so
that every interruption leaves a state the next run can recognise:

  1. gates (environment, Gold readiness and lineage, source rights)
  2. durable intent in the registry (VALIDATING) with pinned times and digests
  3. create-only upload of the immutable version, manifest last
  4. readback verification of every stored byte, then VALIDATED
  5. gates again, then a durable activation intent
  6. ONE conditional write of the pointer (compare-and-swap)
  7. registry finalization (PUBLISHED, previous SUPERSEDED)

The pointer alone decides what is live. A crash between 6 and 7 leaves a live
snapshot that the registry still calls VALIDATED; reconcile() completes step 7
from the pointer. Nothing here is atomic across stores and nothing claims to
be. Retries reuse the pinned intent, so they produce byte-identical artifacts.

Withdrawal is never gated by the publication switches: the flags that stop
publishing must not stop a takedown.
"""
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone

from .authorization import SYNTHETIC_SOURCE_POLICY, Channel, authorize, environment_problems
from .canonical import canonical_bytes, epoch_micros, sha256_hex, utc_micros, utc_text
from .errors import (ArtifactIntegrityError, ConcurrentPointerChange, ContractViolation,
                     LineageConflict, ObjectExists, ObjectNotFound, PreconditionFailed,
                     PublicationBlocked, PublicationError, RegistryConflict,
                     RegistryInconsistent, RollbackRefused, StorageError, UnsettledWrite)
from .exporter import JsonSnapshotExporter
from .gold_source import check_snapshot, projection_sha256, snapshot_id_for
from .model import Coverage, GoldSnapshot, PublicSnapshot, SourceEntry
from .registry import (EXPIRED, FAILED, PUBLISHED, REVOKED, SUPERSEDED, VALIDATED, VALIDATING,
                       PublicationRecord)
from .storage import POINTER_CACHE, immutable_cache, storage_key

# Lifetime of a snapshot when no grant ends sooner: the reader's 24-hour freshness
# window. A snapshot is therefore hidden at the moment it would become stale.
DEFAULT_TTL = timedelta(hours=24)


@dataclass(frozen=True)
class PublicationResult:
    snapshot_id: str
    status: str
    activated: bool         # this call moved or removed the pointer
    replayed: bool          # nothing to do: the snapshot was already live
    previous_snapshot_id: str | None
    pointer_version: str | None
    artifacts: dict         # path -> {"bytes", "sha256"}
    purge_required: bool    # edge caches may still serve what this call replaced or removed


@dataclass(frozen=True)
class ReconcileReport:
    pointer_snapshot_id: str | None
    actions: tuple
    withdrawn: tuple = ()        # results of withdrawals this reconciliation completed or made
    purge_required: bool = False  # a withdrawal still owes a purge of edge caches


def _floor_ms(micros):
    return micros - micros % 1000


def _entry_dict(entry):
    return {"source_id": entry.source_id, "label": entry.label, "site_url": entry.site_url,
            "link_origins": list(entry.link_origins)}


def _inside(inner, outer):
    return inner == outer or outer in inner.parents


class SnapshotPublisher:
    def __init__(self, *, gold, authority, storage, registry, guard, source_policy,
                 channel=Channel.TEST, exporter=None, settings=None, clock=None, ttl=DEFAULT_TTL):
        if not isinstance(channel, Channel) or type(ttl) is not timedelta or ttl <= timedelta(0):
            raise PublicationBlocked("invalid publisher configuration")
        # Records carry evidence references: they must never sit in the served tree.
        served = getattr(storage, "location", None)
        for private in (getattr(registry, "location", None), getattr(guard, "location", None)):
            if served is not None and private is not None and (
                    _inside(private, served) or _inside(served, private)):
                raise PublicationBlocked("registry and guard must live outside the storage root")
        self.gold, self.authority, self.storage = gold, authority, storage
        self.registry, self.guard = registry, guard
        self.source_policy = dict(source_policy)
        self.channel = channel
        self.exporter = exporter or JsonSnapshotExporter()
        self._injected_settings = settings
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._ttl_us = _floor_ms(int(ttl.total_seconds() * 1_000_000))
        if self._ttl_us <= 0:
            raise PublicationBlocked("invalid publisher configuration")
        self._pointer_key = storage_key(self.exporter.pointer_path)
        self._unanswered = set()

    # ----- small helpers ------------------------------------------------------------

    def _now_us(self):
        return epoch_micros(self._clock())

    def _stamp(self):
        return utc_text(_floor_ms(self._now_us()))

    def _gate(self, sources=()):
        """Environment gate of pointer-activating operations (publish, rollback)."""
        from data_platform.config import settings as repository_settings
        problems = []
        # Injected settings can only tighten: the repository floor is always checked too.
        for candidate in (self._injected_settings, repository_settings):
            if candidate is not None:
                problems += [problem for problem in environment_problems(
                    candidate, self.channel, self.storage.capabilities, sources)
                    if problem not in problems]
        if problems:
            raise PublicationBlocked("the environment does not permit publication",
                                     reasons=problems)

    def _unresolved(self):
        """Writes of any adapter that raised and may still take effect."""
        return {(number, write) for number, part in enumerate((self.storage, self.registry, self.guard))
                for write in part.unresolved_writes()}

    @contextmanager
    def _owned(self, holder):
        """Ownership for one operation. Given up only when no write of it can still land.

        The type of a failure cannot tell that: some steps go on after a failed write, so even
        an operation that succeeds can leave one behind. Writes left by an earlier operation of
        this object do not count: the guard was free, so they were settled before its release.
        """
        earlier = self._unresolved()
        try:
            claim = self.guard.acquire(holder)
        except UnsettledWrite:
            raise
        except StorageError as failure:
            if self._unresolved() - earlier:
                raise UnsettledWrite("taking the publisher guard has no known outcome; it may still become "
                                     "owned, and only an operator may then release it") from failure
            raise
        self._unanswered = set()  # deletes of this operation that must not be sent again
        kept = "a write has no known outcome; the guard stays owned until it is confirmed settled"
        try:
            yield claim
        except UnsettledWrite:
            raise  # a write may still land: nobody else may act, keep ownership
        except BaseException as failure:
            if not isinstance(failure, Exception) and not self.storage.capabilities.settled_writes:
                raise  # interrupted from outside, possibly inside a write that goes on without us
            if self._unresolved() - earlier:
                if not isinstance(failure, Exception):
                    raise
                raise UnsettledWrite(f"{kept} (after {type(failure).__name__})") from failure
            # Releasing after a known failure is safe: a repeated write cannot overwrite
            # an artifact (create-only) or a record (revision check), and the pointer
            # moves only by compare-and-swap. The next owner reconciles before it acts.
            try:
                self.guard.release(claim)
            except Exception as other:  # never mask the primary failure; the guard shows its owner
                failure.add_note(f"In addition, the publisher guard was not released: {type(other).__name__}")
            raise
        else:
            if self._unresolved() - earlier:
                raise UnsettledWrite(kept)
            try:
                self.guard.release(claim)
            except StorageError as failure:
                if self._unresolved() - earlier:
                    raise UnsettledWrite("the operation is complete, but the release of the publisher guard "
                                         "has no known outcome") from failure
                raise

    def _read_pointer(self):
        try:
            return self.storage.read(self._pointer_key)
        except ObjectNotFound:
            return None

    def _pointer_snapshot(self, pointer):
        try:
            return self.exporter.pointer_snapshot_id(pointer.data)
        except ContractViolation as exc:
            raise RegistryInconsistent("the stored pointer is not a valid pointer") from exc

    def _live_id(self):
        pointer = self._read_pointer()
        return None if pointer is None else self._pointer_snapshot(pointer)

    def _names(self, pointer, snapshot_id):
        """True when the pointer activates this snapshot. An unreadable pointer names nothing."""
        try:
            return pointer is not None and self._pointer_snapshot(pointer) == snapshot_id
        except RegistryInconsistent:
            return False

    def _fetch(self, path):
        return self.storage.read(storage_key(path)).data

    def _entry(self, old, new, reason, claim):
        return {"at": self._stamp(), "from": old, "to": new, "reason": reason,
                "guard_generation": claim.generation}

    def _save(self, record, claim, **changes):
        """Revision-checked update without a status change."""
        self.guard.check(claim)
        return self.registry.update(replace(record, updated_at=self._stamp(), **changes),
                                    expected_revision=record.revision)

    def _transition(self, record, status, claim, reason, **changes):
        history = record.history + [self._entry(record.status, status, reason, claim)]
        return self._save(record, claim, status=status, history=history, **changes)

    def _entries(self, source_ids):
        missing = sorted(source for source in source_ids if source not in self.source_policy)
        if missing:
            raise PublicationBlocked("a source has no approved public source entry",
                                     reasons=[f"{source}: no source policy" for source in missing])
        entries = {source: self.source_policy[source] for source in source_ids}
        if self.channel is Channel.TEST and any(
                SYNTHETIC_SOURCE_POLICY.get(source) != entry for source, entry in entries.items()):
            # A synthetic id must keep its reserved hosts, or real links could ride on it.
            raise PublicationBlocked("the test channel accepts only the synthetic source policy")
        return entries

    @staticmethod
    def _record_entries(record):
        return {body["source_id"]: SourceEntry(body["source_id"], body["label"], body["site_url"],
                                               tuple(body["link_origins"]))
                for body in record.sources}

    def _purge(self, keys):
        """True when edge caches may still hold what was just replaced or removed."""
        if not self.storage.capabilities.purge:
            return True
        try:
            self.storage.purge(list(keys))
        except StorageError:
            return True  # the change itself stands; the caller is told to purge
        return False

    def _result(self, record, *, activated, replayed=False, purge_required=False):
        pointer = self._read_pointer()
        live = self._names(pointer, record.snapshot_id)
        return PublicationResult(
            snapshot_id=record.snapshot_id, status=record.status, activated=activated,
            replayed=replayed, previous_snapshot_id=record.previous_snapshot_id,
            pointer_version=pointer.version if live else None, artifacts=dict(record.artifacts),
            purge_required=purge_required)

    def _settle(self, failure, landed):
        """A pointer write raised without a clear answer. Find out, or keep the guard."""
        try:
            if landed(self._read_pointer()):
                return
        except PublicationError:
            pass
        if self.storage.capabilities.settled_writes:
            raise failure
        raise UnsettledWrite("a pointer write has no known outcome; the guard stays owned "
                             "until it is confirmed settled") from failure

    # ----- Gold and authorization ---------------------------------------------------

    def _gold(self, run_id):
        try:
            snapshot = self.gold.load(run_id)
        except PublicationError:
            raise
        except Exception:
            raise PublicationBlocked("the Gold snapshot could not be read") from None
        if type(snapshot) is not GoldSnapshot:
            raise PublicationBlocked("the Gold source returned no snapshot")
        try:
            check_snapshot(run_id, snapshot)
            body = {**snapshot.lineage.to_dict(), "projection_sha256": projection_sha256(snapshot)}
        except PublicationError:
            raise
        except Exception:
            raise LineageConflict("the Gold snapshot is malformed") from None
        return snapshot, body

    def _export(self, gold, entries, published_us, expires_us):
        lineage = gold.lineage
        return self.exporter.export(PublicSnapshot(
            snapshot_id=lineage.snapshot_id, published_at_us=published_us, expires_at_us=expires_us,
            jobs=gold.jobs, facets=gold.facets,
            sources=tuple(entries[source] for source in sorted(entries)),
            coverage=Coverage((lineage.country_code,), (lineage.role_id,))))

    def _authorize(self, entries, now, phase, claim, expires_us=None):
        """Current rights of the sources. A proven denial withdraws what is already stored."""
        try:
            lineage = authorize(self.authority, entries, now, phase=phase)
        except PublicationBlocked as blocked:
            if blocked.denied:
                try:
                    self._sweep(claim)
                except UnsettledWrite:
                    raise
                except StorageError:
                    pass  # the denial is the answer; unfinished removals are retried by reconcile
            raise
        if expires_us is not None and any(
                grant.effective_to_us is not None and grant.effective_to_us < expires_us
                for grant in lineage.grants):
            raise PublicationBlocked("authorization does not cover the pinned expiry")
        return lineage

    # ----- publish ------------------------------------------------------------------

    def publish(self, run_id):
        """Publish the Gold snapshot of a run, or resume an interrupted publication of it."""
        sid = snapshot_id_for(run_id)
        self._gate()
        with self._owned(f"publish:{sid}") as claim:
            purge_pending = self._reconcile(claim).purge_required
            record = self.registry.get(sid)
            if record is not None:
                if record.run_id != run_id or record.channel != self.channel.value:
                    raise LineageConflict("the snapshot is registered for another run or channel")
                if record.status in (FAILED, EXPIRED, REVOKED):
                    raise PublicationBlocked(
                        f"the snapshot is {record.status}; a new Gold build is required")
                if record.status == SUPERSEDED:
                    raise PublicationBlocked("the snapshot was superseded; use rollback")
                if record.status == PUBLISHED:  # after reconcile: it is the live snapshot
                    if self._enforce_live(claim):
                        raise PublicationBlocked("authorization no longer holds; the snapshot was withdrawn")
                    return self._result(self.registry.get(sid), activated=False, replayed=True,
                                        purge_required=self._purge([self._pointer_key])
                                        or purge_pending)

            gold, gold_body = self._gold(run_id)
            entries = self._entries([gold.lineage.source_id])
            self._gate(entries)
            now = self._clock()
            now_us = epoch_micros(now)
            if gold.lineage.cutoff_us > now_us:
                raise PublicationBlocked("the Gold cutoff lies in the future")
            if record is None:
                lineage = self._authorize(entries, now, "intent", claim)
                record, bundle = self._intend(run_id, gold, gold_body, entries, lineage, now_us, claim)
            else:
                if now_us >= utc_micros(record.expires_at):
                    self._transition(record, EXPIRED, claim, "expired before it was activated")
                    raise PublicationBlocked("the snapshot expired before it could be activated")
                bundle = self._resume(record, gold, gold_body, entries)
                lineage = self._authorize(entries, now, "resume", claim,
                                          utc_micros(record.expires_at))
                record = self._save(record, claim,
                                    authorizations=record.authorizations + [lineage.to_dict()])
            self._upload(record, bundle, claim)
            self._readback(record, bundle.pointer.data, claim)
            if record.status == VALIDATING:
                record = self._transition(
                    record, VALIDATED, claim, "artifacts stored and verified on readback",
                    validated_at=self._stamp())

            def gold_unchanged():
                if self._gold(run_id)[1] != record.gold:
                    raise LineageConflict("the Gold snapshot changed after it was staged")

            return self._activate(record, bundle.pointer.data, entries, claim, "publish",
                                  "published", gold_unchanged, purge_pending)

    def _intend(self, run_id, gold, gold_body, entries, lineage, now_us, claim):
        """Pin times and digests in a durable record before anything is stored."""
        published_us = _floor_ms(now_us)
        # The pointer never promises validity beyond the end of a grant.
        ends = [_floor_ms(grant.effective_to_us) for grant in lineage.grants
                if grant.effective_to_us is not None]
        expires_us = min([published_us + self._ttl_us, *ends])
        if expires_us <= published_us:
            raise PublicationBlocked("authorization ends before the snapshot could be served")
        bundle = self._export(gold, entries, published_us, expires_us)
        stamp = utc_text(published_us)
        self.guard.check(claim)
        record = self.registry.create(PublicationRecord(
            snapshot_id=bundle.snapshot_id, run_id=run_id, channel=self.channel.value,
            format_id=bundle.format_id, schema_version=self.exporter.schema_version,
            status=VALIDATING, published_at=stamp, expires_at=utc_text(expires_us),
            scope={"source_id": gold.lineage.source_id, "country_code": gold.lineage.country_code,
                   "role_id": gold.lineage.role_id},
            sources=[_entry_dict(entries[source]) for source in sorted(entries)],
            gold=gold_body, artifacts=bundle.digests(), manifest_path=bundle.manifest.path,
            manifest_sha256=bundle.manifest.sha256, record_count=bundle.record_count,
            total_bytes=sum(len(artifact.data) for artifact in bundle.immutable),
            authorizations=[lineage.to_dict()],
            history=[self._entry(None, VALIDATING, "publication intent recorded", claim)],
            created_at=stamp, updated_at=stamp))
        return record, bundle

    def _resume(self, record, gold, gold_body, entries):
        """Rebuild the pinned export. Any difference means the inputs changed."""
        if record.sources != [_entry_dict(entries[source]) for source in sorted(entries)]:
            raise PublicationBlocked("the source policy changed since the publication intent")
        if record.gold != gold_body:
            raise LineageConflict("the Gold snapshot differs from the pinned lineage")
        bundle = self._export(gold, entries, utc_micros(record.published_at),
                              utc_micros(record.expires_at))
        if bundle.digests() != record.artifacts:
            raise LineageConflict("the export differs from the pinned artifact digests")
        return bundle

    def _upload(self, record, bundle, claim):
        """Create-only and idempotent. The manifest goes last: without it a version cannot load."""
        seconds = (utc_micros(record.expires_at) - self._now_us()) // 1_000_000
        for artifact in bundle.immutable:
            self.guard.check(claim)
            key = storage_key(artifact.path)
            try:
                self.storage.create(key, artifact.data, cache_control=immutable_cache(seconds))
            except ObjectExists:
                if self.storage.read(key).data != artifact.data:
                    self._transition(record, FAILED, claim, "immutable artifact conflict",
                                     error_code="IMMUTABLE_CONFLICT")
                    raise ArtifactIntegrityError(
                        f"{artifact.path}: an immutable artifact with other content exists") from None
            except StorageError as failure:
                # Unknown outcome. If the object is there, the write landed. If it is not and
                # the store cannot promise the write is dead, a later takedown could be
                # followed by this file appearing: keep the guard until that is settled.
                try:
                    if self.storage.read(key).data == artifact.data:
                        continue
                except PublicationError:
                    pass
                if self.storage.capabilities.settled_writes:
                    raise
                raise UnsettledWrite("an artifact write has no known outcome; the guard stays "
                                     "owned until it is confirmed settled") from failure

    def _readback(self, record, pointer_bytes, claim):
        """Verify stored bytes like a consumer. One repeat separates a bad read from bad bytes."""
        for attempt in (1, 2):
            try:
                self.exporter.verify(pointer_bytes, self._fetch, expected=record.artifacts)
                return
            except (ArtifactIntegrityError, ContractViolation):
                if attempt == 1:
                    continue
                if record.status in (VALIDATING, VALIDATED):
                    self._transition(record, FAILED, claim, "readback verification failed",
                                     error_code="READBACK_MISMATCH")
                raise

    def _activate(self, record, pointer_bytes, entries, claim, kind, reason, precondition=None,
                  purge_pending=False):
        """Gates, durable intent, compare-and-swap of the pointer, finalization."""
        if (record.withdrawal or {}).get("target_status") == REVOKED:
            raise PublicationBlocked("a revocation of this snapshot is pending")
        self._gate(entries)
        now = self._clock()
        now_us = epoch_micros(now)
        expires_us = utc_micros(record.expires_at)
        if now_us >= expires_us:
            self._transition(record, EXPIRED, claim, "expired before activation")
            raise PublicationBlocked("the snapshot expired before it could be activated")
        if precondition is not None:
            precondition()
        lineage = self._authorize(entries, now, "activation" if kind == "publish" else kind,
                                  claim, expires_us)
        pointer = self._read_pointer()
        current = None
        if pointer is not None:
            current_id = self._pointer_snapshot(pointer)
            current = self.registry.get(current_id)
            if current is None or current.status != PUBLISHED or current_id == record.snapshot_id:
                raise RegistryInconsistent("the pointer and the registry disagree")
            if kind == "publish" and not (
                    record.gold["cutoff_us"] >= current.gold["cutoff_us"]
                    and record.published_at > current.published_at):
                raise PublicationBlocked("a newer snapshot is already published")
        record = self._save(
            record, claim, authorizations=record.authorizations + [lineage.to_dict()],
            activation={"kind": kind, "intended_at": utc_text(_floor_ms(now_us)),
                        "expected_pointer_version": pointer.version if pointer else None,
                        "expected_pointer_snapshot_id": current.snapshot_id if current else None,
                        "authorization_digest": lineage.digest,
                        "guard_generation": claim.generation})
        self.guard.check(claim)
        if self._now_us() >= expires_us:  # the checks above took time: never activate late
            raise PublicationBlocked("the snapshot expired before it could be activated")
        try:
            self.storage.replace(self._pointer_key, pointer_bytes, cache_control=POINTER_CACHE,
                                 expected_version=pointer.version if pointer else None)
        except PreconditionFailed:
            raise ConcurrentPointerChange("the pointer changed during activation") from None
        except StorageError as failure:
            self._settle(failure, lambda stored: stored is not None and stored.data == pointer_bytes)
        stored = self._read_pointer()
        if stored is None or stored.data != pointer_bytes:
            raise ArtifactIntegrityError("the pointer readback differs from the activated pointer")
        self._finalize(record, claim, reason)
        withdrawn = self._enforce_live(claim, "post-activation")
        purge_required = self._purge([self._pointer_key]) or purge_pending
        if withdrawn:
            raise PublicationBlocked("authorization could not be confirmed right after "
                                     "activation; the snapshot was withdrawn")
        return self._result(self.registry.get(record.snapshot_id), activated=True,
                            purge_required=purge_required)

    def _finalize(self, record, claim, reason):
        """Registry side of an activation. Driven only by the durable intent, so the
        direct path and reconcile() write the same record."""
        activation = record.activation
        changes = {"activated_at": activation["intended_at"], "superseded_by": None,
                   "withdrawal": None,  # an earlier reversible withdrawal is over
                   # Marked as used: reconcile must never adopt a later pointer change with it.
                   "activation": {**activation, "finalized": True}}
        if activation["kind"] == "publish":
            changes["previous_snapshot_id"] = activation["expected_pointer_snapshot_id"]
        record = self._transition(record, PUBLISHED, claim, reason, **changes)
        for other in self.registry.list():
            if other.status == PUBLISHED and other.snapshot_id != record.snapshot_id:
                expired = self._now_us() >= utc_micros(other.expires_at)
                self._transition(other, EXPIRED if expired else SUPERSEDED, claim,
                                 f"replaced by {record.snapshot_id} ({reason})",
                                 superseded_by=record.snapshot_id)
        return record

    # ----- reconcile ----------------------------------------------------------------

    def reconcile(self) -> ReconcileReport:
        """Bring the registry in line with the pointer after any interruption."""
        with self._owned("reconcile") as claim:
            return self._reconcile(claim)

    def _reconcile(self, claim):
        actions, finalized, unpublished = [], False, None
        completed = []  # snapshots whose interrupted withdrawal this reconciliation finishes
        pointer = self._read_pointer()
        records = {record.snapshot_id: record for record in self.registry.list()}
        live_id = None
        if pointer is not None:
            live_id = self._pointer_snapshot(pointer)
            live = records.get(live_id)
            if live is None:
                raise RegistryInconsistent("the pointer names a snapshot that is not registered")
            registered = live.artifacts.get(self.exporter.pointer_path, {}).get("sha256")
            if sha256_hex(pointer.data) != registered:
                raise RegistryInconsistent("the pointer differs from the registered pointer")
            intent = live.activation or {}
            kind = None if intent.get("finalized") else intent.get("kind")
            revoking = (live.withdrawal or {}).get("target_status") == REVOKED
            if live.status == REVOKED or revoking:
                # Revocation always wins: over a pointer write that landed late, and over an
                # interruption between the durable revocation intent and the pointer removal.
                # Records are repaired first: a crash after the pointer is gone must not
                # leave a healthy snapshot PUBLISHED without a pointer.
                for snapshot_id, record in records.items():
                    if (record.status == PUBLISHED and snapshot_id != live_id
                            and not record.withdrawal):
                        records[snapshot_id] = self._transition(
                            record, SUPERSEDED, claim,
                            "reconciled: displaced by a late pointer write for a revoked snapshot")
                        actions.append(f"{snapshot_id}: PUBLISHED -> SUPERSEDED")
                records[live_id] = self._owe_purge(live, claim)
                self._remove_pointer(pointer, claim)
                completed.append(live_id)
                unpublished = live_id
                actions.append(f"{live_id}: pointer to a revoked snapshot removed")
                live_id = None
            elif (live.status, kind) in ((VALIDATED, "publish"), (SUPERSEDED, "rollback")):
                before = live.status
                self._finalize(
                    live, claim, "reconciled: the pointer was activated before the registry was finalized")
                actions.append(f"{live_id}: {before} -> PUBLISHED")
                finalized = True
                records = {record.snapshot_id: record for record in self.registry.list()}
            elif live.status != PUBLISHED:
                raise RegistryInconsistent(f"the pointer names a {live.status} snapshot")
        for snapshot_id, record in records.items():
            revoking = (record.withdrawal or {}).get("target_status") == REVOKED
            if snapshot_id == live_id or record.status == REVOKED:
                continue
            if revoking:  # decided durably, then interrupted: completed whatever the state
                records[snapshot_id] = self._transition(
                    record, REVOKED, claim, "reconciled: interrupted revocation completed")
                actions.append(f"{snapshot_id}: {record.status} -> REVOKED")
                completed.append(snapshot_id)
                continue
            if record.status != PUBLISHED:
                continue
            if live_id is not None:
                expired = self._now_us() >= utc_micros(record.expires_at)
                target = EXPIRED if expired else SUPERSEDED
                records[snapshot_id] = self._transition(
                    record, target, claim, "reconciled: no longer the live snapshot",
                    superseded_by=live_id)
            elif record.withdrawal:
                target = record.withdrawal["target_status"]
                records[snapshot_id] = self._transition(
                    record, target, claim, "reconciled: the withdrawal had removed the pointer")
                completed.append(snapshot_id)
            else:
                raise RegistryInconsistent("a PUBLISHED snapshot has no pointer; revoke it")
            actions.append(f"{snapshot_id}: PUBLISHED -> {target}")
        # Last, so that a version that cannot be deleted yet never hides the status repairs.
        for snapshot_id, record in records.items():
            if record.status == REVOKED and self._takedown_pending(record):
                self._takedown(record, claim)
                actions.append(f"{snapshot_id}: pending takedown completed")
                completed.append(snapshot_id)
        # Every obligation still owed, including one whose purge failed or never ran.
        owing = {snapshot_id for snapshot_id in records
                 if self._purge_owed(self.registry.get(snapshot_id))}
        purge_required = self._discharge_purge(owing, claim)
        withdrawn = tuple(
            self._result(self.registry.get(snapshot_id), activated=snapshot_id == unpublished,
                         purge_required=purge_required and snapshot_id in owing)
            for snapshot_id in dict.fromkeys(completed))
        if finalized:
            # The interrupted activation never reached its post-activation check.
            denied = self._enforce_live(claim, "post-activation")
            if denied:
                actions += [f"{result.snapshot_id}: withdrawn, rights not confirmed"
                            for result in denied]
                live_id = None
                withdrawn += denied
                purge_required = purge_required or any(result.purge_required for result in denied)
        return ReconcileReport(live_id, tuple(actions), withdrawn, purge_required)

    def _reconcile_for_withdrawal(self, claim):
        """Withdrawal is the way out of a broken state, so nothing found here may block it.
        Returns what the reconciliation itself withdrew."""
        try:
            return self._reconcile(claim)
        except UnsettledWrite:
            raise
        except (RegistryInconsistent, RegistryConflict, StorageError):
            return ReconcileReport(None, ())

    def _lookup(self, snapshot_id):
        try:
            return self.registry.get(snapshot_id)
        except RegistryConflict:
            return None  # not a registrable id, or an unreadable record

    # ----- rollback -----------------------------------------------------------------

    def rollback(self, target_snapshot_id=None, *, reason):
        """Restore a SUPERSEDED snapshot. Revocation and expiry always win."""
        if not self._reason(reason):
            raise RollbackRefused("a rollback needs a reason that can be recorded")
        self._gate()
        with self._owned("rollback") as claim:
            purge_pending = self._reconcile(claim).purge_required
            target_id = target_snapshot_id
            if target_id is None:
                live_id = self._live_id()
                current = self.registry.get(live_id) if live_id else None
                if current is not None and (current.activation or {}).get("kind") == "rollback":
                    # Repeating an interrupted rollback would otherwise go back a second time.
                    raise RollbackRefused("the live snapshot was itself restored by a rollback; "
                                          "name the target explicitly")
                target_id = current.previous_snapshot_id if current else None
            target = self._lookup(target_id) if target_id is not None else None
            if target is None:
                raise RollbackRefused("there is no registered rollback target")
            if target.status != SUPERSEDED or target.channel != self.channel.value:
                raise RollbackRefused(
                    f"the target is {target.status}; only a SUPERSEDED snapshot can be restored")
            if self._now_us() >= utc_micros(target.expires_at):
                self._transition(target, EXPIRED, claim, "expired before it could be restored")
                raise RollbackRefused("the target has expired")
            # The pointer is rebuilt from the pinned times, so it is byte-identical to the
            # pointer this snapshot had before. Open reader sessions depend on that.
            pointer_bytes = self.exporter.pointer_bytes(
                target.snapshot_id, utc_micros(target.published_at), utc_micros(target.expires_at))
            try:
                self._readback(target, pointer_bytes, claim)
            except (ArtifactIntegrityError, ContractViolation) as exc:
                raise RollbackRefused("the target's immutable artifacts failed verification") from exc
            try:
                return self._activate(target, pointer_bytes, self._record_entries(target), claim,
                                      "rollback", f"rollback: {reason.strip()}",
                                      purge_pending=purge_pending)
            except PublicationBlocked as exc:
                raise RollbackRefused(str(exc), reasons=exc.reasons) from exc

    # ----- withdrawal ---------------------------------------------------------------

    def revoke(self, snapshot_id, *, reason, takedown=True):
        """Withdraw a snapshot for good. A revoked snapshot is never published or restored."""
        if not self._reason(reason):
            raise PublicationBlocked("a revocation needs a reason that can be recorded")
        with self._owned(f"revoke:{snapshot_id}") as claim:
            purge_pending = self._reconcile_for_withdrawal(claim).purge_required
            record = self._lookup(snapshot_id)
            if record is None:
                raise PublicationBlocked("the snapshot is not registered")
            result = self._withdraw(record, claim, REVOKED, f"revoked: {reason.strip()}", takedown)
            return replace(result, purge_required=result.purge_required or purge_pending)

    @staticmethod
    def _reason(reason):
        """A reason is written into the record, so it must be storable text."""
        try:
            return type(reason) is str and bool(reason.strip()) and bool(canonical_bytes(reason))
        except ContractViolation:
            return False

    def _remove_pointer(self, pointer, claim):
        self.guard.check(claim)
        try:
            self.storage.delete(self._pointer_key, expected_version=pointer.version)
        except PreconditionFailed:
            raise ConcurrentPointerChange("the pointer changed during withdrawal") from None
        except ObjectNotFound:
            pass
        except StorageError as failure:
            self._settle(failure, lambda stored: stored is None)

    def _withdraw(self, record, claim, target, reason, takedown):
        """Durable intent, pointer removal if live, status change, optional takedown."""
        pointer = self._read_pointer()
        live = self._names(pointer, record.snapshot_id)
        earlier = record.withdrawal or {}
        pending = takedown or self._takedown_pending(record)
        if record.status == target and not live and (
                not pending or earlier.get("takedown_completed_at")):
            # Nothing left to withdraw. A purge can still be owed: the reconciliation before
            # this call may have failed and been passed over.
            purge_required = self._discharge_purge([record.snapshot_id], claim)
            return self._result(record, activated=False, purge_required=purge_required)
        keys = {self._pointer_key} if live else set()
        if pending:
            keys.update(map(storage_key, self.exporter.version_paths(record.snapshot_id)))
        if not earlier.get("purge_completed_at"):
            keys.update(earlier.get("purge_keys", ()))  # still owed from an earlier attempt
        if target == SUPERSEDED and record.status != PUBLISHED:
            target = record.status  # never activated in the registry: only the pointer goes
        record = self._save(record, claim, withdrawal={
            "target_status": target, "reason": reason, "intended_at": self._stamp(),
            "purge_keys": sorted(keys), "purge_completed_at": None,
            "expected_pointer_version": pointer.version if live else None,
            "takedown": pending, "takedown_completed_at": None,
            "guard_generation": claim.generation})
        if live:
            self._retire_stale(record.snapshot_id, claim)  # before the pointer goes: see below
            self._remove_pointer(pointer, claim)
        if record.status != target:
            record = self._transition(record, target, claim, reason, superseded_by=None)
        if pending:
            self._takedown(record, claim)
        purge_required = self._discharge_purge([record.snapshot_id], claim)
        return self._result(self.registry.get(record.snapshot_id), activated=live,
                            purge_required=purge_required)

    def _retire_stale(self, withdrawn_id, claim):
        """Nothing is live once the pointer is gone. A record still PUBLISHED from an
        unfinished finalization would otherwise be stranded without a pointer. Done before
        the pointer is removed, so a crash in between leaves a state reconcile understands."""
        try:
            stale = [record for record in self.registry.list()
                     if record.status == PUBLISHED and record.snapshot_id != withdrawn_id]
        except RegistryConflict:
            return  # an unreadable record must not stop a withdrawal
        for record in stale:
            self._transition(record, SUPERSEDED, claim,
                             "displaced: the live pointer was withdrawn before the registry "
                             "was finalized")

    @staticmethod
    def _purge_owed(record):
        """True once a withdrawal took effect and its edge copies are not purged yet."""
        withdrawal = record.withdrawal or {}
        if not withdrawal.get("purge_keys") or withdrawal.get("purge_completed_at"):
            return False
        # A revocation takes effect at REVOKED. A reversible one leaves PUBLISHED and may
        # have moved on since, for example to EXPIRED.
        return record.status == REVOKED or (
            withdrawal["target_status"] != REVOKED and record.status != PUBLISHED)

    def _owe_purge(self, record, claim):
        """A pointer landed late on a withdrawn snapshot: its purge is owed (again)."""
        withdrawal = record.withdrawal or {"target_status": record.status, "takedown": False}
        owed = [] if withdrawal.get("purge_completed_at") else withdrawal.get("purge_keys", [])
        if self._pointer_key in owed:
            return record
        return self._save(record, claim, withdrawal={
            **withdrawal, "purge_keys": sorted([*owed, self._pointer_key]),
            "purge_completed_at": None})

    def _discharge_purge(self, snapshot_ids, claim):
        """Purge what withdrawals removed. True while the purge is still owed: the
        obligation stays in the record, so a crash or a failed purge never loses it."""
        owing = [record for record in map(self.registry.get, sorted(snapshot_ids))
                 if self._purge_owed(record)]
        keys = sorted({key for record in owing for key in record.withdrawal["purge_keys"]})
        if not keys:
            return False
        if self._purge(keys):
            return True
        for record in owing:
            self._save(record, claim, withdrawal={**record.withdrawal,
                                                  "purge_completed_at": self._stamp()})
        return False

    @staticmethod
    def _takedown_pending(record):
        withdrawal = record.withdrawal or {}
        return bool(withdrawal.get("takedown")) and not withdrawal.get("takedown_completed_at")

    def _takedown(self, record, claim):
        """Remove a revoked version. The manifest goes first so the version stops loading.
        Completion is recorded, so an interrupted takedown is finished by reconcile()."""
        paths = self.exporter.version_paths(record.snapshot_id)
        removed = []
        for path in (paths[-1], *paths[:-1]):  # never the pointer path
            key = storage_key(path)
            try:
                version = self.storage.read(key).version
                if (key, version) in self._unanswered:  # reached again after a failed reconciliation
                    raise StorageError(f"an earlier delete of {key} has no known outcome and is not repeated")
                self.guard.check(claim)
                self.storage.delete(key, expected_version=version)
                removed.append(path)
            except ObjectNotFound:
                continue
            except PreconditionFailed:
                raise
            except StorageError:
                if not self.storage.capabilities.settled_writes:
                    self._unanswered.add((key, version))
                raise
        stored = self.registry.get(record.snapshot_id)
        self._save(stored, claim, withdrawal={**stored.withdrawal,
                                              "takedown_completed_at": self._stamp()},
                   history=stored.history + [self._entry(
                       stored.status, stored.status,
                       f"takedown removed {len(removed)} artifacts", claim)])
        return removed

    # ----- enforcement --------------------------------------------------------------

    def enforce(self) -> tuple:
        """Re-check current rights of every retained snapshot. Returns what was withdrawn.

        A proven denial revokes the snapshot and removes its artifacts, live or
        not. When the authority cannot answer, only the live pointer is removed
        and the snapshot stays restorable by rollback once rights are confirmed.
        """
        with self._owned("enforce") as claim:
            return self._reconcile_for_withdrawal(claim).withdrawn + self._sweep(claim)

    def _sweep(self, claim, only_live=False, phase="enforce"):
        try:
            live_id = self._live_id()
        except RegistryInconsistent:
            live_id = None  # an unreadable pointer serves nothing; stored versions still count
        now = self._clock()
        withdrawn, failure = [], None
        # The live snapshot first and read on its own: neither a version that cannot be
        # deleted nor an unreadable unrelated record may keep it served.
        live_record = self._lookup(live_id) if live_id is not None else None
        records = [live_record] if live_record is not None else []
        if not only_live:
            try:
                records += [record for record in self.registry.list()
                            if record.snapshot_id != live_id]
            except RegistryConflict as error:
                failure = error
        for listed in records:
            # Read again: withdrawing the live snapshot may have rewritten other records.
            record = self._lookup(listed.snapshot_id) or listed
            live = record.snapshot_id == live_id
            removed = record.status == REVOKED and not self._takedown_pending(record) and (
                (record.withdrawal or {}).get("takedown_completed_at"))
            if removed or (only_live and not live):
                continue
            try:
                try:
                    lineage = authorize(self.authority, self._record_entries(record), now, phase=phase)
                except PublicationBlocked as blocked:
                    if blocked.denied or live:
                        record = self._save(record, claim, authorizations=record.authorizations + [
                            blocked.lineage.to_dict()])
                    if blocked.denied:
                        withdrawn.append(self._withdraw(
                            record, claim, REVOKED,
                            "authorization denied: " + "; ".join(blocked.reasons), True))
                    elif live:
                        withdrawn.append(self._withdraw(
                            record, claim, SUPERSEDED,
                            "authorization could not be verified; pointer withdrawn", False))
                    continue
                if live and record.authorizations[-1]["digest"] != lineage.digest:
                    self._save(record, claim,
                               authorizations=record.authorizations + [lineage.to_dict()])
            except UnsettledWrite:
                raise
            except StorageError as error:
                failure = failure or error  # keep sweeping; report the first failure at the end
        if failure is not None:
            raise failure
        return tuple(withdrawn)

    def _enforce_live(self, claim, phase="enforce"):
        """Check the live snapshot only. Returns the withdrawals made, live one first.
        A proven denial there also reaches every other retained snapshot of the source."""
        withdrawn = self._sweep(claim, only_live=True, phase=phase)
        if withdrawn and withdrawn[0].status == REVOKED:
            withdrawn += self._sweep(claim, phase=phase)
        return withdrawn

    # ----- read-only ----------------------------------------------------------------

    def status(self) -> dict:
        pointer = self._read_pointer()
        live = None
        if pointer is not None:
            try:
                live = {"snapshot_id": self._pointer_snapshot(pointer), "version": pointer.version}
            except RegistryInconsistent:
                live = {"snapshot_id": None, "version": pointer.version, "unreadable": True}
        now_us = self._now_us()
        owner = self.guard.inspect()["owner"]
        return {"pointer": live,
                "guard_holder": owner["holder"] if owner else None,  # the token stays private
                "records": {record.snapshot_id: {
                    "status": record.status, "expires_at": record.expires_at,
                    "expired": now_us >= utc_micros(record.expires_at),
                    "takedown_pending": self._takedown_pending(record),
                    "purge_pending": self._purge_owed(record)}
                    for record in self.registry.list()}}
