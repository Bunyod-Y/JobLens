"""Single-publisher ownership, separate from the Gold writer guard.

One owner at a time, identified by a random token and a generation that only
grows. Ownership never expires and is never stolen: a timeout proves nothing
about a stalled publisher. After a hard kill an operator releases the exact
recorded owner once the old process is known to be gone.

The guard serializes publishers. It is not what keeps two publications from
corrupting each other: artifacts are create-only, registry writes are
revision-checked and the pointer moves by compare-and-swap, so a publisher
that lost ownership still cannot overwrite anything. It does order a
revocation against a concurrent activation; reconciliation is the backstop
there and removes a pointer that lands on a revoked snapshot.
"""
from abc import ABC, abstractmethod
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from . import _localfs
from .canonical import canonical_bytes, epoch_micros, strict_loads
from .errors import ContractViolation, OwnershipLost, PublisherBusy, StorageError

RESOURCE = "publisher"
TERMINATION_CONFIRMED = "previous publisher process is confirmed terminated"


@dataclass(frozen=True)
class GuardClaim:
    resource: str
    generation: int
    token: str
    holder: str
    acquired_at_us: int


class PublisherGuard(ABC):
    @abstractmethod
    def acquire(self, holder: str) -> GuardClaim:
        """Take ownership or raise PublisherBusy. Never waits, never steals."""

    @abstractmethod
    def check(self, claim: GuardClaim) -> None:
        """Raise OwnershipLost unless the claim is the exact current owner."""

    @abstractmethod
    def release(self, claim: GuardClaim) -> None:
        """Give up ownership held by exactly this claim."""

    @abstractmethod
    def unresolved_writes(self) -> tuple:
        """Ids of writes of this adapter that raised and may still take effect. Empty when every
        failed write is known to have landed or to be dead. The publisher never gives up its
        guard while one is left. A wrapper must pass the answer of the inner adapter on."""

    @abstractmethod
    def inspect(self) -> dict:
        """Current owner evidence for operators."""

    @abstractmethod
    def force_release(self, *, generation: int, token: str, holder: str, confirmation: str) -> None:
        """Operator recovery after a publisher died while owning the guard."""


class LocalPublisherGuard(PublisherGuard):
    """File-backed guard for tests and rehearsals.

    The state is provisioned once, explicitly. A missing state file is never
    recreated on use: that would silently reset the generation and hand out
    ownership while an earlier owner may still be running.
    """

    def __init__(self, directory, clock=None):
        self._directory = _localfs.refuse_served(directory)
        self._state = self._directory / "publisher_guard.json"
        self._lock = self._directory / ".jl-guard.lock"
        self._staging = self._directory / _localfs.STAGING
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def unresolved_writes(self):
        return ()  # local writes are synchronous: one that raised is over

    @classmethod
    def provision(cls, directory, clock=None):
        """Create the unowned guard at generation 0. An existing guard is left untouched."""
        guard = cls(directory, clock)
        _localfs.make_directory(guard._directory)
        _localfs.write_new(guard._state, canonical_bytes(
            {"resource": RESOURCE, "generation": 0, "owner": None}), guard._staging)
        return guard

    @property
    def location(self) -> Path:
        return self._directory

    def _read(self):
        try:
            state = strict_loads(self._state.read_bytes())
            owner = state["owner"]
            valid = (set(state) == {"resource", "generation", "owner"}
                     and state["resource"] == RESOURCE and type(state["generation"]) is int
                     and state["generation"] >= 0
                     and (owner is None or (set(owner) == {"token", "holder", "acquired_at_us"}
                                            and all(type(owner[k]) is str and owner[k]
                                                    for k in ("token", "holder"))
                                            and type(owner["acquired_at_us"]) is int)))
        except (OSError, ContractViolation, KeyError, TypeError, StorageError):
            valid = False
        if not valid:
            raise OwnershipLost("publisher guard state is missing or invalid")
        return state

    def _owned_by(self, state, generation, token, holder):
        owner = state["owner"]
        return (owner is not None and state["generation"] == generation
                and owner["token"] == token and owner["holder"] == holder)

    def acquire(self, holder):
        if type(holder) is not str or not holder:
            raise OwnershipLost("a guard holder name is required")
        with _localfs.FileLock(self._lock):
            state = self._read()
            if state["owner"] is not None:
                raise PublisherBusy(
                    f"publisher guard is owned by {state['owner']['holder']} "
                    f"(generation {state['generation']}), including interrupted attempts")
            claim = GuardClaim(RESOURCE, state["generation"] + 1, uuid4().hex, holder,
                               epoch_micros(self._clock()))
            owner = {key: value for key, value in asdict(claim).items()
                     if key in ("token", "holder", "acquired_at_us")}
            _localfs.replace_atomic(self._state, canonical_bytes(
                {"resource": RESOURCE, "generation": claim.generation, "owner": owner}), self._staging)
            return claim

    def check(self, claim):
        with _localfs.FileLock(self._lock):
            if not self._owned_by(self._read(), claim.generation, claim.token, claim.holder):
                raise OwnershipLost("stale or missing publisher ownership")

    def _free(self, generation, token, holder):
        state = self._read()
        if not self._owned_by(state, generation, token, holder):
            raise OwnershipLost("stale or missing publisher ownership")
        _localfs.replace_atomic(self._state, canonical_bytes(
            {"resource": RESOURCE, "generation": state["generation"], "owner": None}), self._staging)

    def release(self, claim):
        with _localfs.FileLock(self._lock):
            self._free(claim.generation, claim.token, claim.holder)

    def inspect(self):
        with _localfs.FileLock(self._lock):
            return self._read()

    def force_release(self, *, generation, token, holder, confirmation):
        if confirmation != TERMINATION_CONFIRMED:
            raise OwnershipLost("termination of the previous publisher is not confirmed")
        with _localfs.FileLock(self._lock):
            self._free(generation, token, holder)
