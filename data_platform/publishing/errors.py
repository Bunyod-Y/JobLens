"""Publisher error taxonomy. Every failure is a refusal: nothing is published by default.

``code`` is a safe classification for registries and logs. Messages and
``reasons`` never carry row content, evidence text or credentials.
"""


class PublicationError(Exception):
    """Base class. ``reasons`` lists every independent problem that was found."""

    code = "PUBLICATION_ERROR"

    def __init__(self, message, *, reasons=()):
        super().__init__(message)
        self.reasons = tuple(reasons)


class PublicationBlocked(PublicationError):
    """A gate denied the operation: flags, readiness, authorization, expiry or order."""

    code = "PUBLICATION_BLOCKED"


class RollbackRefused(PublicationBlocked):
    """The rollback target is not eligible. Revocation and expiry always win."""

    code = "ROLLBACK_REFUSED"


class ContractViolation(PublicationError):
    """An artifact does not satisfy the public snapshot contract."""

    code = "CONTRACT_VIOLATION"


class PayloadBudgetExceeded(ContractViolation):
    """An artifact is larger than the payload budget. Listings are never truncated."""

    code = "PAYLOAD_BUDGET_EXCEEDED"


class ArtifactIntegrityError(PublicationError):
    """Stored bytes differ from the bytes that were validated."""

    code = "ARTIFACT_INTEGRITY"


class LineageConflict(PublicationError):
    """The Gold snapshot no longer matches the lineage pinned by the publication."""

    code = "LINEAGE_CONFLICT"


class PublisherBusy(PublicationError):
    """Another publisher owns the guard. Ownership is never stolen."""

    code = "PUBLISHER_BUSY"


class OwnershipLost(PublicationError):
    """The guard no longer names this attempt as the owner."""

    code = "OWNERSHIP_LOST"


class ConcurrentPointerChange(PublicationError):
    """The pointer changed between the read and the conditional write."""

    code = "POINTER_CONFLICT"


class RegistryConflict(PublicationError):
    """A registry record changed concurrently or an immutable field was altered."""

    code = "REGISTRY_CONFLICT"


class IllegalTransition(RegistryConflict):
    """The requested lifecycle transition is not part of the state machine."""

    code = "ILLEGAL_TRANSITION"


class RegistryInconsistent(PublicationError):
    """Pointer and registry disagree in a way that needs an operator."""

    code = "REGISTRY_INCONSISTENT"


class StorageError(PublicationError):
    """The storage adapter could not complete or could not confirm an operation."""

    code = "STORAGE_ERROR"


class ObjectExists(StorageError):
    code = "OBJECT_EXISTS"


class ObjectNotFound(StorageError):
    code = "OBJECT_NOT_FOUND"


class PreconditionFailed(StorageError):
    code = "PRECONDITION_FAILED"


class UnsupportedCapability(StorageError):
    code = "UNSUPPORTED_CAPABILITY"


class UnsettledWrite(StorageError):
    """A pointer write, a pointer removal or an artifact upload failed without a known
    outcome and may still take effect.

    The publisher keeps the guard owned: nobody may act until the write is
    known to have landed or to be dead.
    """

    code = "UNSETTLED_WRITE"
