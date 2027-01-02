"""Publication gates: environment flags, channels and source rights. FAIL CLOSED.

Two channels exist and they cannot be mixed. The test channel rehearses
publication into non-public storage with synthetic sources while every
application safety switch is off, exactly the isolation Gold requires. The
public channel needs production, ALLOW_PUBLICATION, public-capable storage
and sources on an explicit allowlist, each independently. That allowlist is
empty and no public storage adapter exists in this phase, so the public
channel cannot complete whatever the flags say.

Every source needs three independent rights, evaluated at the current
instant by the shared resolver semantics. Contract v1 has no metrics export,
so the public metrics rights (PUBLIC_AGGREGATES, PUBLIC_SALARY_DATA,
PUBLIC_SKILL_ANALYTICS) are never consulted and ALLOW_PUBLIC_METRICS must
stay off.

A denial is either proven (the authority gave a well-formed answer and that
answer does not grant) or unverified (the authority raised, answered another
question, or returned something malformed). Both block publication. Only a
proven denial justifies an irreversible takedown.
"""
from abc import ABC, abstractmethod
from datetime import datetime
from enum import Enum

from .canonical import canonical_bytes, epoch_micros, sha256_hex
from .errors import ContractViolation, PublicationBlocked
from .exporter import CONTRACT_BLOCKED_SOURCES
from .model import Grant, PermissionLineage, SourceEntry
from .urls import parse_https_url, private_parameter_keys

PUBLICATION_RIGHTS = ("PUBLIC_LISTINGS", "PUBLIC_JSON_REDISTRIBUTION", "CDN_DISTRIBUTION")
SYNTHETIC_SOURCES = frozenset({"mocksource", "mock", "test_publisher"})
# Sources the project owner has cleared for real publication. None in this phase.
APPROVED_PUBLIC_SOURCES = frozenset()
GRANTED = "GRANTED"
DENIED = "DENIED"

# Attribution and link policy of the synthetic fixture sources. Hosts match the
# link allowlist Gold applies to these sources.
SYNTHETIC_SOURCE_POLICY = {
    "test_publisher": SourceEntry("test_publisher", "Fixture Publisher",
                                  "https://publisher.example", ("https://publisher.example",)),
    "mocksource": SourceEntry("mocksource", "Mock Source", "https://example.invalid",
                              ("https://example.invalid",)),
    "mock": SourceEntry("mock", "Mock Source", "https://example.invalid",
                        ("https://example.invalid",)),
}

# What Adzuna's terms require on every advert. Having this entry approves nothing: see
# APPROVED_PUBLIC_SOURCES, the rights above and the block in the snapshot contract.
ADZUNA_SOURCE_POLICY = {
    "adzuna": SourceEntry("adzuna", "Adzuna", "https://www.adzuna.co.uk/", ("https://www.adzuna.co.uk",)),
}


class Channel(str, Enum):
    TEST = "test"      # rehearsal: non-public storage, synthetic sources only
    PUBLIC = "public"  # real publication


class PermissionAuthority(ABC):
    @abstractmethod
    def evaluate(self, source_id: str, permission_type: str, at: datetime) -> Grant:
        """One right of one source at one instant, with its evidence and attribution."""


def environment_problems(settings, channel, capabilities, sources=(),
                         public_sources=APPROVED_PUBLIC_SOURCES) -> list:
    """Every reason the environment forbids this channel. Empty means allowed."""
    problems = []
    try:
        settings.validate_settings()
        flags = {name: getattr(settings, name) for name in
                 ("ALLOW_EXTERNAL_CALLS", "ALLOW_PUBLICATION", "ALLOW_PUBLIC_METRICS")}
        environment = settings.ENVIRONMENT
        test_calls = settings.APPROVED_TEST_CALLS_REMAINING
    except Exception:
        return ["application settings failed validation"]
    if any(type(value) is not bool for value in flags.values()) or type(test_calls) is not int:
        return ["application safety switches have the wrong type"]
    if any(type(source) is not str for source in sources):
        return ["a source id is not text"]
    if flags["ALLOW_PUBLIC_METRICS"]:
        problems.append("ALLOW_PUBLIC_METRICS must stay False: contract v1 has no metrics export")
    if not all(getattr(capabilities, name, None) is True for name in (
            "conditional_create", "conditional_replace", "conditional_delete", "strong_readback")):
        problems.append("storage lacks conditional writes or read-after-write consistency")
    sources = sorted(set(sources))
    if any(source.lower() in CONTRACT_BLOCKED_SOURCES for source in sources):
        problems.append("a source is blocked by the public snapshot contract")
    synthetic = [source for source in sources if source in SYNTHETIC_SOURCES]
    if channel is Channel.TEST:
        if environment != "test":
            problems.append("the test channel requires ENVIRONMENT=test")
        if flags["ALLOW_PUBLICATION"] or flags["ALLOW_EXTERNAL_CALLS"] or test_calls != 0:
            problems.append("the test channel requires isolated test defaults")
        if getattr(capabilities, "visibility", None) != "test":
            problems.append("the test channel never writes to public storage")
        if len(synthetic) != len(sources):
            problems.append("the test channel publishes synthetic sources only")
    elif channel is Channel.PUBLIC:
        if environment != "production":
            problems.append("the public channel requires ENVIRONMENT=production")
        if flags["ALLOW_PUBLICATION"] is not True:
            problems.append("application config ALLOW_PUBLICATION=False")
        if getattr(capabilities, "visibility", None) != "public":
            problems.append("the public channel requires public storage")
        if not (getattr(capabilities, "cache_control", None) is True
                and getattr(capabilities, "purge", None) is True):
            problems.append("public storage must store cache headers and purge edge caches")
        if synthetic:
            problems.append("synthetic sources can never be published publicly")
        if any(source not in public_sources for source in sources):
            problems.append("a source is not on the approved public source list")
    else:
        problems.append("unknown publication channel")
    return problems


def lineage_digest(grants) -> str:
    """Digest of grant identities, independent of when they were evaluated."""
    return sha256_hex(canonical_bytes([grant.identity() for grant in grants], js_safe=False))


UNVERIFIED = ("authority could not answer", "evaluation does not match the request",
              "answer is not well formed")


def _well_formed(grant) -> bool:
    """A denial needs only its decision. A grant must carry every field with its type."""
    def optional(value, kind):
        return value is None or type(value) is kind

    if type(grant.decision) is not str or grant.decision not in (GRANTED, DENIED):
        return False
    if grant.decision == DENIED:
        return optional(grant.permission_status, str)
    return (type(grant.permission_id) is str and type(grant.permission_version) is int
            and type(grant.permission_status) is str and type(grant.effective_from_us) is int
            and optional(grant.effective_to_us, int) and optional(grant.evidence_reference, str)
            and type(grant.attribution_required) is bool
            and optional(grant.attribution_text, str) and optional(grant.attribution_url, str))


def _denial(grant, source, right, instant, entry):
    """First reason this grant does not authorize publication, or None."""
    if type(grant) is not Grant:
        return UNVERIFIED[0]
    try:
        canonical_bytes(grant.to_dict(), js_safe=False)
    except ContractViolation:
        return UNVERIFIED[0]  # an answer that cannot even be recorded is no answer
    if (grant.source_id, grant.permission_type, grant.evaluated_at_us) != (source, right, instant):
        return UNVERIFIED[1]
    if not _well_formed(grant):
        return UNVERIFIED[2]
    if grant.decision != GRANTED:
        known = grant.permission_status in ("PENDING", "APPROVED", "DENIED", "REVOKED")
        return "denied" + (f" ({grant.permission_status})" if known else "")
    if not grant.permission_id.strip():
        return "grant has no identity"
    if grant.permission_version < 1:
        return "grant has no version"
    if grant.permission_status != "APPROVED":
        return "grant is not APPROVED"
    if grant.effective_from_us > instant:
        return "grant is not yet effective"
    if grant.effective_to_us is not None and grant.effective_to_us <= instant:
        return "grant has expired"
    if not (grant.evidence_reference or "").strip():
        return "grant has no evidence reference"
    if grant.attribution_required:
        try:
            if private_parameter_keys(parse_https_url(grant.attribution_url)):
                raise ContractViolation("credential-like parameter")
        except ContractViolation:
            return "required attribution link is missing or unsafe"
        if not (grant.attribution_text or "").strip():
            return "required attribution text is missing"
        if (entry.label, entry.site_url) != (grant.attribution_text, grant.attribution_url):
            return "published attribution differs from the required attribution"
    return None


def authorize(authority, sources, at, *, phase) -> PermissionLineage:
    """Evaluate every right of every source now. Raise PublicationBlocked on any denial.

    Rights are independent: all are evaluated even after a denial, and each
    denial is reported. Reasons name the source and right, never evidence.
    The raised error carries what was evaluated (``lineage``), the sources
    with a proven denial (``denied``) and the sources the authority could not
    answer for (``unverified``).
    """
    instant = epoch_micros(at)
    grants, reasons, denied, unverified = [], [], set(), set()
    if not sources:
        reasons.append("no source to authorize")
    for source in sorted(sources):
        for right in PUBLICATION_RIGHTS:
            try:
                grant = authority.evaluate(source, right, at)
            except Exception:
                grant = None  # an unanswerable question is a denial
            cause = _denial(grant, source, right, instant, sources[source])
            if cause:
                reasons.append(f"{source}/{right}: {cause}")
                (unverified if cause in UNVERIFIED else denied).add(source)
            if type(grant) is Grant and cause != UNVERIFIED[0]:
                grants.append(grant)
    grants.sort(key=lambda grant: (grant.source_id, grant.permission_type))
    lineage = PermissionLineage(phase, instant, tuple(grants), lineage_digest(grants))
    if reasons:
        blocked = PublicationBlocked("publication is not authorized", reasons=reasons)
        blocked.lineage = lineage  # what was evaluated, for the private record
        blocked.denied = frozenset(denied)
        blocked.unverified = frozenset(unverified - denied)
        raise blocked
    return lineage
