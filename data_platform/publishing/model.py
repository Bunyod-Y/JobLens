"""Format-independent publication model. Pure data, no I/O and no Spark.

Instants are UTC epoch microseconds (``*_us``), the repository convention for
comparisons that must not depend on a client clock or time zone.
"""
from dataclasses import asdict, dataclass

# The only Gold datasets that may be projected into a public snapshot.
# The other five Gold datasets hold aggregates, salaries or operational
# evidence and have no approved public form in contract v1.
APPROVED_PROJECTIONS = {"jobs": "job_explorer", "facets": "filter_options"}
UNPUBLISHED_GOLD_DATASETS = ("homepage_metrics", "skill_demand", "market_trends",
                             "salary_statistics", "source_coverage")
FACETS = ("role", "country", "mode", "skill")


@dataclass(frozen=True)
class JobCard:
    """One row of Gold job_explorer, minus the Gold snapshot_id column."""
    row_id: int
    posting_key: str
    title: str
    company: str
    location: str | None
    country: str
    role_id: str
    mode: str | None
    published_at_us: int
    skill_ids: tuple[str, ...]
    source: str
    source_url: str


@dataclass(frozen=True)
class FacetOption:
    """One row of Gold filter_options, minus the Gold snapshot_id and translation_key
    columns. sort_order orders options; it is never exported."""
    facet: str
    value: str
    label: str
    sort_order: int
    row_ids: tuple[int, ...]


@dataclass(frozen=True)
class SourceEntry:
    """Public attribution and link policy of one approved source."""
    source_id: str
    label: str
    site_url: str
    link_origins: tuple[str, ...]


@dataclass(frozen=True)
class Coverage:
    countries: tuple[str, ...]
    roles: tuple[str, ...]


@dataclass(frozen=True)
class PublicSnapshot:
    """Everything an exporter may serialize. Nothing else reaches an artifact."""
    snapshot_id: str
    published_at_us: int
    expires_at_us: int
    jobs: tuple[JobCard, ...]
    facets: tuple[FacetOption, ...]
    sources: tuple[SourceEntry, ...]
    coverage: Coverage | None = None


@dataclass(frozen=True)
class GoldLineage:
    """Pinned identity of a Gold build.

    ``context_json`` is Gold's own inventory body (spec, input pins, table
    identities, barrier and internal grants) carried verbatim, and
    ``inventory_sha256`` is Gold's digest of exactly that text. The publisher
    verifies the pair and never rewrites either.
    """
    run_id: str
    snapshot_id: str
    source_id: str
    country_code: str
    role_id: str
    cutoff_us: int
    inventory_sha256: str
    context_json: str

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True)
class GoldSnapshot:
    lineage: GoldLineage
    jobs: tuple[JobCard, ...]
    facets: tuple[FacetOption, ...]


@dataclass(frozen=True)
class Grant:
    """One independent right of one source, evaluated at one instant."""
    source_id: str
    permission_type: str
    decision: str  # "GRANTED" | "DENIED"
    reason: str
    evaluated_at_us: int
    permission_id: str | None = None
    permission_version: int | None = None
    permission_status: str | None = None
    effective_from_us: int | None = None
    effective_to_us: int | None = None
    evidence_reference: str | None = None
    attribution_required: bool | None = None
    attribution_text: str | None = None
    attribution_url: str | None = None

    def to_dict(self):
        return asdict(self)

    def identity(self):
        """Everything except the evaluation instant and the free-text reason."""
        body = asdict(self)
        del body["evaluated_at_us"], body["reason"]
        return body


@dataclass(frozen=True)
class PermissionLineage:
    """A complete authorization evaluation: every source, every required right."""
    phase: str
    evaluated_at_us: int
    grants: tuple[Grant, ...]
    digest: str

    def to_dict(self):
        return {"phase": self.phase, "evaluated_at_us": self.evaluated_at_us,
                "digest": self.digest, "grants": [grant.to_dict() for grant in self.grants]}


@dataclass(frozen=True)
class Artifact:
    """One exported file. ``path`` is the absolute public URL path of the contract."""
    path: str
    data: bytes
    sha256: str
    role: str  # "data" | "manifest" | "pointer"

    @property
    def descriptor(self):
        return {"bytes": len(self.data), "sha256": self.sha256}


@dataclass(frozen=True)
class ExportBundle:
    """A validated export. ``data`` then ``manifest`` are immutable; ``pointer`` is mutable."""
    snapshot_id: str
    format_id: str
    data: tuple[Artifact, ...]
    manifest: Artifact
    pointer: Artifact
    record_count: int

    @property
    def immutable(self):
        """Upload order. The manifest is last: it is the commit marker of a version."""
        return (*self.data, self.manifest)

    def digests(self):
        return {artifact.path: artifact.descriptor
                for artifact in (*self.immutable, self.pointer)}


@dataclass(frozen=True)
class VerifiedSnapshot:
    """Result of an independent consumer-equivalent read of stored bytes."""
    snapshot_id: str
    published_at_us: int
    expires_at_us: int
    record_count: int
    sources: tuple[SourceEntry, ...]
    digests: dict
