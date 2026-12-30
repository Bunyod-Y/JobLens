"""Format-independent exporter interface and the JSON v1 implementation.

An exporter turns the publication model into artifact bytes and can read
those bytes back the way a consumer would. export() ends by running verify()
on its own output, so one implementation judges both a fresh export and
whatever storage later returns.

verify() applies the stricter of three rule sets on every field: the
repository JSON Schema (the export allowlist), the browser reader in
web/src/lib/snapshot.ts (the consumer that decides whether a snapshot loads)
and the publisher's own determinism rules. Violations are refusals: rows are
never dropped, truncated, renumbered or repaired here.
"""
from abc import ABC, abstractmethod
import re

from .canonical import (canonical_bytes, js_trimmed, sha256_hex, strict_loads, utc_micros,
                        utc_text, utf16_length)
from .errors import (ArtifactIntegrityError, ContractViolation, ObjectNotFound,
                     PayloadBudgetExceeded)
from .model import (FACETS, Artifact, Coverage, ExportBundle, FacetOption, JobCard,
                    PublicSnapshot, SourceEntry, VerifiedSnapshot)
from .schema import ContractSchema
from .urls import PRIVATE_PARAMETER, is_bare_origin, parse_https_url, private_parameter_keys

# Payload budget: 2,000,000 bytes (decimal) of uncompressed UTF-8 for one whole
# snapshot, that is jobs.json + facets.json + manifest.json + current.json
# together. A snapshot over budget blocks the publication: listings are never
# dropped to fit. The Phase 7 frontend reader allows 2 MiB per data file, so
# everything within this budget also passes there; it additionally limits
# manifest.json and current.json to 256 KiB each, which is applied here too.
MAX_SNAPSHOT_BYTES = 2_000_000
MAX_CONTROL_BYTES = 256 * 1024
SCHEMA_VERSION = 1
POINTER_PATH = "/data/current.json"
CONTRACT_BLOCKED_SOURCES = frozenset({"adzuna", "remotive"})  # compared on the lowercase id

# Explicit allowlists. Tests assert that they equal the schema's property sets.
POINTER_FIELDS = ("snapshot_id", "schema_version", "manifest_url", "published_at", "expires_at")
MANIFEST_FIELDS = ("snapshot_id", "schema_version", "published_at", "coverage", "sources", "files")
COVERAGE_FIELDS = ("countries", "roles")
SOURCE_FIELDS = ("public_index", "label", "site_url", "link_origins")
FILE_FIELDS = ("url", "bytes", "sha256")
DATA_FILES = ("jobs", "facets")
JOBS_FIELDS = ("schema_version", "snapshot_id", "jobs")
JOB_FIELDS = ("row_id", "posting_key", "title", "company", "location", "country", "role_id",
              "mode", "published_at", "skill_ids", "source", "source_url")
JOB_OPTIONAL_FIELDS = ("location", "mode")
FACETS_FIELDS = ("schema_version", "snapshot_id", "facets")
FACET_OPTION_FIELDS = ("id", "label", "rows")

_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", re.ASCII)
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")  # refused anywhere in text by the Phase 7 frontend reader
_COUNTRY = re.compile(r"[A-Z]{2}", re.ASCII)
_SHA256 = re.compile(r"[a-f0-9]{64}", re.ASCII)
_FORBIDDEN_NAMES = frozenset({
    "description", "job_description", "seniority", "seniority_level", "business_hash",
    "payload", "payload_hash", "run_id", "bronze_run_id", "silver_run_id", "metrics",
    "aggregates", "translation_key", "sort_order", "evidence", "evidence_reference",
    "permission_id", "permission_version", "grants", "pins", "lineage", "inventory_sha256",
    "email", "phone", "posting_count", "company_count", "demand_ratio", "median"})
_FORBIDDEN_PREFIXES = ("salary", "seniority", "aggregate", "metric", "permission", "evidence",
                       "attribution", "unapproved")
_FORBIDDEN_SUFFIXES = ("_count", "_ratio", "_hash", "_p25", "_p75", "_median")
_MAX_REPORTED = 50


def version_path(snapshot_id: str, name: str) -> str:
    return f"/data/v/{snapshot_id}/{name}.json"


def _forbidden(name):
    lowered = name.lower()
    return (lowered in _FORBIDDEN_NAMES or lowered.startswith(_FORBIDDEN_PREFIXES)
            or lowered.endswith(_FORBIDDEN_SUFFIXES) or bool(PRIVATE_PARAMETER.search(name)))


def forbidden_keys(document, path="$") -> list:
    """Paths of object keys, at any depth, that must never appear in a public artifact."""
    found = []
    if type(document) is dict:
        for name, value in document.items():
            if type(name) is not str or _forbidden(name):
                found.append(f"{path}.{name}")
            found += forbidden_keys(value, f"{path}.{name}")
    elif type(document) in (list, tuple):
        for index, value in enumerate(document):
            found += forbidden_keys(value, f"{path}[{index}]")
    return sorted(set(found))


def _text(value, limit) -> bool:
    return (type(value) is str and js_trimmed(value) and 1 <= utf16_length(value) <= limit
            and not _CONTROL.search(value))


def _id(value) -> bool:
    return _text(value, 64) and bool(_ID.fullmatch(value))


def _descriptor(data) -> dict:
    return {"bytes": len(data), "sha256": sha256_hex(data)}


def _budget(path, size):
    data_file = path.rsplit("/", 1)[-1] in ("jobs.json", "facets.json")
    limit = MAX_SNAPSHOT_BYTES if data_file else MAX_CONTROL_BYTES
    if size > limit:
        raise PayloadBudgetExceeded(
            f"{path} is {size} bytes; the budget is {limit} bytes of uncompressed UTF-8 "
            "for this file")


def _snapshot_budget(sizes):
    total = sum(sizes)
    if total > MAX_SNAPSHOT_BYTES:
        raise PayloadBudgetExceeded(
            f"the snapshot is {total} bytes; the budget is {MAX_SNAPSHOT_BYTES} bytes of "
            "uncompressed UTF-8 for its four files together")


def _sequence(value, item_type):
    return type(value) in (tuple, list) and all(type(item) is item_type for item in value)


def _model_problems(snapshot):
    """Shape of the model itself. Wrong types are refused here, never coerced or iterated."""
    problems = []
    if type(snapshot.snapshot_id) is not str:
        problems.append("snapshot_id: not text")
    if not _sequence(snapshot.jobs, JobCard) or not _sequence(snapshot.facets, FacetOption) \
            or not _sequence(snapshot.sources, SourceEntry):
        return problems + ["snapshot: jobs, facets and sources must be sequences of model rows"]
    for index, card in enumerate(snapshot.jobs):
        if type(card.row_id) is not int or type(card.published_at_us) is not int \
                or type(card.posting_key) is not str or not _sequence(card.skill_ids, str):
            problems.append(f"jobs[{index}]: row_id, published_at_us, posting_key or skill_ids "
                            "has the wrong type")
    for index, option in enumerate(snapshot.facets):
        if type(option.sort_order) is not int or type(option.value) is not str \
                or type(option.facet) is not str or not _sequence(option.row_ids, int):
            problems.append(f"facets[{index}]: facet, sort_order, value or row_ids has the wrong type")
    for index, entry in enumerate(snapshot.sources):
        if type(entry.source_id) is not str or not _sequence(entry.link_origins, str):
            problems.append(f"sources[{index}]: source_id or link_origins has the wrong type")
    coverage = snapshot.coverage
    if coverage is not None and not (type(coverage) is Coverage
                                     and _sequence(coverage.countries, str)
                                     and _sequence(coverage.roles, str)):
        problems.append("coverage: countries and roles must be sequences of text")
    return problems


def _refuse(document, problems):
    shown = problems[:_MAX_REPORTED]
    if len(problems) > _MAX_REPORTED:
        shown.append(f"{len(problems) - _MAX_REPORTED} further problems")
    raise ContractViolation(f"{document} violates the public snapshot contract", reasons=shown)


class SnapshotExporter(ABC):
    """Serialization format of a public snapshot. The publisher is unaware of the format."""

    format_id: str
    schema_version: int
    pointer_path: str  # the one mutable object; everything else is immutable per version

    @abstractmethod
    def export(self, snapshot: PublicSnapshot) -> ExportBundle:
        """Serialize and self-verify. Raise ContractViolation instead of altering data."""

    @abstractmethod
    def verify(self, pointer: bytes, fetch, *, expected=None) -> VerifiedSnapshot:
        """Consumer-equivalent read of stored bytes. fetch(path) returns bytes."""

    @abstractmethod
    def pointer_bytes(self, snapshot_id: str, published_at_us: int, expires_at_us: int) -> bytes:
        """The pointer document of a snapshot. Deterministic for fixed arguments."""

    @abstractmethod
    def pointer_snapshot_id(self, pointer: bytes) -> str:
        """Strict parse of a pointer; returns the snapshot it activates."""

    @abstractmethod
    def version_paths(self, snapshot_id: str) -> tuple:
        """Immutable artifact paths of a version. The manifest is last."""


class JsonSnapshotExporter(SnapshotExporter):
    """Public snapshot contract v1: current.json, manifest.json, jobs.json, facets.json."""

    format_id = "json-v1"
    schema_version = SCHEMA_VERSION
    pointer_path = POINTER_PATH

    def __init__(self, schema: ContractSchema | None = None):
        self._schema = schema or ContractSchema.load()

    def version_paths(self, snapshot_id):
        return tuple(version_path(snapshot_id, name) for name in (*DATA_FILES, "manifest"))

    def pointer_bytes(self, snapshot_id, published_at_us, expires_at_us):
        return canonical_bytes({
            "snapshot_id": snapshot_id, "schema_version": SCHEMA_VERSION,
            "manifest_url": version_path(snapshot_id, "manifest"),
            "published_at": utc_text(published_at_us), "expires_at": utc_text(expires_at_us)})

    def pointer_snapshot_id(self, pointer):
        return self._pointer(self._document("pointer", POINTER_PATH, pointer))[0]

    # ----- export -----------------------------------------------------------------

    def export(self, snapshot):
        sid = snapshot.snapshot_id
        problems = _model_problems(snapshot)
        if problems:
            _refuse("snapshot model", problems)
        source_ids = [entry.source_id for entry in snapshot.sources]
        if len(set(source_ids)) != len(source_ids):
            problems.append("sources: duplicate source entry")
        groups = {facet: [] for facet in FACETS}
        for option in snapshot.facets:
            if option.facet not in groups:
                problems.append("facets: unknown facet group")
            else:
                groups[option.facet].append(option)
        for facet, options in groups.items():
            options.sort(key=lambda option: (option.sort_order, option.value))
            if [option.sort_order for option in options] != list(range(len(options))):
                problems.append(f"facets.{facet}: sort order is not contiguous from zero")
        if problems:
            _refuse("snapshot model", problems)

        jobs = []
        for card in sorted(snapshot.jobs, key=lambda card: (card.row_id, card.posting_key)):
            job = {"row_id": card.row_id, "posting_key": card.posting_key, "title": card.title,
                   "company": card.company, "country": card.country, "role_id": card.role_id,
                   "published_at": utc_text(card.published_at_us),
                   "skill_ids": list(card.skill_ids), "source": card.source,
                   "source_url": card.source_url}
            for name in JOB_OPTIONAL_FIELDS:  # absent optional fields are omitted, never null
                if getattr(card, name) is not None:
                    job[name] = getattr(card, name)
            jobs.append(job)
        facets = {facet: [{"id": option.value, "label": option.label, "rows": list(option.row_ids)}
                          for option in options] for facet, options in groups.items()}
        version = {"schema_version": SCHEMA_VERSION, "snapshot_id": sid}
        data = tuple(
            Artifact(version_path(sid, name), body, sha256_hex(body), "data")
            for name, body in (("jobs", canonical_bytes({**version, "jobs": jobs})),
                               ("facets", canonical_bytes({**version, "facets": facets}))))
        for artifact in data:
            _budget(artifact.path, len(artifact.data))
        manifest = {**version, "published_at": utc_text(snapshot.published_at_us),
                    "sources": {entry.source_id: {"public_index": True, "label": entry.label,
                                                  "site_url": entry.site_url,
                                                  "link_origins": list(entry.link_origins)}
                                for entry in snapshot.sources},
                    "files": {name: {"url": artifact.path, **artifact.descriptor}
                              for name, artifact in zip(DATA_FILES, data)}}
        if snapshot.coverage is not None:
            manifest["coverage"] = {"countries": list(snapshot.coverage.countries),
                                    "roles": list(snapshot.coverage.roles)}
        manifest_bytes = canonical_bytes(manifest)
        pointer_bytes = self.pointer_bytes(sid, snapshot.published_at_us, snapshot.expires_at_us)
        bundle = ExportBundle(
            snapshot_id=sid, format_id=self.format_id, data=data,
            manifest=Artifact(version_path(sid, "manifest"), manifest_bytes,
                              sha256_hex(manifest_bytes), "manifest"),
            pointer=Artifact(POINTER_PATH, pointer_bytes, sha256_hex(pointer_bytes), "pointer"),
            record_count=len(jobs))
        stored = {artifact.path: artifact.data for artifact in bundle.immutable}

        def fetch(path):
            if path not in stored:
                raise ObjectNotFound(path)
            return stored[path]

        self.verify(pointer_bytes, fetch, expected=bundle.digests())
        return bundle

    # ----- verify -----------------------------------------------------------------

    def _document(self, definition, path, data):
        _budget(path, len(data))
        document = strict_loads(data)
        problems = self._schema.validate(definition, document)
        scanned = document
        if definition == "manifest" and type(document) is dict and type(
                document.get("sources")) is dict:
            # Keys of sources are source ids (data), not field names; the id rule covers them.
            scanned = {**document, "sources": list(document["sources"].values())}
        problems += [f"{key}: forbidden field" for key in forbidden_keys(scanned)]
        if problems:
            _refuse(path, problems)
        return document

    @staticmethod
    def _only(value, allowed, where, problems):
        if set(value) - set(allowed):
            problems.append(f"{where}: field outside the export allowlist")

    def _pointer(self, pointer):
        problems = []
        self._only(pointer, POINTER_FIELDS, "$", problems)
        sid = pointer["snapshot_id"]
        if not _id(sid):
            problems.append("$.snapshot_id: not an id")
        if type(pointer["schema_version"]) is not int or pointer["schema_version"] != SCHEMA_VERSION:
            problems.append("$.schema_version: unsupported")
        if pointer["manifest_url"] != version_path(sid, "manifest"):
            problems.append("$.manifest_url: does not name this snapshot's manifest")
        published = self._instant(pointer["published_at"], "$.published_at", problems)
        expires = self._instant(pointer["expires_at"], "$.expires_at", problems)
        if published is not None and expires is not None and expires <= published:
            problems.append("$.expires_at: not after published_at")
        if problems:
            _refuse(POINTER_PATH, problems)
        return sid, published, expires

    @staticmethod
    def _instant(text, where, problems):
        """Both contract v1 forms are read, whole seconds and .sssZ; only .sssZ is written."""
        try:
            return utc_micros(text)
        except ContractViolation:
            problems.append(f"{where}: not a contract UTC timestamp")
            return None

    def _version(self, document, sid, problems):
        if (document["snapshot_id"] != sid or type(document["schema_version"]) is not int
                or document["schema_version"] != SCHEMA_VERSION):
            problems.append("$: snapshot_id or schema_version does not match the pointer")

    def _manifest(self, manifest, sid, published_us, path):
        problems = []
        self._only(manifest, MANIFEST_FIELDS, "$", problems)
        self._version(manifest, sid, problems)
        if self._instant(manifest["published_at"], "$.published_at", problems) != published_us:
            problems.append("$.published_at: differs from the pointer")
        if "coverage" in manifest:
            self._only(manifest["coverage"], COVERAGE_FIELDS, "$.coverage", problems)
        sources = {}
        for key, source in manifest["sources"].items():
            where = f"$.sources.{key}"
            self._only(source, SOURCE_FIELDS, where, problems)
            if not _id(key) or key.lower() in CONTRACT_BLOCKED_SOURCES:
                problems.append(f"{where}: source is not publishable under this contract")
            if source["public_index"] is not True:
                problems.append(f"{where}.public_index: must be true")
            if not _text(source["label"], 240):
                problems.append(f"{where}.label: not bounded trimmed text")
            if not self._link(source["site_url"]):
                problems.append(f"{where}.site_url: not a safe https link")
            origins = source["link_origins"]
            if not origins or len(set(origins)) != len(origins) or not all(
                    is_bare_origin(origin) for origin in origins):
                problems.append(f"{where}.link_origins: not unique bare https origins")
            sources[key] = SourceEntry(key, source["label"], source["site_url"], tuple(origins))
        self._only(manifest["files"], DATA_FILES, "$.files", problems)
        for name in DATA_FILES:
            descriptor = manifest["files"][name]
            where = f"$.files.{name}"
            self._only(descriptor, FILE_FIELDS, where, problems)
            if descriptor["url"] != version_path(sid, name):
                problems.append(f"{where}.url: does not name this snapshot's file")
            if not _SHA256.fullmatch(descriptor["sha256"]):
                problems.append(f"{where}.sha256: not a lowercase SHA-256")
            _budget(version_path(sid, name), descriptor["bytes"])
        if problems:
            _refuse(path, problems)
        return sources, manifest.get("coverage")

    @staticmethod
    def _link(text):
        try:
            url = parse_https_url(text)
        except ContractViolation:
            return None
        return None if private_parameter_keys(url) else url

    def _jobs(self, document, sid, sources, coverage, published_us, path):
        problems = []
        self._only(document, JOBS_FIELDS, "$", problems)
        self._version(document, sid, problems)
        keys, previous = set(), None
        for index, job in enumerate(document["jobs"]):
            where = f"$.jobs[{index}]"

            def bad(field, rule):
                problems.append(f"{where}.{field}: {rule}")

            self._only(job, JOB_FIELDS, where, problems)
            if type(job["row_id"]) is not int or job["row_id"] != index:
                bad("row_id", "row ids are not contiguous from zero in file order")
            source, country, key = job["source"], job["country"], job["posting_key"]
            if not _id(source) or source not in sources:
                bad("source", "no approved source entry")
            if not _COUNTRY.fullmatch(country):
                bad("country", "not an uppercase two-letter code")
            prefix = f"{source}:{country}:"
            if not _text(key, 512) or not key.startswith(prefix) or len(key) == len(prefix):
                bad("posting_key", "not bounded source:country:id text")
            elif key in keys:
                bad("posting_key", "duplicate")
            keys.add(key)
            for field in ("title", "company"):
                if not _text(job[field], 240):
                    bad(field, "not bounded trimmed text")
            if "location" in job and not _text(job["location"], 240):
                bad("location", "present but not bounded trimmed text")
            if "mode" in job and not _id(job["mode"]):
                bad("mode", "present but not an id")
            if not _id(job["role_id"]):
                bad("role_id", "not an id")
            if coverage is not None and (country not in coverage["countries"]
                                         or job["role_id"] not in coverage["roles"]):
                bad("country", "listing lies outside the declared coverage")
            skills = job["skill_ids"]
            if not all(_id(skill) for skill in skills) or len(set(skills)) != len(skills):
                bad("skill_ids", "not unique ids")
            instant = self._instant(job["published_at"], f"{where}.published_at", problems)
            if instant is not None and published_us is not None and instant > published_us:
                bad("published_at", "later than the snapshot")
            link = self._link(job["source_url"])
            if link is None or source not in sources or link.origin not in sources[source].link_origins:
                bad("source_url", "not a safe https link on an approved origin")
            if instant is not None and type(key) is str:
                order = (-instant, key.encode("utf-16-be", "surrogatepass"))
                if previous is not None and order <= previous:
                    bad("row_id", "rows are not ordered by published_at descending, posting_key ascending")
                previous = order
        if problems:
            _refuse(path, problems)
        return document["jobs"]

    def _facets(self, document, sid, jobs, path):
        problems = []
        self._only(document, FACETS_FIELDS, "$", problems)
        self._version(document, sid, problems)
        self._only(document["facets"], FACETS, "$.facets", problems)
        for facet in FACETS:
            expected = {}
            for job in jobs:
                values = {"role": [job["role_id"]], "country": [job["country"]],
                          "mode": [job["mode"]] if "mode" in job else [],
                          "skill": job["skill_ids"]}[facet]
                for value in values:
                    expected.setdefault(value, []).append(job["row_id"])
            seen = set()
            for index, option in enumerate(document["facets"][facet]):
                where = f"$.facets.{facet}[{index}]"
                self._only(option, FACET_OPTION_FIELDS, where, problems)
                code = option["id"]
                if not _id(code) or code in seen:
                    problems.append(f"{where}.id: not a unique id")
                seen.add(code)
                if not _text(option["label"], 240):
                    problems.append(f"{where}.label: not bounded trimmed text")
                rows = option["rows"]
                if not rows or rows != sorted(expected.pop(code, [])):
                    problems.append(f"{where}.rows: does not match the listing rows")
            if expected:
                problems.append(f"$.facets.{facet}: a value used by listings has no option")
        if problems:
            _refuse(path, problems)

    def verify(self, pointer, fetch, *, expected=None):
        digests = {}

        def checked(path, data):
            if type(data) is not bytes:
                raise ArtifactIntegrityError(f"{path}: storage did not return bytes")
            _budget(path, len(data))
            digests[path] = _descriptor(data)
            if expected is not None and dict(expected.get(path) or {}) != digests[path]:
                raise ArtifactIntegrityError(f"{path}: stored bytes differ from the validated bytes")
            return data

        def load(path):
            try:
                return checked(path, fetch(path))
            except ObjectNotFound:
                raise ArtifactIntegrityError(f"{path}: artifact is missing") from None

        pointer_doc = self._document("pointer", POINTER_PATH, checked(POINTER_PATH, pointer))
        sid, published_us, expires_us = self._pointer(pointer_doc)
        manifest_path = version_path(sid, "manifest")
        manifest = self._document("manifest", manifest_path, load(manifest_path))
        sources, coverage = self._manifest(manifest, sid, published_us, manifest_path)
        # Declared sizes are enough: the data files must match them exactly below.
        _snapshot_budget([digests[POINTER_PATH]["bytes"], digests[manifest_path]["bytes"],
                          *(manifest["files"][name]["bytes"] for name in DATA_FILES)])
        documents = {}
        for name in DATA_FILES:
            path = version_path(sid, name)
            data = load(path)
            if _descriptor(data) != {key: manifest["files"][name][key] for key in ("bytes", "sha256")}:
                raise ArtifactIntegrityError(f"{path}: bytes or checksum differ from the manifest")
            documents[name] = self._document(name, path, data)
        jobs = self._jobs(documents["jobs"], sid, sources, coverage, published_us,
                          version_path(sid, "jobs"))
        self._facets(documents["facets"], sid, jobs, version_path(sid, "facets"))
        if expected is not None and set(expected) != set(digests):
            raise ArtifactIntegrityError("stored artifact set differs from the validated set")
        return VerifiedSnapshot(
            snapshot_id=sid, published_at_us=published_us, expires_at_us=expires_us,
            record_count=len(jobs), digests=digests,
            sources=tuple(sources[key] for key in sorted(sources)))
