"""Shared fixtures for publisher tests. Synthetic data only, temp directories only."""
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace

from data_platform.gold.context import BuildSpec
from data_platform.publishing.authorization import (
    PUBLICATION_RIGHTS, SYNTHETIC_SOURCE_POLICY, Channel, PermissionAuthority)
from data_platform.publishing.canonical import epoch_micros
from data_platform.publishing.errors import StorageError
from data_platform.publishing.gold_source import GoldSnapshotSource
from data_platform.publishing.guard import LocalPublisherGuard
from data_platform.publishing.model import FacetOption, GoldLineage, GoldSnapshot, Grant, JobCard
from data_platform.publishing.publisher import SnapshotPublisher
from data_platform.publishing.registry import LocalPublicationRegistry
from data_platform.publishing.storage import LocalSnapshotStorage, SnapshotStorage

RUN_A = "11111111-1111-4111-8111-111111111111"
RUN_B = "22222222-2222-4222-8222-222222222222"
RUN_C = "33333333-3333-4333-8333-333333333333"
BRONZE = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
SILVER = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
CUTOFF = datetime(2026, 3, 1, tzinfo=timezone.utc)
NOW = datetime(2026, 3, 1, 3, 0, 0, 250000, tzinfo=timezone.utc)
ROLE_LABELS = {"data_engineer": "Data Engineer", "data_analyst": "Data Analyst"}
COUNTRY_LABELS = {"GB": "United Kingdom (mock)", "NL": "Netherlands (mock)"}
MODE_LABELS = {"remote": "Remote", "hybrid": "Hybrid", "onsite": "On-site"}
SKILL_LABELS = {"sql": "SQL", "python": "Python", "apache_spark": "Apache Spark"}
HOSTS = {"test_publisher": "publisher.example", "mocksource": "example.invalid",
         "mock": "example.invalid"}


def settings(**overrides):
    """Stand-in for data_platform.config.settings with the repository defaults."""
    values = dict(ENVIRONMENT="test", ALLOW_EXTERNAL_CALLS=False, ALLOW_PUBLICATION=False,
                  ALLOW_PUBLIC_METRICS=False, APPROVED_TEST_CALLS_REMAINING=0,
                  validate_settings=lambda: None)
    values.update(overrides)
    return SimpleNamespace(**values)


class FixedClock:
    def __init__(self, at=NOW):
        self.at = at

    def __call__(self):
        return self.at

    def advance(self, **delta):
        self.at += timedelta(**delta)
        return self.at


def utf16(text):
    return text.encode("utf-16-be")


def make_cards(count=24, *, source="test_publisher", country="GB", role="data_engineer",
               cutoff=CUTOFF):
    """Cards in Gold's shape and order: published_at DESC, posting_key ASC, ids 0..N-1."""
    drafts = []
    for number in range(1, count + 1):
        published = cutoff - timedelta(hours=number % 5, milliseconds=number % 3)
        drafts.append(dict(
            posting_key=f"{source}:{country}:{number:04d}", title=f"Fixture Engineer {number}",
            company="Needle Company" if number == 1 else "Fixture Company",
            location=None if number % 7 == 0 else "Test London", country=country, role_id=role,
            mode=(None, "remote", "hybrid", "onsite")[number % 4],
            published_at_us=epoch_micros(published),
            skill_ids=("python", "sql") if number % 2 == 0 else (() if number % 5 == 0 else ("sql",)),
            source=source,
            source_url=f"https://{HOSTS[source]}/listing/{number}?tracking=approved"))
    drafts.sort(key=lambda card: (-card["published_at_us"], utf16(card["posting_key"])))
    return tuple(JobCard(row_id=index, **card) for index, card in enumerate(drafts))


def make_facets(cards):
    """filter_options derived from cards: options by (label, value), ascending row ids."""
    labels = {"role": ROLE_LABELS, "country": COUNTRY_LABELS, "mode": MODE_LABELS,
              "skill": SKILL_LABELS}
    members = {facet: {} for facet in labels}
    for card in cards:
        values = {"role": [card.role_id], "country": [card.country],
                  "mode": [card.mode] if card.mode else [], "skill": card.skill_ids}
        for facet, items in values.items():
            for value in items:
                members[facet].setdefault(value, []).append(card.row_id)
    options = []
    for facet, groups in members.items():
        ordered = sorted(groups, key=lambda value: (labels[facet][value], value))
        options += [FacetOption(facet, value, labels[facet][value], order, tuple(sorted(groups[value])))
                    for order, value in enumerate(ordered)]
    return tuple(options)


def make_lineage(run_id, *, source="test_publisher", country="GB", role="data_engineer",
                 cutoff=CUTOFF, salt=""):
    """Lineage with a context body and digest built the way Gold's writer builds them."""
    spec = BuildSpec(
        bronze_run_id=BRONZE, silver_run_id=SILVER,
        as_of_at=cutoff.strftime("%Y-%m-%dT%H:%M:%SZ"),
        period_start=(cutoff - timedelta(days=7)).date().isoformat(),
        period_end=cutoff.date().isoformat(), dictionary_version=1, source_id=source,
        country_code=country, role_id=role, planned_pages=1, source_reported_total=24,
        stable_total=True).bind(run_id)
    context = dict(
        pins={"job_postings": 7, "source_permissions": 3},
        identities={"job_postings": "table-a" + salt, "source_permissions": "table-b"},
        grants={right: [f"{source}#{right}#v1", 1] for right in
                ("INTERNAL_TRANSFORMATION", "INTERNAL_ANALYTICS", "HISTORICAL_RETENTION")},
        barrier={"reference_us": 1, "silver_version": 1, "bronze_end_us": 2, "silver_end_us": 3})
    body = json.dumps(dict(policy="mock-gold-1", run=run_id, spec=asdict(spec), **context),
                      sort_keys=True, separators=(",", ":"), allow_nan=False)
    return GoldLineage(run_id=run_id, snapshot_id=spec.snapshot_id, source_id=source,
                       country_code=country, role_id=role, cutoff_us=epoch_micros(cutoff),
                       inventory_sha256=sha256(body.encode()).hexdigest(), context_json=body)


def make_gold(run_id=RUN_A, count=24, **scope):
    cards = make_cards(count, **scope)
    return GoldSnapshot(make_lineage(run_id, **scope), cards, make_facets(cards))


class FakeGold(GoldSnapshotSource):
    """In-memory Gold. A run that is absent or not ready is refused, like the real source."""

    def __init__(self, *snapshots):
        self.snapshots = {snapshot.lineage.run_id: snapshot for snapshot in snapshots}
        self.ready = {run_id: True for run_id in self.snapshots}
        self.loads = []
        self.before_load = None  # hook(run_id, call_number)

    def add(self, snapshot, ready=True):
        self.snapshots[snapshot.lineage.run_id] = snapshot
        self.ready[snapshot.lineage.run_id] = ready

    def load(self, run_id):
        from data_platform.publishing.errors import PublicationBlocked
        self.loads.append(run_id)
        if self.before_load:
            self.before_load(run_id, len(self.loads))
        if not self.ready.get(run_id):
            raise PublicationBlocked("Gold snapshot is not ready")
        return self.snapshots[run_id]


class FakeAuthority(PermissionAuthority):
    """Grant table keyed by (source, right). Mirrors the resolver's half-open intervals."""

    def __init__(self, sources=("test_publisher",), *, effective_from=None, effective_to=None):
        self.rows = {}
        self.calls = []
        self.fail = None        # exception instance to raise from evaluate
        self.before_evaluate = None  # hook(call_number)
        start = effective_from or datetime(2026, 1, 1, tzinfo=timezone.utc)
        for source in sources:
            for right in PUBLICATION_RIGHTS:
                self.rows[source, right] = dict(
                    permission_id=f"{source}#{right}#v1", permission_version=1,
                    permission_status="APPROVED", effective_from_us=epoch_micros(start),
                    effective_to_us=None if effective_to is None else epoch_micros(effective_to),
                    evidence_reference="synthetic-fixture-evidence-do-not-publish",
                    attribution_required=False, attribution_text=None, attribution_url=None)

    def set(self, source, right, **changes):
        self.rows[source, right].update(changes)

    def revoke(self, source, right):
        self.set(source, right, permission_status="REVOKED")

    def remove(self, source, right):
        del self.rows[source, right]

    def evaluate(self, source_id, permission_type, at):
        self.calls.append((source_id, permission_type, at))
        if self.before_evaluate:
            self.before_evaluate(len(self.calls))
        if self.fail is not None:
            raise self.fail
        instant = epoch_micros(at)
        row = self.rows.get((source_id, permission_type))
        base = dict(source_id=source_id, permission_type=permission_type, evaluated_at_us=instant)
        if row is None:
            return Grant(decision="DENIED", reason="no permission record (missing = denied)", **base)
        active = row["effective_from_us"] <= instant and (
            row["effective_to_us"] is None or row["effective_to_us"] > instant)
        if not active or row["permission_status"] != "APPROVED":
            status = row["permission_status"] if active else None
            return Grant(decision="DENIED", reason="not an active APPROVED grant",
                         permission_status=status, **base)
        return Grant(decision="GRANTED", reason="active APPROVED with evidence", **base, **row)


class InjectedFault(StorageError):
    """A storage call that fails with an unknown outcome."""


class FaultyStorage(SnapshotStorage):
    """Wraps a storage and fails or corrupts chosen calls.

    plan maps (method, call_number) to an action: "before" fails before the
    call, "after" fails after the call took effect, "truncate" and "corrupt"
    store damaged bytes on create and report success.
    """

    def __init__(self, inner, plan=None, **capabilities):
        self.inner = inner
        self.plan = dict(plan or {})
        self.counts = {}
        self.log = []
        self.cache_controls = {}
        self.purged = []
        self.overrides = capabilities  # e.g. purge=True, settled_writes=False
        self.hooks = {}                # (method, call_number) -> callable run before the call

    @property
    def capabilities(self):
        return replace(self.inner.capabilities, **self.overrides)

    @property
    def location(self):
        return self.inner.location

    def purge(self, keys):
        self.purged.append(list(keys))

    def unresolved_writes(self):
        return self.inner.unresolved_writes()

    def _step(self, method, key):
        self.counts[method] = self.counts.get(method, 0) + 1
        self.log.append((method, key))
        hook = self.hooks.get((method, self.counts[method]))
        if hook:
            hook()
        action = self.plan.get((method, self.counts[method]))
        if action == "before":
            raise InjectedFault(f"injected failure before {method}")
        return action

    def create(self, key, data, *, cache_control):
        action = self._step("create", key)
        if action == "truncate":
            data = data[:len(data) // 2]
        elif action == "corrupt":
            data = data.replace(b"Fixture", b"Fixturf", 1)
        version = self.inner.create(key, data, cache_control=cache_control)
        self.cache_controls[key] = cache_control
        if action == "after":
            raise InjectedFault("injected failure after create")
        return version

    def read(self, key):
        action = self._step("read", key)
        stored = self.inner.read(key)
        if action == "after":
            raise InjectedFault("injected failure after read")
        return stored

    def replace(self, key, data, *, expected_version, cache_control):
        action = self._step("replace", key)
        version = self.inner.replace(key, data, expected_version=expected_version,
                                     cache_control=cache_control)
        if action == "after":
            raise InjectedFault("injected failure after replace")
        return version

    def delete(self, key, *, expected_version):
        action = self._step("delete", key)
        self.inner.delete(key, expected_version=expected_version)
        if action == "after":
            raise InjectedFault("injected failure after delete")


class Harness:
    """A publisher over the real local adapters in a temporary directory."""

    def __init__(self, test, *snapshots, sources=("test_publisher",), channel=Channel.TEST,
                 app_settings=None, storage_plan=None, ttl=None):
        temp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        test.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.site = self.root / "site"
        self.control = self.root / "control"
        self.clock = FixedClock()
        self.gold = FakeGold(*(snapshots or (make_gold(),)))
        self.authority = FakeAuthority(sources)
        self.local = LocalSnapshotStorage(self.site)
        self.storage = FaultyStorage(self.local, storage_plan)
        self.registry = LocalPublicationRegistry(self.control)
        self.guard = LocalPublisherGuard.provision(self.control, clock=self.clock)
        self.settings = app_settings or settings()
        self.channel = channel
        self.ttl = ttl
        self.publisher = self.new_publisher()

    def new_publisher(self, **overrides):
        options = dict(gold=self.gold, authority=self.authority, storage=self.storage,
                       registry=self.registry, guard=self.guard,
                       source_policy=SYNTHETIC_SOURCE_POLICY, channel=self.channel,
                       settings=self.settings, clock=self.clock)
        if self.ttl is not None:
            options["ttl"] = self.ttl
        options.update(overrides)
        return SnapshotPublisher(**options)

    def path(self, public_path):
        return self.site / public_path.lstrip("/")

    def pointer(self):
        path = self.path("/data/current.json")
        return json.loads(path.read_bytes()) if path.exists() else None

    def files(self):
        """Published files by public path. Lists only *.json: locks and temp files are not objects."""
        return {"/" + path.relative_to(self.site).as_posix(): path.read_bytes()
                for path in sorted(self.site.rglob("*.json"))}

    def record(self, snapshot_id):
        return self.registry.get(snapshot_id)


def with_cards(snapshot, cards, facets=None):
    """Same lineage, other rows (a Gold table that changed under a pinned publication)."""
    return replace(snapshot, jobs=tuple(cards),
                   facets=make_facets(cards) if facets is None else tuple(facets))
