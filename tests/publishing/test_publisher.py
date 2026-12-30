"""publish() over the real local adapters: temp directories, synthetic Gold and grants only."""
from copy import deepcopy
from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import inspect
import json
from pathlib import Path
import re
import unittest
from unittest import mock
from uuid import UUID

from data_platform.publishing import errors, gold_source, model
from data_platform.publishing.authorization import SYNTHETIC_SOURCE_POLICY, Channel
from data_platform.publishing.canonical import epoch_micros
from data_platform.publishing.exporter import JsonSnapshotExporter
from data_platform.publishing.guard import LocalPublisherGuard
from data_platform.publishing.model import SourceEntry
from data_platform.publishing.publisher import PublicationResult
from data_platform.publishing.registry import LocalPublicationRegistry
from tests.publishing import support
from tests.publishing.support import CUTOFF, NOW, RUN_A, RUN_B, RUN_C

try:
    import jsonschema
except ImportError:
    jsonschema = None

REPO = Path(__file__).resolve().parents[2]
POINTER = "/data/current.json"
BUDGET = 2_000_000  # bytes of uncompressed UTF-8 for the four files of a snapshot together
RIGHTS = ("PUBLIC_LISTINGS", "PUBLIC_JSON_REDISTRIBUTION", "CDN_DISTRIBUTION")
UNPUBLISHED = ("homepage_metrics", "skill_demand", "market_trends", "salary_statistics",
               "source_coverage")
EVIDENCE = "synthetic-fixture-evidence-do-not-publish"
PUBLISHED_AT = "2026-03-01T03:00:00.250Z"
EXPIRES_AT = "2026-03-02T03:00:00.250Z"
HEX64 = re.compile(r"[a-f0-9]{64}")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def sid(run_id):
    return "gold_" + UUID(run_id).hex


SID_A, SID_B, SID_C = sid(RUN_A), sid(RUN_B), sid(RUN_C)


def version(snapshot_id, name):
    return f"/data/v/{snapshot_id}/{name}.json"


def version_paths(snapshot_id):
    return [version(snapshot_id, name) for name in ("jobs", "facets", "manifest")]


def key(path):
    return path[1:]


def digest(data):
    return sha256(data).hexdigest()


def descriptor(data):
    return {"bytes": len(data), "sha256": digest(data)}


def compact(document):
    return json.dumps(document, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")


def iso(micros):
    instant = EPOCH + timedelta(microseconds=micros)
    return instant.strftime("%Y-%m-%dT%H:%M:%S") + f".{instant.microsecond // 1000:03d}Z"


def micros(text):
    return epoch_micros(datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%fZ"))


def jobs_bytes(snapshot):
    """jobs.json as the contract defines it, built without the exporter."""
    jobs = []
    for card in snapshot.jobs:
        job = {"row_id": card.row_id, "posting_key": card.posting_key, "title": card.title,
               "company": card.company, "country": card.country, "role_id": card.role_id,
               "published_at": iso(card.published_at_us), "skill_ids": list(card.skill_ids),
               "source": card.source, "source_url": card.source_url}
        job.update({name: getattr(card, name) for name in ("location", "mode")
                    if getattr(card, name) is not None})
        jobs.append(job)
    return compact({"schema_version": 1, "snapshot_id": snapshot.lineage.snapshot_id, "jobs": jobs})


def facets_bytes(snapshot):
    groups = {facet: [] for facet in ("role", "country", "mode", "skill")}
    for option in sorted(snapshot.facets, key=lambda option: option.sort_order):
        groups[option.facet].append({"id": option.value, "label": option.label,
                                     "rows": list(option.row_ids)})
    return compact({"schema_version": 1, "snapshot_id": snapshot.lineage.snapshot_id,
                    "facets": groups})


def expected_files(snapshot, published_at, expires_at):
    """All four contract files of a snapshot, derived from Gold and the source policy only."""
    lineage = snapshot.lineage
    snapshot_id = sid(lineage.run_id)
    entry = SYNTHETIC_SOURCE_POLICY[lineage.source_id]
    data = {"jobs": jobs_bytes(snapshot), "facets": facets_bytes(snapshot)}
    manifest = compact({
        "snapshot_id": snapshot_id, "schema_version": 1, "published_at": published_at,
        "coverage": {"countries": [lineage.country_code], "roles": [lineage.role_id]},
        "sources": {entry.source_id: {"public_index": True, "label": entry.label,
                                      "site_url": entry.site_url,
                                      "link_origins": list(entry.link_origins)}},
        "files": {name: {"url": version(snapshot_id, name), **descriptor(body)}
                  for name, body in data.items()}})
    pointer = compact({"snapshot_id": snapshot_id, "schema_version": 1,
                       "manifest_url": version(snapshot_id, "manifest"),
                       "published_at": published_at, "expires_at": expires_at})
    return {POINTER: pointer, version(snapshot_id, "jobs"): data["jobs"],
            version(snapshot_id, "facets"): data["facets"],
            version(snapshot_id, "manifest"): manifest}


def tree(h):
    """Every stored object with its content and modification time."""
    return {"/" + path.relative_to(h.site).as_posix(): (path.read_bytes(), path.stat().st_mtime_ns)
            for path in sorted((h.site / "data").rglob("*")) if path.is_file()}


def state(h):
    return tree(h), h.registry.list()


def later(run_id=RUN_B, hours=1, **scope):
    return support.make_gold(run_id, cutoff=CUTOFF + timedelta(hours=hours), **scope)


def writes(storage, start=0):
    return [(method, name) for method, name in storage.log[start:] if method != "read"]


def reinventoried(lineage, body=None, **spec):
    """Lineage whose inventory body was rewritten and whose digest matches the new body."""
    if body is None:
        context = json.loads(lineage.context_json)
        context["spec"].update(spec)
        body = json.dumps(context, sort_keys=True, separators=(",", ":"))
    return replace(lineage, context_json=body, inventory_sha256=digest(body.encode("utf-8")))


def rehosted(snapshot, source, host):
    """The same rows under another source id and link host."""
    old = snapshot.lineage.source_id
    cards = tuple(replace(card, source=source,
                          posting_key=card.posting_key.replace(f"{old}:", f"{source}:", 1),
                          source_url=f"https://{host}/listing/{card.row_id}?tracking=approved")
                  for card in snapshot.jobs)
    lineage = replace(reinventoried(snapshot.lineage, source_id=source), source_id=source)
    return model.GoldSnapshot(lineage, cards, snapshot.facets)


def snapshot_size(gold):
    return sum(map(len, expected_files(gold, PUBLISHED_AT, EXPIRES_AT).values()))


def sized_gold(run_id, size, count=5000):
    """A snapshot whose four files are exactly size bytes: titles padded, order untouched."""
    base = support.make_gold(run_id, count)
    missing = size - snapshot_size(base)
    cards = []
    for card in base.jobs:
        pad = max(0, min(missing, 240 - len(card.title)))
        missing -= pad
        cards.append(replace(card, title=card.title + "x" * pad))
    snapshot = support.with_cards(base, cards)
    assert missing == 0 and snapshot_size(snapshot) == size
    return snapshot


class RecordingStorage(support.FaultyStorage):
    """Also records how the pointer is written."""

    def __init__(self, inner, plan=None, **capabilities):
        super().__init__(inner, plan, **capabilities)
        self.replaced = []

    def replace(self, key, data, *, expected_version, cache_control):
        self.replaced.append((key, cache_control, expected_version))
        return super().replace(key, data, expected_version=expected_version,
                               cache_control=cache_control)


class ReadbackOutage(support.FaultyStorage):
    """The first read of a version file fails once, with nothing known about the stored bytes."""

    failed = False

    def read(self, key):
        if key.startswith("data/v/") and not self.failed:
            self.failed = True
            raise support.InjectedFault("injected readback outage")
        return super().read(key)


class NotASnapshot(gold_source.GoldSnapshotSource):
    def load(self, run_id):
        return {"lineage": None, "jobs": [], "facets": []}


class PublisherCase(unittest.TestCase):
    maxDiff = None

    def harness(self, *snapshots, **options):
        return support.Harness(self, *snapshots, **options)

    def live(self, *more, first=None, **options):
        """RUN_A is published at NOW; the clock then stands one hour later."""
        h = self.harness(first or support.make_gold(RUN_A), *more, **options)
        self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")
        h.clock.advance(hours=1)
        return h

    def interrupted(self, plan=None, **options):
        """A first attempt of RUN_A that stopped during upload, with nothing live."""
        h = self.harness(storage_plan=plan or {("create", 2): "before"}, **options)
        with self.assertRaises(support.InjectedFault):
            h.publisher.publish(RUN_A)
        self.assertEqual(h.record(SID_A).status, "VALIDATING")
        return h

    def assert_untouched(self, h, before):
        self.assertEqual(state(h), before)
        self.assertIsNone(h.guard.inspect()["owner"])

    def assert_nothing_published(self, h):
        self.assertEqual(h.files(), {})
        self.assertEqual(h.registry.list(), ())
        self.assertIsNone(h.guard.inspect()["owner"])


class PublishSuccess(PublisherCase):
    def setUp(self):
        self.gold = support.make_gold(RUN_A)
        self.h = self.harness(self.gold)
        self.result = self.h.publisher.publish(RUN_A)
        self.record = self.h.record(SID_A)

    def test_SNAP_08_exactly_the_four_contract_files_are_stored(self):
        expected = sorted([POINTER, *version_paths(SID_A)])
        self.assertEqual(sorted(tree(self.h)), expected)
        self.assertEqual(sorted(self.h.files()), expected)
        self.assertEqual(list(self.h.root.rglob(".jl-tmp-*")), [])
        for path in self.h.site.rglob("*"):  # records and guard state never sit in the served tree
            if path.is_file():
                self.assertNotIn(EVIDENCE.encode(), path.read_bytes())
                self.assertNotIn(RUN_A.encode(), path.read_bytes())
        self.assertIn(EVIDENCE, json.dumps(self.record.to_dict()))

    def test_SNAP_04_stored_bytes_are_the_canonical_projection_of_gold(self):
        files = self.h.files()
        for path, data in expected_files(self.gold, PUBLISHED_AT, EXPIRES_AT).items():
            with self.subTest(path=path):
                self.assertEqual(files[path], data)

    def test_manifest_and_pointer_describe_the_stored_files(self):
        files = self.h.files()
        manifest = json.loads(files[version(SID_A, "manifest")])
        for name in ("jobs", "facets"):
            data = files[version(SID_A, name)]
            self.assertEqual(manifest["files"][name],
                             {"url": version(SID_A, name), **descriptor(data)})
        self.assertEqual(self.h.pointer(), {
            "snapshot_id": SID_A, "schema_version": 1,
            "manifest_url": version(SID_A, "manifest"),
            "published_at": PUBLISHED_AT, "expires_at": EXPIRES_AT})
        self.assertEqual(len(json.loads(files[version(SID_A, "jobs")])["jobs"]), 24)

    def test_stored_files_verify_like_a_consumer(self):
        files = self.h.files()
        verified = JsonSnapshotExporter().verify(
            files[POINTER], lambda path: self.h.path(path).read_bytes())
        self.assertEqual((verified.snapshot_id, verified.record_count), (SID_A, 24))
        self.assertEqual((verified.published_at_us, verified.expires_at_us),
                         (micros(PUBLISHED_AT), micros(EXPIRES_AT)))
        self.assertEqual(verified.digests, self.record.artifacts)
        damaged = {**files, version(SID_A, "jobs"):
                   files[version(SID_A, "jobs")].replace(b"Needle", b"Noodle")}
        with self.assertRaises(errors.ArtifactIntegrityError):
            JsonSnapshotExporter().verify(files[POINTER], damaged.__getitem__)

    def test_result_reports_the_activation(self):
        self.assertEqual(self.result, PublicationResult(
            snapshot_id=SID_A, status="PUBLISHED", activated=True, replayed=False,
            previous_snapshot_id=None,
            pointer_version=self.h.local.read(key(POINTER)).version,
            artifacts={path: descriptor(data) for path, data in self.h.files().items()},
            purge_required=True))
        self.assertIsNone(self.h.guard.inspect()["owner"])

    def test_durable_intent_precedes_every_storage_write(self):
        h = self.harness()
        seen = {}
        for step in (("create", 1), ("replace", 1)):
            h.storage.hooks[step] = lambda step=step: seen.update(
                {step: (h.record(SID_A), sorted(h.files()))})
        h.publisher.publish(RUN_A)
        intent, stored = seen["create", 1]
        self.assertEqual((intent.status, stored), ("VALIDATING", []))
        self.assertEqual((intent.published_at, intent.expires_at), (PUBLISHED_AT, EXPIRES_AT))
        self.assertEqual(intent.artifacts, self.record.artifacts)
        self.assertEqual([evaluation["phase"] for evaluation in intent.authorizations], ["intent"])
        self.assertIsNone(intent.activation)
        staged, stored = seen["replace", 1]
        self.assertEqual((staged.status, stored), ("VALIDATED", sorted(version_paths(SID_A))))
        self.assertEqual((staged.activation["kind"], staged.activation["expected_pointer_version"],
                          staged.activation["authorization_digest"]),
                         ("publish", None, staged.authorizations[-1]["digest"]))
        self.assertEqual(staged.authorizations[-1]["phase"], "activation")
        self.assertEqual(h.files(), self.h.files())

    def test_purge_capable_storage_is_purged_instead_of_flagged(self):
        h = self.harness()
        storage = support.FaultyStorage(h.local, purge=True)
        result = h.new_publisher(storage=storage).publish(RUN_A)
        self.assertFalse(result.purge_required)
        self.assertIn([key(POINTER)], storage.purged)
        self.assertEqual({name for keys in storage.purged for name in keys}, {key(POINTER)})

    def test_registry_record_pins_the_publication(self):
        record, files = self.record, self.h.files()
        self.assertEqual(
            (record.snapshot_id, record.run_id, record.channel, record.format_id,
             record.schema_version, record.status),
            (SID_A, RUN_A, "test", "json-v1", 1, "PUBLISHED"))
        self.assertEqual((record.published_at, record.expires_at, record.created_at),
                         (PUBLISHED_AT, EXPIRES_AT, PUBLISHED_AT))
        self.assertEqual(record.scope, {"source_id": "test_publisher", "country_code": "GB",
                                        "role_id": "data_engineer"})
        self.assertEqual(record.sources, [{
            "source_id": "test_publisher", "label": "Fixture Publisher",
            "site_url": "https://publisher.example",
            "link_origins": ["https://publisher.example"]}])
        self.assertEqual(record.artifacts, {path: descriptor(data) for path, data in files.items()})
        self.assertEqual((record.manifest_path, record.manifest_sha256),
                         (version(SID_A, "manifest"), digest(files[version(SID_A, "manifest")])))
        self.assertEqual(record.record_count, 24)
        self.assertEqual(record.total_bytes, sum(len(files[path]) for path in version_paths(SID_A)))
        self.assertEqual([(entry["from"], entry["to"]) for entry in record.history],
                         [(None, "VALIDATING"), ("VALIDATING", "VALIDATED"),
                          ("VALIDATED", "PUBLISHED")])
        for entry in record.history:
            self.assertEqual((entry["at"], entry["guard_generation"]), (PUBLISHED_AT, 1))
            self.assertTrue(entry["reason"])
        self.assertEqual((record.validated_at, record.activated_at), (PUBLISHED_AT, PUBLISHED_AT))
        self.assertEqual((record.previous_snapshot_id, record.superseded_by, record.error_code,
                          record.withdrawal), (None, None, None, None))
        self.assertEqual({name: record.activation[name] for name in (
            "kind", "expected_pointer_version", "expected_pointer_snapshot_id",
            "authorization_digest", "guard_generation")}, {
            "kind": "publish", "expected_pointer_version": None,
            "expected_pointer_snapshot_id": None,
            "authorization_digest": record.authorizations[-1]["digest"], "guard_generation": 1})
        self.assertEqual(self.h.registry.list(), (record,))

    def test_SNAP_03_stored_bytes_carry_no_private_material(self):
        lineage = self.gold.lineage
        recorded = [EVIDENCE, "#PUBLIC_LISTINGS", "#PUBLIC_JSON_REDISTRIBUTION",
                    "#CDN_DISTRIBUTION", RUN_A, support.BRONZE, support.SILVER,
                    lineage.inventory_sha256, self.record.gold["projection_sha256"],
                    self.record.authorizations[0]["digest"], "mock-gold-1", "table-a",
                    '"run_id"', "context_json", "permission", "evidence", "inventory"]
        private = json.dumps(self.record.to_dict())
        for needle in recorded:  # control: the record does hold what must not leak
            self.assertIn(needle, private)
        names = set()

        def collect(value):
            if isinstance(value, dict):
                names.update(value)
            for item in (value.values() if isinstance(value, dict) else
                         value if isinstance(value, list) else ()):
                collect(item)

        for path, data in self.h.files().items():
            text = data.decode("utf-8").lower()
            collect(json.loads(data))
            for needle in (*recorded, "salary", "description", "seniority", "business_hash",
                           "sort_order", "translation_key", "attribution", "aggregate", "metric"):
                with self.subTest(path=path, needle=needle):
                    self.assertNotIn(needle.lower(), text)
        self.assertEqual(names - {"test_publisher"}, {
            "snapshot_id", "schema_version", "manifest_url", "published_at", "expires_at",
            "coverage", "countries", "roles", "sources", "public_index", "label", "site_url",
            "link_origins", "files", "jobs", "facets", "url", "bytes", "sha256", "row_id",
            "posting_key", "title", "company", "location", "country", "role_id", "mode",
            "skill_ids", "source", "source_url", "role", "skill", "id", "rows"})

    def test_real_repository_settings_allow_the_test_channel_only(self):
        from data_platform.config import settings as repository
        names = ("ENVIRONMENT", "ALLOW_EXTERNAL_CALLS", "ALLOW_PUBLICATION",
                 "ALLOW_PUBLIC_METRICS", "APPROVED_TEST_CALLS_REMAINING")
        before = {name: getattr(repository, name) for name in names}
        self.assertEqual(before, {"ENVIRONMENT": "test", "ALLOW_EXTERNAL_CALLS": False,
                                  "ALLOW_PUBLICATION": False, "ALLOW_PUBLIC_METRICS": False,
                                  "APPROVED_TEST_CALLS_REMAINING": 0})
        h = self.harness()
        result = h.new_publisher(settings=None).publish(RUN_A)
        self.assertEqual((result.status, result.activated), ("PUBLISHED", True))
        self.assertEqual(h.files(), self.h.files())
        self.assertEqual(h.record(SID_A).channel, "test")
        self.assertEqual({name: getattr(repository, name) for name in names}, before)
        self.assertIs(repository.ALLOW_PUBLICATION, False)
        public = self.harness(channel=Channel.PUBLIC)
        with self.assertRaises(errors.PublicationBlocked):
            public.new_publisher(settings=None).publish(RUN_A)
        self.assert_nothing_published(public)

    def test_status_reports_pointer_records_and_holder_without_the_guard_token(self):
        h = self.harness()
        self.assertEqual(h.publisher.status(),
                         {"pointer": None, "guard_holder": None, "records": {}})
        seen = {}

        def during_activation():
            seen["token"] = h.guard.inspect()["owner"]["token"]
            seen["status"] = h.publisher.status()

        h.storage.hooks["replace", 1] = during_activation
        h.publisher.publish(RUN_A)
        self.assertEqual(seen["status"], {
            "pointer": None, "guard_holder": f"publish:{SID_A}",
            "records": {SID_A: {"status": "VALIDATED", "expires_at": EXPIRES_AT,
                                "expired": False, "takedown_pending": False,
                                         "purge_pending": False}}})
        self.assertNotIn(seen["token"], repr(seen["status"]))
        before = state(h)
        published = {"pointer": {"snapshot_id": SID_A,
                                 "version": h.local.read(key(POINTER)).version},
                     "guard_holder": None,
                     "records": {SID_A: {"status": "PUBLISHED", "expires_at": EXPIRES_AT,
                                         "expired": False, "takedown_pending": False,
                                         "purge_pending": False}}}
        self.assertEqual(h.publisher.status(), published)
        h.clock.advance(hours=24, milliseconds=-1)
        self.assertEqual(h.publisher.status(), published)
        h.clock.advance(milliseconds=1)
        published["records"][SID_A]["expired"] = True
        self.assertEqual(h.publisher.status(), published)
        self.assertEqual(state(h), before)
        self.assertEqual(h.guard.inspect()["generation"], 1)


@unittest.skipIf(jsonschema is None, "jsonschema is not installed")
class RepositorySchemaOracle(PublisherCase):
    def test_SNAP_01_stored_files_pass_the_repository_schema(self):
        schema = json.loads((REPO / "contracts" / "public-snapshot-v1.schema.json")
                            .read_text(encoding="utf-8"))
        jsonschema.Draft7Validator.check_schema(schema)
        h = self.live(later())
        h.publisher.publish(RUN_B)
        files = h.files()
        documents = [("pointer", POINTER)] + [
            (name, version(snapshot_id, name)) for snapshot_id in (SID_A, SID_B)
            for name in ("manifest", "jobs", "facets")]
        for definition, path in documents:
            with self.subTest(path=path):
                document = json.loads(files[path])
                strict = jsonschema.Draft7Validator({
                    "allOf": [{"$ref": f"#/definitions/{definition}"}],
                    "definitions": schema["definitions"]})
                self.assertEqual([error.message for error in strict.iter_errors(document)], [])
                self.assertTrue(jsonschema.Draft7Validator(schema).is_valid(document))
                self.assertFalse(strict.is_valid({**document, "run_id": RUN_A}))


class PermissionAndGoldLineage(PublisherCase):
    def test_every_right_is_persisted_with_identity_version_interval_and_evidence(self):
        h = self.harness()
        start = epoch_micros(datetime(2026, 1, 1, tzinfo=timezone.utc))
        expected = {}
        for number, right in enumerate(RIGHTS, 1):
            row = dict(permission_id=f"grant-{number}-{right}", permission_version=number + 1,
                       evidence_reference=f"evidence-file-{number}",
                       effective_from_us=start + number,
                       effective_to_us=epoch_micros(NOW + timedelta(days=30 + number)))
            h.authority.set("test_publisher", right, **row)
            expected[right] = dict(row, source_id="test_publisher", permission_type=right,
                                   permission_status="APPROVED", decision="GRANTED")
        h.publisher.publish(RUN_A)
        record = h.record(SID_A)
        phases = [evaluation["phase"] for evaluation in record.authorizations]
        self.assertEqual(phases[0], "intent")
        self.assertIn("activation", phases)
        for evaluation in record.authorizations:
            with self.subTest(phase=evaluation["phase"]):
                self.assertTrue(HEX64.fullmatch(evaluation["digest"]))
                self.assertEqual(evaluation["evaluated_at_us"], epoch_micros(NOW))
                grants = {grant["permission_type"]: grant for grant in evaluation["grants"]}
                self.assertEqual((len(evaluation["grants"]), set(grants)), (3, set(RIGHTS)))
                for right, row in expected.items():
                    self.assertEqual({name: grants[right][name] for name in row}, row)
        self.assertEqual(record.activation["authorization_digest"],
                         record.authorizations[phases.index("activation")]["digest"])
        self.assertNotIn("permission_version", [field.name for field in fields(record)])

    def test_resumed_publication_keeps_every_evaluation(self):
        h = self.interrupted()
        h.clock.advance(minutes=5)
        h.publisher.publish(RUN_A)
        evaluations = h.record(SID_A).authorizations
        self.assertEqual([evaluation["phase"] for evaluation in evaluations],
                         ["intent", "resume", "activation"])
        self.assertEqual([evaluation["evaluated_at_us"] for evaluation in evaluations],
                         [epoch_micros(NOW)] + [epoch_micros(NOW + timedelta(minutes=5))] * 2)
        self.assertEqual([len(evaluation["grants"]) for evaluation in evaluations], [3, 3, 3])

    def test_digest_follows_grant_identity_not_the_evaluation_instant(self):
        same, moved, changed = self.harness(), self.harness(), self.harness()
        moved.clock.advance(minutes=9)
        changed.authority.set("test_publisher", "CDN_DISTRIBUTION", permission_version=2)
        digests = []
        for h in (same, moved, changed):
            h.publisher.publish(RUN_A)
            digests.append(h.record(SID_A).authorizations[0]["digest"])
        self.assertEqual(digests[0], digests[1])
        self.assertNotEqual(digests[0], digests[2])

    def test_gold_lineage_is_stored_verbatim_and_never_rewritten(self):
        gold = support.make_gold(RUN_A)
        h = self.live(later(), first=gold)
        stored = h.record(SID_A).gold
        self.assertEqual(stored, {
            "run_id": RUN_A, "snapshot_id": SID_A, "source_id": "test_publisher",
            "country_code": "GB", "role_id": "data_engineer", "cutoff_us": epoch_micros(CUTOFF),
            "inventory_sha256": gold.lineage.inventory_sha256,
            "context_json": gold.lineage.context_json,
            "projection_sha256": gold_source.projection_sha256(gold)})
        self.assertEqual(digest(stored["context_json"].encode("utf-8")), stored["inventory_sha256"])
        self.assertTrue(HEX64.fullmatch(stored["projection_sha256"]))
        self.assertTrue(h.publisher.publish(RUN_A).replayed)
        self.assertEqual(h.publisher.publish(RUN_B).previous_snapshot_id, SID_A)
        with self.assertRaises(errors.PublicationBlocked):
            h.publisher.publish(RUN_A)
        record = h.record(SID_A)
        self.assertEqual((record.status, record.gold), ("SUPERSEDED", stored))
        self.assertEqual(h.gold.snapshots[RUN_A], gold)
        with self.assertRaises(errors.RegistryConflict):
            h.registry.update(replace(record, gold={**stored, "inventory_sha256": "0" * 64}),
                              expected_revision=record.revision)
        self.assertEqual(h.record(SID_A), record)


class ChannelSeparation(PublisherCase):
    def refuse(self, h, publisher, run_id=RUN_A):
        with self.assertRaises(errors.PublicationBlocked) as caught:
            publisher.publish(run_id)
        self.assert_nothing_published(h)
        self.assertIsNone(h.pointer())
        return caught.exception

    def test_GL_31_test_channel_refuses_storage_that_claims_to_be_public(self):
        for capabilities in (dict(visibility="public"),
                             dict(visibility="public", cache_control=True, purge=True)):
            with self.subTest(capabilities=capabilities):
                h = self.harness()
                storage = support.FaultyStorage(h.local, **capabilities)
                self.refuse(h, h.new_publisher(storage=storage))
                self.assertEqual(writes(storage), [])
        h = self.harness()
        self.assertEqual(h.new_publisher(storage=support.FaultyStorage(h.local)).publish(RUN_A).status,
                         "PUBLISHED")

    def test_GL_31_test_channel_refuses_storage_without_conditional_writes(self):
        for capability in ("conditional_create", "conditional_replace", "conditional_delete",
                           "strong_readback"):
            with self.subTest(capability=capability):
                h = self.harness()
                storage = support.FaultyStorage(h.local, **{capability: False})
                self.refuse(h, h.new_publisher(storage=storage))
                self.assertEqual(writes(storage), [])

    def test_GL_31_GL_32_test_channel_refuses_loosened_settings(self):
        def broken():
            raise RuntimeError("configuration failed safe-start validation")

        cases = (dict(ALLOW_PUBLICATION=True), dict(ENVIRONMENT="production"),
                 dict(ALLOW_PUBLIC_METRICS=True), dict(ALLOW_EXTERNAL_CALLS=True),
                 dict(APPROVED_TEST_CALLS_REMAINING=1), dict(ALLOW_PUBLICATION=0),
                 dict(ALLOW_PUBLIC_METRICS=None), dict(validate_settings=broken),
                 dict(ENVIRONMENT="production", ALLOW_PUBLICATION=True))
        for overrides in cases:
            with self.subTest(overrides=sorted(overrides)):
                h = self.harness(app_settings=support.settings(**overrides))
                self.refuse(h, h.publisher)
                self.assertEqual(h.gold.loads, [])
        h = self.harness(app_settings=support.settings())
        self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")

    def test_GL_31_switches_are_checked_again_before_the_pointer_moves(self):
        for name, value in (("ALLOW_PUBLICATION", True), ("ENVIRONMENT", "production"),
                            ("ALLOW_PUBLIC_METRICS", True), ("ALLOW_EXTERNAL_CALLS", True)):
            with self.subTest(setting=name):
                h = self.harness()
                h.storage.hooks["create", 3] = lambda: setattr(h.settings, name, value)
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_A)
                self.assertIsNone(h.pointer())
                self.assertEqual((h.record(SID_A).status, h.record(SID_A).activation),
                                 ("VALIDATED", None))
                self.assertNotIn(("replace", key(POINTER)), h.storage.log)
                self.assertIsNone(h.guard.inspect()["owner"])

    def test_test_channel_refuses_a_source_that_is_not_synthetic(self):
        gold = rehosted(support.make_gold(RUN_A), "realjobs", "jobs.example.org")
        entry = SourceEntry("realjobs", "Real Jobs", "https://jobs.example.org",
                            ("https://jobs.example.org",))
        h = self.harness(gold, sources=("realjobs",))
        self.refuse(h, h.new_publisher(source_policy={**SYNTHETIC_SOURCE_POLICY,
                                                      "realjobs": entry}))
        control = self.harness(rehosted(support.make_gold(RUN_A), "mocksource", "example.invalid"),
                               sources=("mocksource",))
        self.assertEqual(control.publisher.publish(RUN_A).status, "PUBLISHED")

    def test_test_channel_refuses_a_synthetic_id_mapped_to_other_hosts(self):
        gold = rehosted(support.make_gold(RUN_A), "test_publisher", "jobs.example.org")
        for entry in (
                SourceEntry("test_publisher", "Fixture Publisher", "https://jobs.example.org",
                            ("https://jobs.example.org",)),
                SourceEntry("test_publisher", "Fixture Publisher", "https://publisher.example",
                            ("https://publisher.example", "https://jobs.example.org")),
                SourceEntry("test_publisher", "Fixture Publisher", "https://jobs.example.org",
                            ("https://publisher.example",))):
            with self.subTest(entry=entry):
                h = self.harness(gold)
                self.refuse(h, h.new_publisher(source_policy={"test_publisher": entry}))

    def test_GL_31_public_channel_is_refused_whatever_the_injected_claims(self):
        claims = support.settings(ENVIRONMENT="production", ALLOW_PUBLICATION=True)
        real = SourceEntry("realjobs", "Real Jobs", "https://jobs.example.org",
                           ("https://jobs.example.org",))
        golds = {"test_publisher": support.make_gold(RUN_A),
                 "realjobs": rehosted(support.make_gold(RUN_A), "realjobs", "jobs.example.org")}
        for source, gold in golds.items():
            for injected in (claims, None):
                with self.subTest(source=source, injected=injected is not None):
                    h = self.harness(gold, sources=(source,), channel=Channel.PUBLIC,
                                     app_settings=claims)
                    storage = support.FaultyStorage(h.local, visibility="public",
                                                    cache_control=True, purge=True)
                    publisher = h.new_publisher(
                        storage=storage, settings=injected,
                        source_policy={**SYNTHETIC_SOURCE_POLICY, "realjobs": real})
                    reasons = " ".join(self.refuse(h, publisher).reasons)
                    # The repository switches decide, whatever a stand-in claims.
                    self.assertIn("ENVIRONMENT", reasons)
                    self.assertIn("ALLOW_PUBLICATION", reasons)
                    self.assertEqual((h.gold.loads, h.authority.calls), ([], []))
                    self.assertEqual((writes(storage), storage.purged), ([], []))

    def test_GL_31_public_channel_cannot_complete_even_under_production_flags(self):
        from data_platform.config import settings as repository
        flags = dict(ENVIRONMENT="production", ALLOW_PUBLICATION=True)
        real = SourceEntry("realjobs", "Real Jobs", "https://jobs.example.org",
                           ("https://jobs.example.org",))
        golds = {"test_publisher": support.make_gold(RUN_A),
                 "realjobs": rehosted(support.make_gold(RUN_A), "realjobs", "jobs.example.org")}
        for source, gold in golds.items():
            for channel in (Channel.PUBLIC, Channel.TEST):
                with self.subTest(source=source, channel=channel.value):
                    h = self.harness(gold, sources=(source,), channel=channel,
                                     app_settings=support.settings(**flags))
                    storage = support.FaultyStorage(h.local, visibility="public",
                                                    cache_control=True, purge=True)
                    publisher = h.new_publisher(storage=storage, source_policy={
                        **SYNTHETIC_SOURCE_POLICY, "realjobs": real})
                    with mock.patch.multiple(repository, **flags):  # memory only, restored
                        self.refuse(h, publisher)
                    self.assertEqual((writes(storage), storage.purged), ([], []))
        self.assertEqual((repository.ENVIRONMENT, repository.ALLOW_PUBLICATION), ("test", False))

    def test_GL_31_test_publication_is_never_adopted_by_the_public_channel(self):
        h = self.live()
        before = state(h)
        storage = support.FaultyStorage(h.local, visibility="public", cache_control=True,
                                        purge=True)
        public = h.new_publisher(
            storage=storage, channel=Channel.PUBLIC,
            settings=support.settings(ENVIRONMENT="production", ALLOW_PUBLICATION=True))
        with self.assertRaises(errors.PublicationBlocked):
            public.publish(RUN_A)
        self.assert_untouched(h, before)
        self.assertEqual((h.record(SID_A).channel, writes(storage), storage.purged),
                         ("test", [], []))


class Construction(PublisherCase):
    def test_registry_or_guard_inside_the_storage_root_is_refused(self):
        h = self.harness()
        inside = {
            "registry in the root": dict(registry=LocalPublicationRegistry(h.site / "control")),
            "registry is the root": dict(registry=LocalPublicationRegistry(h.site)),
            "registry in the served data": dict(
                registry=LocalPublicationRegistry(h.site / "data" / "private")),
            "guard in the root": dict(guard=LocalPublisherGuard(h.site / "guard")),
            "guard is the root": dict(guard=LocalPublisherGuard(h.site))}
        for label, overrides in inside.items():
            with self.subTest(label), self.assertRaises(errors.PublicationBlocked):
                h.new_publisher(**overrides)
        h = self.harness()
        outside = h.new_publisher(registry=LocalPublicationRegistry(h.root / "elsewhere"),
                                  guard=LocalPublisherGuard.provision(h.root / "elsewhere"))
        self.assertEqual(outside.publish(RUN_A).status, "PUBLISHED")
        self.assertEqual(sorted(tree(h)), sorted([POINTER, *version_paths(SID_A)]))

    def test_non_positive_or_untyped_ttl_is_refused(self):
        h = self.harness()
        for ttl in (timedelta(0), timedelta(seconds=-1), timedelta(days=-2), 86400, None):
            with self.subTest(ttl=ttl), self.assertRaises(errors.PublicationBlocked):
                h.new_publisher(ttl=ttl)
        h.new_publisher(ttl=timedelta(minutes=1)).publish(RUN_A)
        self.assertEqual(h.pointer()["expires_at"], "2026-03-01T03:01:00.250Z")


class RefusedPublication(PublisherCase):
    def cases(self):
        base = later()
        lineage = base.lineage
        other = later(RUN_C).lineage

        def gold(snapshot, ready=True):
            def arrange(h):
                h.gold.add(snapshot, ready)
                return h.publisher, RUN_B
            return arrange

        def tampered(**changes):
            return gold(replace(base, lineage=replace(lineage, **changes)))

        def card(index=0, **changes):
            cards = list(base.jobs)
            cards[index] = replace(cards[index], **changes)
            return gold(support.with_cards(base, cards))

        blocked, conflict = errors.PublicationBlocked, errors.LineageConflict
        yield "gold not ready", blocked, gold(base, ready=False)
        yield "gold run unknown", blocked, lambda h: (h.publisher, RUN_C)
        yield "gold source returns no snapshot", blocked, lambda h: (
            h.new_publisher(gold=NotASnapshot()), RUN_B)
        for label, run_id in (("uppercase", support.BRONZE.upper()),
                              ("no dashes", RUN_B.replace("-", "")),
                              ("braces", "{" + RUN_B + "}"), ("urn", "urn:uuid:" + RUN_B),
                              ("snapshot id", SID_B), ("text", "not-a-run"), ("empty", ""),
                              ("trailing newline", RUN_B + "\n"), ("padded", " " + RUN_B),
                              ("uuid object", UUID(RUN_B)), ("none", None),
                              ("number", 22222222)):
            yield f"run id is not canonical: {label}", blocked, (
                lambda h, run_id=run_id: (h.gold.add(base), (h.publisher, run_id))[1])
        yield "lineage digest replaced", conflict, tampered(inventory_sha256="0" * 64)
        yield "lineage context edited", conflict, tampered(
            context_json=lineage.context_json.replace("table-a", "table-z"))
        yield "lineage cutoff moved", conflict, tampered(cutoff_us=lineage.cutoff_us + 1_000_000)
        yield "lineage scope changed", conflict, tampered(country_code="NL")
        yield "lineage role changed", conflict, tampered(role_id="data_analyst")
        yield "lineage source changed", conflict, tampered(source_id="mocksource")
        yield "lineage of another snapshot id", conflict, tampered(snapshot_id=SID_C)
        context = json.loads(lineage.context_json)
        for label, body in (
                ("is not JSON", "not json"), ("is not an object", "[]"), ("is empty", "{}"),
                ("has no pins", json.dumps({**context, "pins": {}})),
                ("has no grants", json.dumps({**context, "grants": {}})),
                ("has no barrier", json.dumps({**context, "barrier": None})),
                ("names another run", json.dumps({**context, "run": RUN_C}))):
            yield f"inventory {label}", conflict, gold(replace(
                base, lineage=reinventoried(lineage, body)))
        yield "inventory cutoff unreadable", conflict, gold(replace(
            base, lineage=reinventoried(lineage, as_of_at="yesterday")))
        yield "inventory cutoff moved", conflict, gold(replace(
            base, lineage=reinventoried(lineage, as_of_at="2026-03-01T02:00:00Z")))
        yield "inventory scope changed", conflict, gold(replace(
            base, lineage=reinventoried(lineage, country_code="NL")))
        yield "lineage of another run", conflict, gold(replace(
            base, lineage=replace(other, run_id=RUN_B, snapshot_id=SID_B)))
        yield "another run served for this one", conflict, lambda h: (
            h.gold.snapshots.update({RUN_B: later(RUN_C)}), h.gold.ready.update({RUN_B: True}),
            (h.publisher, RUN_B))[2]
        yield "card of another country", conflict, card(country="NL")
        yield "card of another role", conflict, card(5, role_id="data_analyst")
        yield "card of another source", conflict, card(23, source="mocksource")
        yield "card later than the cutoff", conflict, card(
            published_at_us=lineage.cutoff_us + 1000)

    def test_refused_publication_writes_nothing_and_keeps_the_live_pointer(self):
        h = None  # one harness serves every case for as long as it stays untouched
        for label, error, arrange in self.cases():
            with self.subTest(label):
                clean, h = h or self.live(), None
                before, pointer = state(clean), clean.path(POINTER).read_bytes()
                publisher, run_id = arrange(clean)
                with self.assertRaises(error):
                    publisher.publish(run_id)
                self.assert_untouched(clean, before)
                self.assertEqual(clean.path(POINTER).read_bytes(), pointer)
                self.assertEqual([record.snapshot_id for record in clean.registry.list()], [SID_A])
                h = clean
        h = h or self.live()
        h.gold.add(later())
        self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")

    def test_malformed_gold_is_refused_with_a_publication_error(self):
        base = later()
        lineage = base.lineage
        malformed = {
            "inventory cutoff is a number": replace(
                base, lineage=reinventoried(lineage, as_of_at=20260301)),
            "inventory cutoff is null": replace(base, lineage=reinventoried(lineage, as_of_at=None)),
            "inventory text is not encodable": replace(base, lineage=replace(
                lineage, context_json=lineage.context_json + "\ud800")),
            "lineage missing": replace(base, lineage=None),
            "rows missing": replace(base, jobs=None),
            "row is not a card": replace(base, jobs=(None, *base.jobs[1:]))}
        for label, snapshot in malformed.items():
            with self.subTest(label):
                h = self.live()
                h.gold.snapshots[RUN_B], h.gold.ready[RUN_B] = snapshot, True
                before = state(h)
                with self.assertRaises(errors.PublicationError):
                    h.publisher.publish(RUN_B)
                self.assert_untouched(h, before)

    def test_gold_read_failure_is_a_refusal_that_hides_the_cause(self):
        for failure in (RuntimeError("jdbc:secret-connection-string"), KeyError("job_explorer"),
                        OSError("disk detail")):
            with self.subTest(failure=type(failure).__name__):
                h = self.live(later())

                def explode(run_id, number, failure=failure):
                    raise failure

                h.gold.before_load = explode
                before = state(h)
                with self.assertRaises(errors.PublicationBlocked) as caught:
                    h.publisher.publish(RUN_B)
                reported = " ".join([str(caught.exception), *caught.exception.reasons])
                self.assertNotIn(str(failure.args[0]), reported)
                self.assert_untouched(h, before)
                h.gold.before_load = None
                self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")

    def test_GL_31_each_publication_right_is_independently_required(self):
        def arranged():
            return self.live(later(), first=support.make_gold(RUN_A, source="mocksource"),
                             sources=("mocksource", "test_publisher"))

        denials = {
            "missing": lambda h, right: h.authority.remove("test_publisher", right),
            "revoked": lambda h, right: h.authority.revoke("test_publisher", right),
            "pending": lambda h, right: h.authority.set("test_publisher", right,
                                                        permission_status="PENDING"),
            "expired": lambda h, right: h.authority.set(
                "test_publisher", right, effective_to_us=epoch_micros(h.clock())),
            "not yet effective": lambda h, right: h.authority.set(
                "test_publisher", right, effective_from_us=epoch_micros(h.clock()) + 1)}
        h = None  # reused while every refusal leaves it untouched
        for right in RIGHTS:
            for label, deny in denials.items():
                with self.subTest(right=right, denial=label):
                    clean, h = h or arranged(), None
                    before, granted = state(clean), deepcopy(clean.authority.rows)
                    deny(clean, right)
                    with self.assertRaises(errors.PublicationBlocked) as caught:
                        clean.publisher.publish(RUN_B)
                    reasons = caught.exception.reasons
                    self.assertEqual([right in reason for reason in reasons], [True])
                    self.assertNotIn(EVIDENCE, " ".join([str(caught.exception), *reasons]))
                    self.assert_untouched(clean, before)
                    self.assertEqual(clean.pointer()["snapshot_id"], SID_A)
                    self.assertIsNone(clean.record(SID_B))
                    clean.authority.rows = granted
                    h = clean
        h = h or arranged()
        self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")

    def test_required_attribution_must_match_the_published_source_entry(self):
        required = dict(attribution_required=True, attribution_text="Fixture Publisher",
                        attribution_url="https://publisher.example")
        cases = (({}, True), (dict(attribution_text="Another Publisher"), False),
                 (dict(attribution_url="https://elsewhere.example"), False),
                 (dict(attribution_text=None), False), (dict(attribution_url=None), False),
                 (dict(attribution_url="http://publisher.example"), False),
                 (dict(attribution_required=None), False))
        for right in RIGHTS:
            for changes, granted in cases:
                with self.subTest(right=right, changes=changes):
                    h = self.harness()
                    h.authority.set("test_publisher", right, **{**required, **changes})
                    if granted:
                        self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")
                        label = json.loads(h.files()[version(SID_A, "manifest")])["sources"][
                            "test_publisher"]["label"]
                        self.assertEqual(label, "Fixture Publisher")
                        continue
                    with self.assertRaises(errors.PublicationBlocked):
                        h.publisher.publish(RUN_A)
                    self.assert_nothing_published(h)

    def test_unanswerable_authority_blocks_publication(self):
        h = self.live(later())
        before = state(h)
        h.authority.fail = RuntimeError("resolver offline: " + EVIDENCE)
        with self.assertRaises(errors.PublicationBlocked) as caught:
            h.publisher.publish(RUN_B)
        self.assertNotIn(EVIDENCE, " ".join([str(caught.exception), *caught.exception.reasons]))
        self.assertEqual(len(caught.exception.reasons), 3)
        self.assertIsNone(h.record(SID_B))
        self.assertEqual(tree(h), before[0])
        self.assertEqual(h.pointer()["snapshot_id"], SID_A)

    def test_gold_cutoff_in_the_future_is_refused(self):
        moment = datetime(2026, 3, 1, 6, tzinfo=timezone.utc)
        for seconds, allowed in ((0, True), (1, False), (86400, False)):
            with self.subTest(seconds=seconds):
                h = self.harness(support.make_gold(RUN_A, cutoff=moment + timedelta(seconds=seconds)))
                h.clock.at = moment
                if allowed:
                    self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")
                    continue
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_A)
                self.assert_nothing_published(h)

    def test_source_without_a_policy_entry_is_refused(self):
        for policy in ({}, {"mocksource": SYNTHETIC_SOURCE_POLICY["mocksource"]}):
            with self.subTest(policy=sorted(policy)):
                h = self.harness()
                with self.assertRaises(errors.PublicationBlocked):
                    h.new_publisher(source_policy=policy).publish(RUN_A)
                self.assert_nothing_published(h)
                self.assertEqual(h.authority.calls, [])

    def test_rows_outside_the_contract_block_publication_unrepaired(self):
        base = later()
        first, rest = base.jobs[0], base.jobs[1:]

        def edited(**changes):
            return support.with_cards(base, (replace(first, **changes), *rest))

        violations = {
            "microsecond timestamp": edited(published_at_us=first.published_at_us - 1),
            "private link parameter": edited(source_url=first.source_url + "&api_key=hunter2"),
            "private fragment parameter": edited(source_url=first.source_url + "#token=hunter2"),
            "link with userinfo": edited(
                source_url=first.source_url.replace("//", "//hunter2@", 1)),
            "unapproved link origin": edited(source_url="https://hunter2.example/listing/1"),
            "plain http link": edited(source_url=first.source_url.replace("https:", "http:")),
            "untrimmed title": edited(title=" hunter2 Engineer"),
            "empty company": edited(company=""),
            "title longer than the reader accepts": edited(title="\U0001f680" * 121),
            "row id gap": support.with_cards(base, (first, *rest[1:])),
            "rows out of order": support.with_cards(base, (
                replace(first, row_id=1), replace(rest[0], row_id=0), *rest[1:])),
            "duplicate posting key": edited(posting_key=rest[0].posting_key,
                                            published_at_us=rest[0].published_at_us),
            "facets disagree with rows": support.with_cards(
                base, base.jobs, support.make_facets(base.jobs[:-1])),
            "facet group missing": support.with_cards(
                base, base.jobs, [option for option in base.facets if option.facet != "skill"])}
        for label, snapshot in violations.items():
            with self.subTest(label):
                h = self.live(snapshot)
                before = state(h)
                with self.assertRaises(errors.ContractViolation) as caught:
                    h.publisher.publish(RUN_B)
                self.assertNotIn("hunter2", " ".join([str(caught.exception),
                                                      *caught.exception.reasons]))
                self.assert_untouched(h, before)
                self.assertEqual(h.pointer()["snapshot_id"], SID_A)
        h = self.live(edited(title="\U0001f680" * 120, company="Soci\u00e9t\u00e9 \u6771\u4eac"))
        self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")


class Determinism(PublisherCase):
    def test_SNAP_04_identical_rebuild_is_byte_identical(self):
        first, second = self.harness(support.make_gold(RUN_A)), self.harness(support.make_gold(RUN_A))
        results = [h.publisher.publish(RUN_A) for h in (first, second)]
        files = first.files()
        self.assertEqual(sorted(files), sorted([POINTER, *version_paths(SID_A)]))
        for path in files:
            with self.subTest(path=path):
                self.assertEqual(second.files()[path], files[path])
        self.assertEqual(results[0].artifacts, results[1].artifacts)
        self.assertEqual(first.record(SID_A).artifacts, second.record(SID_A).artifacts)
        rows = json.loads(files[version(SID_A, "jobs")])["jobs"]
        self.assertEqual([row["row_id"] for row in rows], list(range(24)))
        order = [(-micros(row["published_at"]), support.utf16(row["posting_key"])) for row in rows]
        self.assertEqual(order, sorted(order))

    def test_SNAP_04_different_content_or_instant_changes_the_bytes(self):
        base = self.harness()
        moved = self.harness()
        moved.clock.advance(milliseconds=1)
        gold = support.make_gold(RUN_A)
        edited = self.harness(support.with_cards(
            gold, (replace(gold.jobs[0], title="Another Title"), *gold.jobs[1:])))
        for h in (base, moved, edited):
            h.publisher.publish(RUN_A)
        jobs, manifest = version(SID_A, "jobs"), version(SID_A, "manifest")
        self.assertEqual(moved.files()[jobs], base.files()[jobs])
        self.assertNotEqual(moved.files()[manifest], base.files()[manifest])
        self.assertNotEqual(moved.files()[POINTER], base.files()[POINTER])
        self.assertNotEqual(edited.files()[jobs], base.files()[jobs])
        self.assertNotEqual(edited.files()[manifest], base.files()[manifest])

    def test_SNAP_04_row_arrival_order_never_changes_the_bytes(self):
        gold = support.make_gold(RUN_A)
        shuffled = replace(gold, jobs=tuple(reversed(gold.jobs)),
                           facets=tuple(reversed(gold.facets)))
        reference, other = self.harness(gold), self.harness(shuffled)
        for h in (reference, other):
            h.publisher.publish(RUN_A)
        self.assertEqual(other.files(), reference.files())
        self.assertEqual(other.record(SID_A).gold, reference.record(SID_A).gold)
        resumed = self.interrupted()
        resumed.gold.add(shuffled)
        self.assertEqual(resumed.publisher.publish(RUN_A).status, "PUBLISHED")
        self.assertEqual(resumed.files(), reference.files())

    def test_SNAP_06_clock_time_zone_never_changes_the_bytes(self):
        reference = self.harness()
        reference.publisher.publish(RUN_A)
        for label, moment in (("tashkent", NOW.astimezone(timezone(timedelta(hours=5)))),
                              ("naive utc", NOW.replace(tzinfo=None))):
            with self.subTest(clock=label):
                h = self.harness()
                h.clock.at = moment
                h.publisher.publish(RUN_A)
                self.assertEqual(h.files(), reference.files())
                self.assertEqual(h.record(SID_A).published_at, PUBLISHED_AT)

    def test_SNAP_04_retry_reuses_the_pinned_publication_time(self):
        reference = self.harness()
        reference.publisher.publish(RUN_A)
        h = self.interrupted()
        self.assertEqual((h.record(SID_A).published_at, h.record(SID_A).expires_at),
                         (PUBLISHED_AT, EXPIRES_AT))
        h.clock.advance(minutes=7, milliseconds=1)
        result = h.new_publisher(ttl=timedelta(hours=1)).publish(RUN_A)
        self.assertEqual((result.status, result.activated, result.replayed),
                         ("PUBLISHED", True, False))
        self.assertEqual(h.files(), reference.files())
        self.assertEqual(result.artifacts, reference.record(SID_A).artifacts)
        record = h.record(SID_A)
        self.assertEqual((record.published_at, record.expires_at, record.created_at),
                         (PUBLISHED_AT, EXPIRES_AT, PUBLISHED_AT))
        self.assertEqual(record.activated_at, "2026-03-01T03:07:00.251Z")
        self.assertEqual(record.history[-1]["at"], "2026-03-01T03:07:00.251Z")

    def test_idempotent_replay_writes_nothing(self):
        h = self.harness()
        first = h.publisher.publish(RUN_A)
        before, record, mark = tree(h), h.record(SID_A), len(h.storage.log)
        h.clock.advance(minutes=5)
        for publisher in (h.publisher, h.new_publisher()):
            replay = publisher.publish(RUN_A)
            self.assertEqual((replay.snapshot_id, replay.status, replay.activated, replay.replayed),
                             (SID_A, "PUBLISHED", False, True))
            self.assertEqual((replay.pointer_version, replay.artifacts,
                              replay.previous_snapshot_id),
                             (first.pointer_version, first.artifacts, None))
        self.assertEqual(writes(h.storage, mark), [])
        self.assertEqual(tree(h), before)
        after = h.record(SID_A)
        self.assertEqual((after.status, after.history, after.artifacts, after.activation),
                         (record.status, record.history, record.artifacts, record.activation))
        self.assertIsNone(h.guard.inspect()["owner"])


class Expiry(PublisherCase):
    def test_expiry_is_published_at_plus_ttl(self):
        for ttl, expected in ((None, EXPIRES_AT), (timedelta(hours=6), "2026-03-01T09:00:00.250Z"),
                              (timedelta(days=7), "2026-03-08T03:00:00.250Z")):
            with self.subTest(ttl=ttl):
                h = self.harness(ttl=ttl)
                h.publisher.publish(RUN_A)
                self.assertEqual((h.pointer()["published_at"], h.pointer()["expires_at"]),
                                 (PUBLISHED_AT, expected))
                self.assertEqual(h.record(SID_A).expires_at, expected)

    def test_expiry_is_clamped_to_the_earliest_grant_end_floored_to_milliseconds(self):
        for right in RIGHTS:
            with self.subTest(right=right):
                h = self.harness()
                for other in RIGHTS:
                    h.authority.set("test_publisher", other,
                                    effective_to_us=epoch_micros(NOW + timedelta(hours=30)))
                h.authority.set("test_publisher", right,
                                effective_to_us=epoch_micros(NOW + timedelta(hours=5)) + 1999)
                h.publisher.publish(RUN_A)
                self.assertEqual(h.pointer()["expires_at"], "2026-03-01T08:00:00.251Z")
                self.assertEqual(h.record(SID_A).expires_at, "2026-03-01T08:00:00.251Z")
                self.assertEqual(h.storage.cache_controls[key(version(SID_A, "manifest"))],
                                 "public, max-age=18000, immutable")

    def test_grant_ending_at_or_before_published_at_is_refused(self):
        instant = epoch_micros(NOW)
        for end, served in ((instant + 900, False), (instant + 1000, True)):
            with self.subTest(end=end - instant):
                h = self.harness()
                h.clock.advance(microseconds=300)
                h.authority.set("test_publisher", "PUBLIC_JSON_REDISTRIBUTION", effective_to_us=end)
                if served:
                    h.publisher.publish(RUN_A)
                    self.assertEqual((h.pointer()["published_at"], h.pointer()["expires_at"]),
                                     (PUBLISHED_AT, "2026-03-01T03:00:00.251Z"))
                    continue
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_A)
                self.assert_nothing_published(h)

    def test_resume_is_refused_when_fresh_grants_do_not_cover_the_pinned_expiry(self):
        pinned = micros(EXPIRES_AT)
        for end, covered in ((pinned - 1, False), (epoch_micros(NOW + timedelta(hours=12)), False),
                             (pinned, True)):
            with self.subTest(end=end - pinned):
                h = self.interrupted()
                h.clock.advance(minutes=5)
                h.authority.set("test_publisher", "CDN_DISTRIBUTION", effective_to_us=end)
                if covered:
                    self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")
                    self.assertEqual(h.pointer()["expires_at"], EXPIRES_AT)
                    continue
                before = tree(h)
                with self.assertRaisesRegex(errors.PublicationBlocked, "does not cover"):
                    h.publisher.publish(RUN_A)
                self.assertEqual(tree(h), before)
                self.assertIsNone(h.pointer())
                record = h.record(SID_A)
                self.assertEqual((record.status, record.expires_at), ("VALIDATING", EXPIRES_AT))
                self.assertIsNone(h.guard.inspect()["owner"])

    def test_activation_is_refused_when_a_grant_was_shortened_after_staging(self):
        h = self.harness()

        def shorten(number):
            if number == 4:  # first evaluation of the activation phase
                h.authority.set("test_publisher", "PUBLIC_LISTINGS",
                                effective_to_us=epoch_micros(NOW + timedelta(hours=1)))

        h.authority.before_evaluate = shorten
        with self.assertRaisesRegex(errors.PublicationBlocked, "does not cover"):
            h.publisher.publish(RUN_A)
        self.assertIsNone(h.pointer())
        self.assertEqual(h.record(SID_A).status, "VALIDATED")
        self.assertIsNone(h.record(SID_A).activation)
        self.assertEqual(sorted(h.files()), sorted(version_paths(SID_A)))
        self.assertIsNone(h.guard.inspect()["owner"])

    def test_resume_after_expiry_expires_the_record(self):
        for early, expired in ((1, False), (0, True), (-3_600_000, True)):
            with self.subTest(milliseconds_before_expiry=early):
                h = self.interrupted()
                h.clock.advance(hours=24, milliseconds=-early)
                if not expired:
                    self.assertEqual(h.publisher.publish(RUN_A).status, "PUBLISHED")
                    continue
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_A)
                self.assertEqual(h.record(SID_A).status, "EXPIRED")
                self.assertEqual(h.record(SID_A).history[-1]["to"], "EXPIRED")
                self.assertIsNone(h.pointer())
                before = state(h)
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_A)
                self.assert_untouched(h, before)

    def test_resume_after_expiry_stores_no_further_artifact(self):
        h = self.interrupted()
        before = sorted(tree(h))
        h.clock.advance(hours=25)
        with self.assertRaises(errors.PublicationBlocked):
            h.publisher.publish(RUN_A)
        self.assertEqual(h.record(SID_A).status, "EXPIRED")
        self.assertEqual(sorted(tree(h)), before)


class PayloadBudget(PublisherCase):
    def test_oversized_snapshot_blocks_publication_without_dropping_listings(self):
        for over in (1, 4096):
            with self.subTest(bytes_over=over):
                h = self.live(sized_gold(RUN_B, BUDGET + over))
                before, mark = state(h), len(h.storage.log)
                with self.assertRaises(errors.PayloadBudgetExceeded):
                    h.publisher.publish(RUN_B)
                self.assert_untouched(h, before)
                self.assertEqual(writes(h.storage, mark), [])
                self.assertIsNone(h.record(SID_B))
                self.assertEqual(h.pointer()["snapshot_id"], SID_A)

    def test_payload_exactly_at_the_budget_publishes_every_listing(self):
        gold = sized_gold(RUN_B, BUDGET)
        h = self.live(gold)
        result = h.publisher.publish(RUN_B)
        stored = h.path(version(SID_B, "jobs")).read_bytes()
        total = sum(len(data) for path, data in h.files().items() if path == POINTER or SID_B in path)
        self.assertEqual((result.status, total), ("PUBLISHED", BUDGET))
        self.assertEqual(stored, jobs_bytes(gold))
        self.assertEqual(h.record(SID_B).record_count, 5000)
        self.assertEqual([row["posting_key"] for row in json.loads(stored)["jobs"]],
                         [card.posting_key for card in gold.jobs])
        self.assertEqual(h.pointer()["snapshot_id"], SID_B)


class Corruption(PublisherCase):
    def test_SNAP_08_damaged_upload_fails_closed_and_stays_failed(self):
        names = ("jobs", "facets", "manifest")
        for action, number in (("truncate", 1), ("truncate", 2), ("truncate", 3),
                               ("corrupt", 1), ("corrupt", 3)):
            with self.subTest(action=action, artifact=names[number - 1]):
                h = self.live(later(), later(RUN_C, hours=2))
                pointer = h.path(POINTER).read_bytes()
                h.storage.plan = {("create", h.storage.counts["create"] + number): action}
                with self.assertRaises(errors.ArtifactIntegrityError):
                    h.publisher.publish(RUN_B)
                record = h.record(SID_B)
                self.assertEqual((record.status, record.error_code), ("FAILED", "READBACK_MISMATCH"))
                self.assertEqual((record.history[-1]["from"], record.history[-1]["to"]),
                                 ("VALIDATING", "FAILED"))
                self.assertNotIn("delete", [method for method, _ in h.storage.log])
                self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                self.assertEqual(h.record(SID_A).status, "PUBLISHED")
                self.assertIsNone(h.guard.inspect()["owner"])
                damaged = h.path(version(SID_B, names[number - 1])).read_bytes()
                self.assertNotEqual(digest(damaged),
                                    record.artifacts[version(SID_B, names[number - 1])]["sha256"])
                before = state(h)
                h.clock.advance(minutes=1)
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_B)
                self.assert_untouched(h, before)
                h.clock.advance(hours=2)
                self.assertEqual(h.publisher.publish(RUN_C).previous_snapshot_id, SID_A)
                self.assertEqual(h.pointer()["snapshot_id"], SID_C)
                self.assertEqual({path: tree(h)[path] for path in before[0] if path != POINTER},
                                 {path: before[0][path] for path in before[0] if path != POINTER})
                self.assertEqual(h.record(SID_B).status, "FAILED")

    def test_SNAP_08_damaged_first_upload_leaves_the_site_unpublished(self):
        h = self.harness(storage_plan={("create", 1): "corrupt"})
        with self.assertRaises(errors.ArtifactIntegrityError):
            h.publisher.publish(RUN_A)
        self.assertIsNone(h.pointer())
        self.assertEqual((h.record(SID_A).status, h.record(SID_A).error_code),
                         ("FAILED", "READBACK_MISMATCH"))
        self.assertEqual(h.publisher.status()["pointer"], None)

    def test_SNAP_08_artifact_damaged_after_validation_is_never_activated_or_repaired(self):
        for name in ("jobs", "facets", "manifest"):
            with self.subTest(artifact=name):
                h = self.live(later())
                pointer = h.path(POINTER).read_bytes()
                h.gold.before_load = lambda run_id, number: h.gold.ready.update(
                    {RUN_B: h.gold.loads.count(RUN_B) != 2})
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_B)
                self.assertEqual(h.record(SID_B).status, "VALIDATED")
                h.gold.before_load = None
                h.gold.ready[RUN_B] = True
                stored = h.path(version(SID_B, name))
                damaged = stored.read_bytes()[:-1] + b" "
                stored.write_bytes(damaged)
                mark = len(h.storage.log)
                with self.assertRaises(errors.ArtifactIntegrityError):
                    h.publisher.publish(RUN_B)
                self.assertEqual((h.record(SID_B).status, h.path(POINTER).read_bytes()),
                                 ("FAILED", pointer))
                self.assertEqual(stored.read_bytes(), damaged)
                self.assertEqual([step for step in writes(h.storage, mark)
                                  if step[0] in ("replace", "delete")], [])
                self.assertEqual(h.record(SID_A).status, "PUBLISHED")

    def test_SNAP_08_foreign_object_at_an_immutable_path_is_never_overwritten(self):
        foreign = b'{"foreign":true}'
        for name in ("jobs", "facets", "manifest"):
            with self.subTest(artifact=name):
                h = self.live(later())
                pointer = h.path(POINTER).read_bytes()
                h.local.create(key(version(SID_B, name)), foreign, cache_control="no-store")
                planted = h.path(version(SID_B, name)).stat().st_mtime_ns
                with self.assertRaises(errors.ArtifactIntegrityError):
                    h.publisher.publish(RUN_B)
                record = h.record(SID_B)
                self.assertEqual((record.status, record.error_code), ("FAILED", "IMMUTABLE_CONFLICT"))
                self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                before = state(h)
                with self.assertRaises(errors.PublicationBlocked):
                    h.publisher.publish(RUN_B)
                self.assert_untouched(h, before)
                stored = h.path(version(SID_B, name))
                self.assertEqual((stored.read_bytes(), stored.stat().st_mtime_ns), (foreign, planted))


class PartialUpload(PublisherCase):
    def reference(self):
        h = self.live(later())
        h.publisher.publish(RUN_B)
        return h.files()

    def test_SNAP_08_interrupted_upload_resumes_byte_identical(self):
        reference = self.reference()
        for number in (1, 2, 3):
            for moment in ("before", "after"):
                with self.subTest(create=number, failure=moment):
                    h = self.live(later())
                    pointer = h.path(POINTER).read_bytes()
                    h.storage.plan = {("create", h.storage.counts["create"] + number): moment}
                    if moment == "after":
                        # The write landed although the call raised: the publisher reads the
                        # object back, finds the validated bytes and carries on.
                        result = h.publisher.publish(RUN_B)
                        self.assertEqual((result.status, result.activated), ("PUBLISHED", True))
                        self.assertEqual(h.files(), reference)
                        self.assertIsNone(h.guard.inspect()["owner"])
                        continue
                    with self.assertRaises(support.InjectedFault):
                        h.publisher.publish(RUN_B)
                    self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                    self.assertEqual((h.record(SID_B).status, h.record(SID_A).status),
                                     ("VALIDATING", "PUBLISHED"))
                    self.assertIsNone(h.guard.inspect()["owner"])
                    stored = number - (moment == "before")
                    partial = tree(h)
                    self.assertEqual(sorted(path for path in partial if SID_B in path),
                                     sorted(version_paths(SID_B)[:stored]))
                    h.clock.advance(minutes=3)
                    result = h.publisher.publish(RUN_B)
                    self.assertEqual((result.status, result.activated, result.replayed,
                                      result.previous_snapshot_id),
                                     ("PUBLISHED", True, False, SID_A))
                    self.assertEqual(h.files(), reference)
                    complete = tree(h)
                    self.assertEqual({path: complete[path] for path in partial if path != POINTER},
                                     {path: partial[path] for path in partial if path != POINTER})
                    self.assertEqual([entry["to"] for entry in h.record(SID_B).history],
                                     ["VALIDATING", "VALIDATED", "PUBLISHED"])

    def test_SNAP_08_transient_readback_failure_is_retryable(self):
        h = self.live(later())
        pointer = h.path(POINTER).read_bytes()
        publisher = h.new_publisher(storage=ReadbackOutage(h.local))
        with self.assertRaises(support.InjectedFault):
            publisher.publish(RUN_B)
        self.assertEqual(h.path(POINTER).read_bytes(), pointer)
        self.assertEqual((h.record(SID_B).status, h.record(SID_B).error_code),
                         ("VALIDATING", None))
        self.assertIsNone(h.guard.inspect()["owner"])
        partial = tree(h)
        self.assertEqual(sorted(path for path in partial if SID_B in path),
                         sorted(version_paths(SID_B)))
        self.assertEqual(publisher.publish(RUN_B).status, "PUBLISHED")
        self.assertEqual(h.files(), self.reference())
        self.assertEqual({path: tree(h)[path] for path in partial if path != POINTER},
                         {path: partial[path] for path in partial if path != POINTER})

    def test_manifest_is_uploaded_last_and_the_pointer_moves_after_readback(self):
        h = self.harness()
        storage = RecordingStorage(h.local)
        h.new_publisher(storage=storage).publish(RUN_A)
        keys = [key(path) for path in version_paths(SID_A)]
        self.assertEqual([name for method, name in storage.log if method == "create"], keys)
        swap = storage.log.index(("replace", key(POINTER)))
        for name in keys:
            self.assertLess(storage.log.index(("create", name)), swap)
            self.assertIn(("read", name), storage.log[storage.log.index(("create", keys[-1])):swap])
        self.assertEqual(writes(storage), [("create", name) for name in keys]
                         + [("replace", key(POINTER))])
        self.assertEqual(storage.cache_controls,
                         {name: "public, max-age=86400, immutable" for name in keys})
        self.assertEqual(storage.replaced, [(key(POINTER), "no-store", None)])
        first = h.local.read(key(POINTER)).version
        h.gold.add(later())
        h.clock.advance(hours=1)
        h.new_publisher(storage=storage).publish(RUN_B)
        self.assertEqual(storage.replaced[1:], [(key(POINTER), "no-store", first)])
        self.assertNotIn("delete", [method for method, _ in storage.log])

    def test_resumed_upload_never_caches_beyond_the_remaining_lifetime(self):
        h = self.interrupted()
        h.clock.advance(minutes=30, milliseconds=500)
        h.publisher.publish(RUN_A)
        jobs, facets, manifest = (key(path) for path in version_paths(SID_A))
        self.assertEqual(h.storage.cache_controls, {
            jobs: "public, max-age=86400, immutable",
            facets: "public, max-age=84599, immutable",
            manifest: "public, max-age=84599, immutable"})


class LineagePinning(PublisherCase):
    def test_gold_rows_changed_before_the_resume_are_refused(self):
        base = later()
        first = base.jobs[0]
        changes = {
            "row removed": support.with_cards(base, base.jobs[:-1]),
            "title edited": support.with_cards(
                base, (replace(first, title="Edited Title"), *base.jobs[1:])),
            "facet label edited": replace(base, facets=tuple(
                replace(option, label=option.label + " (edited)") if option.facet == "mode"
                else option for option in base.facets)),
            "inventory changed": replace(base, lineage=support.make_lineage(
                RUN_B, cutoff=CUTOFF + timedelta(hours=1), salt="-rebuilt"))}
        for label, changed in changes.items():
            with self.subTest(label):
                h = self.live(base)
                pointer = h.path(POINTER).read_bytes()
                h.storage.plan = {("create", h.storage.counts["create"] + 2): "before"}
                with self.assertRaises(support.InjectedFault):
                    h.publisher.publish(RUN_B)
                h.gold.add(changed)
                before = state(h)
                with self.assertRaises(errors.LineageConflict):
                    h.publisher.publish(RUN_B)
                self.assert_untouched(h, before)
                self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                self.assertEqual(h.record(SID_B).status, "VALIDATING")
                h.gold.add(base)
                self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")
                self.assertEqual(h.path(version(SID_B, "jobs")).read_bytes(), jobs_bytes(base))

    def swap_on_second_load(self, h, change):
        def hook(run_id, number):
            if h.gold.loads.count(RUN_B) == 2:
                change()
        h.gold.before_load = hook

    def test_gold_changed_between_staging_and_activation_is_refused(self):
        base = later()
        changed = support.with_cards(base, base.jobs[:-1])
        rebuilt = replace(base, lineage=support.make_lineage(
            RUN_B, cutoff=CUTOFF + timedelta(hours=1), salt="-rebuilt"))
        for label, other in (("rows", changed), ("inventory", rebuilt)):
            with self.subTest(label):
                h = self.live(base)
                pointer = h.path(POINTER).read_bytes()
                self.swap_on_second_load(h, lambda: h.gold.add(other))
                with self.assertRaises(errors.LineageConflict):
                    h.publisher.publish(RUN_B)
                self.assertEqual(h.gold.loads.count(RUN_B), 2)
                self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                record = h.record(SID_B)
                self.assertEqual((record.status, record.activation), ("VALIDATED", None))
                self.assertEqual(h.record(SID_A).status, "PUBLISHED")
                self.assertIsNone(h.guard.inspect()["owner"])
                h.gold.before_load = None
                with self.assertRaises(errors.LineageConflict):
                    h.publisher.publish(RUN_B)
                self.assertEqual(h.path(POINTER).read_bytes(), pointer)
                h.gold.add(base)
                self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")
                self.assertEqual(h.pointer()["snapshot_id"], SID_B)

    def test_gold_not_ready_before_activation_is_refused(self):
        h = self.live(later())
        pointer = h.path(POINTER).read_bytes()
        self.swap_on_second_load(h, lambda: h.gold.ready.update({RUN_B: False}))
        with self.assertRaises(errors.PublicationBlocked):
            h.publisher.publish(RUN_B)
        self.assertEqual(h.path(POINTER).read_bytes(), pointer)
        self.assertEqual((h.record(SID_B).status, h.record(SID_A).status),
                         ("VALIDATED", "PUBLISHED"))
        self.assertIsNone(h.guard.inspect()["owner"])
        h.gold.before_load = None
        with self.assertRaises(errors.PublicationBlocked):
            h.publisher.publish(RUN_B)
        self.assertEqual(h.path(POINTER).read_bytes(), pointer)
        h.gold.ready[RUN_B] = True
        self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")


class Supersession(PublisherCase):
    def test_second_publication_supersedes_the_first(self):
        h = self.harness(support.make_gold(RUN_A), later())
        first = h.publisher.publish(RUN_A)
        kept = {path: stored for path, stored in tree(h).items() if path != POINTER}
        h.clock.advance(hours=2)
        second = h.publisher.publish(RUN_B)
        self.assertEqual((second.status, second.activated, second.replayed,
                          second.previous_snapshot_id, second.purge_required),
                         ("PUBLISHED", True, False, SID_A, True))
        self.assertNotEqual(second.pointer_version, first.pointer_version)
        self.assertEqual(h.pointer(), {
            "snapshot_id": SID_B, "schema_version": 1, "manifest_url": version(SID_B, "manifest"),
            "published_at": "2026-03-01T05:00:00.250Z", "expires_at": "2026-03-02T05:00:00.250Z"})
        old, new = h.record(SID_A), h.record(SID_B)
        self.assertEqual((old.status, old.superseded_by, old.previous_snapshot_id),
                         ("SUPERSEDED", SID_B, None))
        self.assertEqual((old.history[-1]["from"], old.history[-1]["to"], old.history[-1]["at"]),
                         ("PUBLISHED", "SUPERSEDED", "2026-03-01T05:00:00.250Z"))
        self.assertEqual((new.status, new.previous_snapshot_id, new.superseded_by),
                         ("PUBLISHED", SID_A, None))
        self.assertEqual((new.activation["expected_pointer_snapshot_id"],
                          new.activation["expected_pointer_version"]),
                         (SID_A, first.pointer_version))
        self.assertEqual([record.status for record in h.registry.list()],
                         ["SUPERSEDED", "PUBLISHED"])
        stored = tree(h)
        self.assertEqual(sorted(stored), sorted([POINTER, *version_paths(SID_A),
                                                 *version_paths(SID_B)]))
        self.assertEqual({path: stored[path] for path in kept}, kept)
        for path in (*version_paths(SID_A), *version_paths(SID_B)):
            with self.subTest(immutable=path):
                current = h.local.read(key(path))
                with self.assertRaises(errors.ObjectExists):
                    h.local.create(key(path), b"{}", cache_control="no-store")
                with self.assertRaises(errors.StorageError):
                    h.local.replace(key(path), b"{}", expected_version=current.version,
                                    cache_control="no-store")
                self.assertEqual(h.local.read(key(path)).data, current.data)
        JsonSnapshotExporter().verify(h.path(POINTER).read_bytes(),
                                      lambda path: h.path(path).read_bytes(),
                                      expected=new.artifacts)

    def test_expired_predecessor_is_expired_instead_of_superseded(self):
        h = self.harness(support.make_gold(RUN_A), later())
        h.publisher.publish(RUN_A)
        h.clock.advance(hours=24)
        self.assertEqual(h.publisher.publish(RUN_B).previous_snapshot_id, SID_A)
        self.assertEqual((h.record(SID_A).status, h.record(SID_B).status),
                         ("EXPIRED", "PUBLISHED"))
        self.assertEqual(h.pointer()["snapshot_id"], SID_B)

    def test_stale_publication_is_refused(self):
        older = support.make_gold(RUN_B, cutoff=CUTOFF - timedelta(days=1))
        same = support.make_gold(RUN_B)
        cases = (("older cutoff", older, dict(hours=1), False),
                 ("cutoff one second older", support.make_gold(
                     RUN_B, cutoff=CUTOFF - timedelta(seconds=1)), dict(hours=1), False),
                 ("same instant", same, dict(), False),
                 ("same millisecond", same, dict(microseconds=400), False),
                 ("clock moved back", same, dict(minutes=-30), False),
                 ("one millisecond later", same, dict(milliseconds=1), True))
        for label, gold, delta, accepted in cases:
            with self.subTest(label):
                h = self.harness(support.make_gold(RUN_A), gold)
                h.publisher.publish(RUN_A)
                pointer, first = tree(h)[POINTER], h.record(SID_A)
                h.clock.advance(**delta)
                if accepted:
                    self.assertEqual(h.publisher.publish(RUN_B).previous_snapshot_id, SID_A)
                    continue
                with self.assertRaisesRegex(errors.PublicationBlocked,
                                            "newer snapshot is already published"):
                    h.publisher.publish(RUN_B)
                self.assertEqual(tree(h)[POINTER], pointer)
                self.assertEqual(h.record(SID_A), first)
                self.assertNotIn(h.record(SID_B).status, ("PUBLISHED", "SUPERSEDED"))
                self.assertIsNone(h.guard.inspect()["owner"])
                h.clock.advance(hours=3)
                with self.assertRaisesRegex(errors.PublicationBlocked,
                                            "newer snapshot is already published"):
                    h.publisher.publish(RUN_B)
                self.assertEqual(tree(h)[POINTER], pointer)

    def test_intent_pinned_before_a_later_publication_is_stale(self):
        h = self.harness(support.make_gold(RUN_A), later(),
                         storage_plan={("create", 2): "before"})
        with self.assertRaises(support.InjectedFault):
            h.publisher.publish(RUN_B)
        h.clock.advance(hours=1)
        h.publisher.publish(RUN_A)
        pointer = h.path(POINTER).read_bytes()
        h.clock.advance(hours=1)
        with self.assertRaisesRegex(errors.PublicationBlocked,
                                    "newer snapshot is already published"):
            h.publisher.publish(RUN_B)
        self.assertEqual(h.path(POINTER).read_bytes(), pointer)
        self.assertEqual((h.record(SID_A).status, h.record(SID_B).published_at),
                         ("PUBLISHED", PUBLISHED_AT))
        self.assertNotIn(h.record(SID_B).status, ("PUBLISHED", "SUPERSEDED"))

    def test_superseded_snapshot_cannot_be_republished(self):
        h = self.live(later())
        h.publisher.publish(RUN_B)
        before = state(h)
        for publisher in (h.publisher, h.new_publisher()):
            with self.assertRaisesRegex(errors.PublicationBlocked, "use rollback"):
                publisher.publish(RUN_A)
        self.assert_untouched(h, before)
        self.assertEqual((h.pointer()["snapshot_id"], h.record(SID_A).status),
                         (SID_B, "SUPERSEDED"))

    def test_failed_expired_and_revoked_snapshots_cannot_be_published(self):
        def failed(h):
            h.local.create(key(version(SID_A, "facets")), b"{}", cache_control="no-store")
            with self.assertRaises(errors.ArtifactIntegrityError):
                h.publisher.publish(RUN_A)

        def expired(h):
            h.storage.plan = {("create", 2): "before"}
            with self.assertRaises(support.InjectedFault):
                h.publisher.publish(RUN_A)
            h.clock.advance(hours=25)
            with self.assertRaises(errors.PublicationBlocked):
                h.publisher.publish(RUN_A)

        def revoked(h):
            h.storage.plan = {("create", 2): "before"}
            with self.assertRaises(support.InjectedFault):
                h.publisher.publish(RUN_A)
            h.publisher.revoke(SID_A, reason="rights withdrawn")

        for status, arrange in (("FAILED", failed), ("EXPIRED", expired), ("REVOKED", revoked)):
            with self.subTest(status=status):
                h = self.harness(support.make_gold(RUN_A), later())
                arrange(h)
                self.assertEqual(h.record(SID_A).status, status)
                before, loads = state(h), len(h.gold.loads)
                for publisher in (h.publisher, h.new_publisher()):
                    with self.assertRaises(errors.PublicationBlocked):
                        publisher.publish(RUN_A)
                self.assert_untouched(h, before)
                self.assertIsNone(h.pointer())
                self.assertEqual(len(h.gold.loads), loads)
                h.clock.advance(hours=1)
                self.assertEqual(h.publisher.publish(RUN_B).status, "PUBLISHED")
                self.assertEqual((h.pointer()["snapshot_id"], h.record(SID_A).status),
                                 (SID_B, status))


class ApprovedProjections(PublisherCase):
    def test_port_can_only_load_the_two_approved_projections(self):
        port = gold_source.GoldSnapshotSource
        self.assertEqual(port.__abstractmethods__, frozenset({"load"}))
        self.assertEqual([name for name in vars(port) if not name.startswith("_")], ["load"])
        self.assertEqual(list(inspect.signature(port.load).parameters), ["self", "run_id"])
        self.assertEqual([field.name for field in fields(model.GoldSnapshot)],
                         ["lineage", "jobs", "facets"])
        self.assertEqual(model.APPROVED_PROJECTIONS,
                         {"jobs": "job_explorer", "facets": "filter_options"})
        self.assertEqual(set(model.UNPUBLISHED_GOLD_DATASETS), set(UNPUBLISHED))

    def test_unpublished_gold_datasets_are_refused(self):
        for name in (*UNPUBLISHED, "job_explorer", "filter_options", "JOBS", "jobs ", "", None):
            with self.subTest(name=name), self.assertRaises(errors.PublicationBlocked):
                gold_source.approved_dataset(name)
        self.assertEqual([gold_source.approved_dataset(name) for name in ("jobs", "facets")],
                         ["job_explorer", "filter_options"])

    def test_publisher_reads_gold_only_through_load(self):
        class OnlyLoad(gold_source.GoldSnapshotSource):
            def __init__(self, snapshot):
                self.snapshot, self.requests = snapshot, []

            def load(self, run_id):
                self.requests.append(run_id)
                return self.snapshot

            def __getattr__(self, name):
                raise AssertionError(f"the publisher asked the Gold port for {name}")

        h = self.harness()
        port = OnlyLoad(support.make_gold(RUN_A))
        self.assertEqual(h.new_publisher(gold=port).publish(RUN_A).status, "PUBLISHED")
        self.assertEqual(set(port.requests), {RUN_A})
        self.assertGreaterEqual(len(port.requests), 2)
        stored = "".join(data.decode("utf-8") for data in h.files().values())
        for name in UNPUBLISHED:
            self.assertNotIn(name, stored)


if __name__ == "__main__":
    unittest.main()
