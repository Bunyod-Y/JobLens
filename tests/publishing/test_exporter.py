"""Exporter tests on in-memory models and a dict-backed fetch. Writes nothing; no storage, network or Spark."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import unittest

from data_platform.publishing import exporter as ex
from data_platform.publishing.errors import (ArtifactIntegrityError, ContractViolation,
                                             ObjectNotFound, PayloadBudgetExceeded)
from data_platform.publishing.model import (FACETS, Coverage, ExportBundle, FacetOption, JobCard,
                                            PublicSnapshot, SourceEntry, VerifiedSnapshot)
from data_platform.publishing.schema import ContractSchema
from tests.publishing import support

try:
    import jsonschema
except ImportError:
    jsonschema = None

REPO = Path(__file__).resolve().parents[2]
SCHEMA = json.loads((REPO / "contracts" / "public-snapshot-v1.schema.json").read_text(encoding="utf-8"))
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SID = support.make_lineage(support.RUN_A).snapshot_id
OTHER = support.make_lineage(support.RUN_B).snapshot_id
PUBLISHED = (support.NOW - EPOCH) // timedelta(microseconds=1)  # 2026-03-01T03:00:00.250Z
EXPIRES = PUBLISHED + 48 * 3600 * 1_000_000
CUTOFF = (support.CUTOFF - EPOCH) // timedelta(microseconds=1)
SOURCE = SourceEntry("test_publisher", "Fixture Publisher", "https://publisher.example",
                     ("https://publisher.example",))
MOCK = SourceEntry("mock", "Mock Source", "https://example.invalid", ("https://example.invalid",))
POINTER = "/data/current.json"
JOBS, FACETS_PATH, MANIFEST = (f"/data/v/{SID}/{name}.json" for name in ("jobs", "facets", "manifest"))
STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", re.ASCII)
ASTRAL = "\U0001f600"  # one code point, two UTF-16 code units
JS_WHITESPACE = [0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20, 0xA0, 0x1680, *range(0x2000, 0x200B),
                 0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF]
BAD_TEXT = {"empty": "", "leading space": " x", "trailing space": "x ", "leading tab": "\tx",
            "trailing newline": "x\n", "leading BOM": "\ufeffx", "trailing NBSP": "x\u00a0",
            "241 units": "x" * 241, "241 units in 121 code points": ASTRAL * 120 + "x"}
GOOD_TEXT = {"one unit": "x", "240 units": "x" * 240, "240 units in 120 code points": ASTRAL * 120,
             "inner whitespace": "a \u00a0 b", "zero width space edge": "\u200bx\u200b",
             "next line edge": "\x85x\x85"}
PRIVATE_NAMES = ("api_key", "apikey", "api-key", "API_KEY", "token", "access_token", "secret",
                 "client_secret", "password", "signature", "X-Amz-Signature", "credential",
                 "authorization", "app_id", "appid", "app-id", "APP_ID", "%74oken", "to%6ben")
FORBIDDEN = ("description", "job_description", "salary", "salary_min", "salary_max",
             "salary_currency", "salary_p50", "seniority", "seniority_level", "business_hash",
             "payload", "payload_hash", "run_id", "bronze_run_id", "silver_run_id", "metrics",
             "metric_value", "aggregates", "aggregate_total", "translation_key", "sort_order",
             "evidence", "evidence_reference", "permission_id", "permission_version", "grants",
             "pins", "lineage", "inventory_sha256", "email", "phone", "posting_count",
             "company_count", "demand_ratio", "median", "pay_p25", "pay_p75", "pay_median",
             "attribution_text", "unapproved_field", "api_key", "token", "secret", "password",
             "signature", "credential", "authorization", "app_id", "Description", "SALARY_MIN",
             "Run_Id", "Business_Hash")
LEAK = re.compile(r"description|salary|seniority|_hash$|run_id|aggregate|metric|sort_order|"
                  r"translation_key|payload|evidence|permission|lineage|_count$|_ratio$|median|"
                  r"email|phone", re.IGNORECASE)


def encode(document):
    """The repository canonical JSON convention, written independently of canonical.py."""
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def digest(data):
    return {"bytes": len(data), "sha256": sha256(data).hexdigest()}


def iso(micros):
    instant = EPOCH + timedelta(microseconds=micros)
    return instant.strftime("%Y-%m-%dT%H:%M:%S") + f".{instant.microsecond // 1000:03d}Z"


def derive_facets(cards, label="Label {}".format):
    """filter_options for cards outside the fixture vocabulary; options ordered by id."""
    members = {facet: {} for facet in FACETS}
    for card in cards:
        values = {"role": [card.role_id], "country": [card.country],
                  "mode": [card.mode] if card.mode else [], "skill": card.skill_ids}
        for facet, items in values.items():
            for value in items:
                members[facet].setdefault(value, set()).add(card.row_id)
    return tuple(FacetOption(facet, value, label(value), order, tuple(sorted(groups[value])))
                 for facet, groups in members.items() for order, value in enumerate(sorted(groups)))


def snapshot(cards=None, facets=None, **changes):
    cards = support.make_cards() if cards is None else tuple(cards)
    values = dict(snapshot_id=SID, published_at_us=PUBLISHED, expires_at_us=EXPIRES, jobs=cards,
                  facets=support.make_facets(cards) if facets is None else tuple(facets),
                  sources=(SOURCE,), coverage=Coverage(("GB",), ("data_engineer",)))
    values.update(changes)
    return PublicSnapshot(**values)


def with_card(index, count=24, **changes):
    cards = list(support.make_cards(count))
    cards[index] = replace(cards[index], **changes)
    return tuple(cards)


def retarget(cards, source, host):
    return tuple(replace(card, source=source, source_url=f"https://{host}/listing/{card.row_id}",
                         posting_key=f"{source}:{card.country}:{card.posting_key.rsplit(':', 1)[1]}")
                 for card in cards)


def renumbered(options):
    counters, out = {}, []
    for option in options:
        out.append(replace(option, sort_order=counters.setdefault(option.facet, 0)))
        counters[option.facet] += 1
    return tuple(out)


def swap(options, facet, value, **changes):
    return tuple(replace(option, **changes) if (option.facet, option.value) == (facet, value)
                 else option for option in options)


def expected_job(card):
    job = {"row_id": card.row_id, "posting_key": card.posting_key, "title": card.title,
           "company": card.company, "country": card.country, "role_id": card.role_id,
           "published_at": iso(card.published_at_us), "skill_ids": list(card.skill_ids),
           "source": card.source, "source_url": card.source_url}
    job.update({name: getattr(card, name) for name in ("location", "mode")
                if getattr(card, name) is not None})
    return job


def expected_documents(model):
    """The four v1 files rendered straight from the contract, independently of the exporter."""
    sid = model.snapshot_id
    version = {"schema_version": 1, "snapshot_id": sid}
    jobs = encode({**version, "jobs": [expected_job(card) for card in
                                       sorted(model.jobs, key=lambda card: card.row_id)]})
    facets = encode({**version, "facets": {
        facet: [{"id": option.value, "label": option.label, "rows": list(option.row_ids)}
                for option in sorted(model.facets, key=lambda option: option.sort_order)
                if option.facet == facet] for facet in FACETS}})
    manifest = {**version, "published_at": iso(model.published_at_us),
                "sources": {entry.source_id: {
                    "public_index": True, "label": entry.label, "site_url": entry.site_url,
                    "link_origins": list(entry.link_origins)} for entry in model.sources},
                "files": {name: {"url": f"/data/v/{sid}/{name}.json", **digest(data)}
                          for name, data in (("jobs", jobs), ("facets", facets))}}
    if model.coverage is not None:
        manifest["coverage"] = {"countries": list(model.coverage.countries),
                                "roles": list(model.coverage.roles)}
    pointer = {**version, "manifest_url": f"/data/v/{sid}/manifest.json",
               "published_at": iso(model.published_at_us), "expires_at": iso(model.expires_at_us)}
    return {f"/data/v/{sid}/jobs.json": jobs, f"/data/v/{sid}/facets.json": facets,
            f"/data/v/{sid}/manifest.json": encode(manifest), POINTER: encode(pointer)}


def stored(bundle):
    return {artifact.path: artifact.data for artifact in (*bundle.immutable, bundle.pointer)}


def fetcher(files):
    def fetch(path):
        if path not in files:
            raise ObjectNotFound(path)
        return files[path]
    return fetch


def edit(files, path, change):
    document = json.loads(files[path])
    change(document)
    files[path] = encode(document)


def reseal(files, sid=SID):
    """Make the manifest describe the stored data files again, so only the edited rule can fail."""
    def change(manifest):
        for name in ("jobs", "facets"):
            manifest["files"][name].update(digest(files[f"/data/v/{sid}/{name}.json"]))
    edit(files, f"/data/v/{sid}/manifest.json", change)


def definition(path):
    return "pointer" if path == POINTER else path.rsplit("/", 1)[1][:-len(".json")]


def keys_of(document):
    if isinstance(document, dict):
        for name, value in document.items():
            yield name
            yield from keys_of(value)
    elif isinstance(document, list):
        for value in document:
            yield from keys_of(value)


def schema_properties(node):
    names = set()
    if isinstance(node, dict):
        names |= set(node.get("properties", {}))
        for value in node.values():
            names |= schema_properties(value)
    elif isinstance(node, list):
        for value in node:
            names |= schema_properties(value)
    return names


def models():
    bare = tuple(replace(card, location=None, mode=None, skill_ids=())
                 for card in support.make_cards(5))
    return {"full": snapshot(), "empty": snapshot((), ()), "no optional field": snapshot(bare),
            "no coverage": snapshot(coverage=None), "two sources": snapshot(sources=(SOURCE, MOCK))}


def child_digests():
    """Printed by the child interpreters of the hash seed test."""
    return json.dumps(ex.JsonSnapshotExporter().export(snapshot()).digests(), sort_keys=True)


class ExporterCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.exporter = ex.JsonSnapshotExporter()
        cls.bundle = cls.exporter.export(snapshot())

    def files(self):
        return stored(self.bundle)

    def verify(self, files, **options):
        return self.exporter.verify(files[POINTER], fetcher(files), **options)

    def refused(self, action, needle=None, kind=ContractViolation):
        with self.assertRaises(kind) as caught:
            action()
        self.assertIs(type(caught.exception), kind)
        if needle is not None:
            self.assertTrue(any(needle in reason for reason in caught.exception.reasons),
                            caught.exception.reasons)
        return caught.exception

    def refuses_export(self, model, needle=None, kind=ContractViolation):
        return self.refused(lambda: self.exporter.export(model), needle, kind)

    def tampered(self, path, change):
        files = self.files()
        edit(files, path, change)
        if path in (JOBS, FACETS_PATH):
            reseal(files)
        return files

    def refuses_stored(self, path, change, needle=None, kind=ContractViolation):
        files = self.tampered(path, change)
        return self.refused(lambda: self.verify(files), needle, kind)


class ContractAndAllowlist(ExporterCase):
    def test_SNAP_01_every_exported_file_passes_the_contract_schema(self):
        schema = ContractSchema.load()
        for name, model in models().items():
            files = stored(self.exporter.export(model))
            self.assertEqual(set(files), {POINTER, MANIFEST, JOBS, FACETS_PATH})
            for path, data in files.items():
                with self.subTest(model=name, path=path):
                    self.assertEqual(schema.validate(definition(path), json.loads(data)), [])

    def test_SNAP_01_allowlists_equal_the_schema_property_sets(self):
        definitions = SCHEMA["definitions"]
        for fields, name in ((ex.POINTER_FIELDS, "pointer"), (ex.MANIFEST_FIELDS, "manifest"),
                             (ex.SOURCE_FIELDS, "source"), (ex.FILE_FIELDS, "file"),
                             (ex.JOB_FIELDS, "job"), (ex.FACET_OPTION_FIELDS, "facetOption")):
            with self.subTest(definition=name):
                self.assertEqual(set(fields), set(definitions[name]["properties"]))
                self.assertEqual(len(set(fields)), len(fields))
        job = definitions["job"]
        self.assertEqual(set(ex.JOB_OPTIONAL_FIELDS), set(job["properties"]) - set(job["required"]))
        self.assertEqual(set(FACETS), set(definitions["facets"]["properties"]["facets"]["properties"]))

    def test_SNAP_01_exported_keys_stay_inside_the_allowlist(self):
        allowed = schema_properties(SCHEMA)
        for name, model in models().items():
            for path, data in stored(self.exporter.export(model)).items():
                with self.subTest(model=name, path=path):
                    extra = set(keys_of(json.loads(data))) - allowed
                    self.assertLessEqual(extra, {entry.source_id for entry in model.sources})

    def test_SNAP_02_blocked_sources_are_refused_on_export_in_any_letter_case(self):
        self.assertEqual(ex.CONTRACT_BLOCKED_SOURCES, frozenset({"adzuna", "remotive"}))
        cards = support.make_cards(3)
        for source in ("adzuna", "ADZUNA", "Adzuna", "aDzUnA", "remotive", "REMOTIVE", "Remotive",
                       "rEmOtIvE"):
            entry = SourceEntry(source, "Blocked Source", "https://example.invalid",
                                ("https://example.invalid",))
            moved = retarget(cards, source, "example.invalid")
            with self.subTest(source=source, listings=0):
                self.refuses_export(snapshot((), (), sources=(entry,)), "sources")
            with self.subTest(source=source, listings=3):
                self.refuses_export(snapshot(moved, sources=(entry,)), "sources")
            with self.subTest(source=source, beside="approved"):
                self.refuses_export(snapshot(cards, sources=(SOURCE, entry)), "sources")
        allowed = replace(MOCK, source_id="mocksource")
        bundle = self.exporter.export(snapshot(retarget(cards, "mocksource", "example.invalid"),
                                               sources=(allowed,)))
        self.assertEqual(list(json.loads(bundle.manifest.data)["sources"]), ["mocksource"])

    def test_SNAP_02_blocked_sources_are_refused_in_stored_bytes(self):
        empty = stored(self.exporter.export(snapshot((), ())))
        self.assertEqual(self.verify(dict(empty)).record_count, 0)
        for source in ("adzuna", "ADZUNA", "Adzuna", "remotive", "REMOTIVE", "rEmOtIvE"):
            files = dict(empty)
            edit(files, MANIFEST, lambda manifest: manifest["sources"].update(
                {source: manifest["sources"].pop("test_publisher")}))
            with self.subTest(source=source):
                self.refused(lambda: self.verify(files))

    def test_SNAP_03_no_forbidden_field_in_any_exported_file(self):
        for name, model in models().items():
            for path, data in stored(self.exporter.export(model)).items():
                with self.subTest(model=name, path=path):
                    document = json.loads(data)
                    self.assertEqual([key for key in keys_of(document) if LEAK.search(key)], [])
                    self.assertEqual(ex.forbidden_keys(document), [])
                    for word in (b"sort_order", b"translation_key", b"evidence", b"salary",
                                 b"inventory", b"aaaaaaaa-aaaa", b"11111111-1111"):
                        self.assertNotIn(word, data)

    def test_SNAP_03_forbidden_keys_names_every_forbidden_field(self):
        for name in FORBIDDEN:
            with self.subTest(name=name):
                self.assertEqual(ex.forbidden_keys({name: 1}), [f"$.{name}"])
                self.assertEqual(ex.forbidden_keys({"jobs": [{"title": "x", name: None}]}),
                                 [f"$.jobs[0].{name}"])

    def test_SNAP_03_forbidden_keys_recurses_and_reports_sorted_unique_paths(self):
        document = {"run_id": "r", "jobs": [
            {"title": "salary description run_id", "ok": [[{"business_hash": 1}]]},
            {"nested": {"Description": "y", "deeper": {"salary_max": 2, "rows": [1, 2]}}}],
            "facets": {"skill": [{"id": "token", "label": "secret", "posting_count": 3}]}}
        found = ex.forbidden_keys(document)
        self.assertEqual(found, sorted({
            "$.run_id", "$.jobs[0].ok[0][0].business_hash", "$.jobs[1].nested.Description",
            "$.jobs[1].nested.deeper.salary_max", "$.facets.skill[0].posting_count"}))
        self.assertEqual(ex.forbidden_keys({"title": "description", "rows": ["salary", "token"]}), [])
        self.assertEqual(ex.forbidden_keys([]), [])

    def test_SNAP_03_no_contract_field_is_forbidden(self):
        fields = schema_properties(SCHEMA) | set(
            ex.POINTER_FIELDS + ex.MANIFEST_FIELDS + ex.SOURCE_FIELDS + ex.FILE_FIELDS
            + ex.JOB_FIELDS + ex.FACET_OPTION_FIELDS + FACETS)
        self.assertGreaterEqual(fields, {"sha256", "bytes", "rows", "label", "posting_key",
                                         "public_index", "coverage", "skill_ids"})
        for name in sorted(fields):
            with self.subTest(name=name):
                self.assertEqual(ex.forbidden_keys({name: {name: [{name: 1}]}}), [])

    def test_SNAP_03_source_id_is_data_not_a_field_name(self):
        cards = support.make_cards(3)
        for source in ("salary_board", "metrics_hub", "token_jobs"):
            entry = SourceEntry(source, "Fixture Board", "https://example.invalid",
                                ("https://example.invalid",))
            with self.subTest(source=source):
                bundle = self.exporter.export(snapshot(
                    retarget(cards, source, "example.invalid"), sources=(entry,)))
                files = stored(bundle)
                self.assertEqual(list(json.loads(files[MANIFEST])["sources"]), [source])
                self.assertEqual(self.verify(files).sources, (entry,))
                edit(files, MANIFEST, lambda manifest: manifest["sources"][source].update(
                    {"salary_board": 1}))
                self.refused(lambda: self.verify(files))
        self.refuses_stored(JOBS, lambda document: document["jobs"][0].update({"salary_board": 1}))

    def test_SNAP_03_injected_field_in_any_stored_document_is_refused(self):
        self.assertEqual(self.verify(self.files()).record_count, 24)
        places = {
            "pointer": (POINTER, lambda d: d), "manifest": (MANIFEST, lambda d: d),
            "manifest source": (MANIFEST, lambda d: d["sources"]["test_publisher"]),
            "manifest files": (MANIFEST, lambda d: d["files"]),
            "manifest file": (MANIFEST, lambda d: d["files"]["facets"]),
            "manifest coverage": (MANIFEST, lambda d: d["coverage"]),
            "jobs": (JOBS, lambda d: d), "job": (JOBS, lambda d: d["jobs"][7]),
            "facets": (FACETS_PATH, lambda d: d), "facet groups": (FACETS_PATH, lambda d: d["facets"]),
            "facet option": (FACETS_PATH, lambda d: d["facets"]["skill"][0])}
        for place, (path, select) in places.items():
            for name, value in (("extra", 1), ("description", "text"), ("salary_min", 1),
                                ("seniority_level", "senior"), ("business_hash", "0" * 64),
                                ("run_id", support.RUN_A), ("aggregates", {"posting_count": 2}),
                                ("metrics", [])):
                with self.subTest(place=place, name=name):
                    self.refuses_stored(path, lambda d: select(d).update({name: value}))

    def test_refusals_never_echo_row_content(self):
        cases = {"title": with_card(0, title=" Confidential-Title-Text"),
                 "link": with_card(0, source_url="https://publisher.example/x?token=Confidential-Token"),
                 "company": with_card(0, company="Confidential-Company\n")}
        for name, cards in cases.items():
            with self.subTest(field=name):
                error = self.refuses_export(snapshot(cards))
                self.assertNotIn("Confidential", str(error) + " ".join(error.reasons))


class Determinism(ExporterCase):
    def test_SNAP_04_identical_rebuild_is_byte_identical(self):
        first = ex.JsonSnapshotExporter().export(snapshot())
        second = ex.JsonSnapshotExporter().export(snapshot())
        self.assertIsNot(first, second)
        self.assertEqual(stored(first), stored(second))
        self.assertEqual(first.digests(), second.digests())
        for one, two in zip(first.data, second.data):
            self.assertEqual((one.data, len(one.data), one.sha256), (two.data, len(two.data), two.sha256))
        self.assertEqual(json.loads(first.manifest.data)["files"], json.loads(second.manifest.data)["files"])

    def test_SNAP_04_bytes_are_the_canonical_rendering_of_the_contract(self):
        for name, model in models().items():
            with self.subTest(model=name):
                self.assertEqual(stored(self.exporter.export(model)), expected_documents(model))

    def test_SNAP_04_utf8_without_escapes_bom_or_trailing_newline(self):
        title = "Zürich – 東京 Engineer " + ASTRAL
        bundle = self.exporter.export(snapshot(with_card(0, title=title)))
        self.assertIn(title.encode("utf-8"), bundle.data[0].data)
        for artifact in (*bundle.immutable, bundle.pointer):
            with self.subTest(path=artifact.path):
                self.assertIs(type(artifact.data), bytes)
                self.assertTrue(artifact.data.startswith(b"{") and artifact.data.endswith(b"}"))
                self.assertNotIn(b"\\u", artifact.data)
                self.assertNotRegex(artifact.data, rb"[\r\n\t]")
                artifact.data.decode("utf-8")

    def test_SNAP_04_input_order_does_not_change_the_bytes(self):
        cards, facets = support.make_cards(), support.make_facets(support.make_cards())
        base = stored(self.exporter.export(snapshot(cards, facets, sources=(SOURCE, MOCK))))
        shuffled = snapshot(cards[::-1], facets[::-1], sources=(MOCK, SOURCE))
        self.assertEqual(stored(self.exporter.export(shuffled)), base)
        interleaved = snapshot(cards[1::2] + cards[::2], facets[1::2] + facets[::2],
                               sources=(SOURCE, MOCK))
        self.assertEqual(stored(self.exporter.export(interleaved)), base)

    def test_SNAP_04_digests_do_not_depend_on_the_hash_seed(self):
        code = "from tests.publishing.test_exporter import child_digests; print(child_digests())"
        for seed in ("0", "4242"):
            with self.subTest(seed=seed):
                child = subprocess.run([sys.executable, "-B", "-c", code], cwd=REPO, timeout=300,
                                       capture_output=True, text=True,
                                       env={**os.environ, "PYTHONHASHSEED": seed})
                self.assertEqual(child.returncode, 0, child.stderr)
                self.assertEqual(json.loads(child.stdout), self.bundle.digests())

    def test_SNAP_04_row_ids_are_contiguous_from_zero_in_file_order(self):
        jobs = json.loads(self.bundle.data[0].data)["jobs"]
        self.assertEqual(jobs[0]["row_id"], 0)
        self.assertEqual([job["row_id"] for job in jobs], list(range(24)))
        by_key = {card.posting_key: card.row_id for card in support.make_cards()}
        self.assertEqual({job["posting_key"]: job["row_id"] for job in jobs}, by_key)
        order = [(-datetime.fromisoformat(job["published_at"].replace("Z", "+00:00")).timestamp(),
                  job["posting_key"].encode("utf-16-be")) for job in jobs]
        self.assertEqual(order, sorted(order))

    def test_SNAP_04_exporter_never_renumbers_row_ids(self):
        cards = support.make_cards(4)
        self.assertEqual(self.exporter.export(snapshot(cards)).record_count, 4)
        for name, ids in {"gap": (0, 1, 3, 4), "gap at the start": (1, 2, 3, 4),
                          "duplicate": (0, 1, 1, 2), "duplicate zero": (0, 0, 1, 2),
                          "negative": (-1, 0, 1, 2), "stride": (0, 2, 4, 6)}.items():
            moved = tuple(replace(card, row_id=row) for card, row in zip(cards, ids))
            for order in (moved, moved[::-1]):
                with self.subTest(case=name, reversed=order is not moved):
                    self.refuses_export(snapshot(order, derive_facets(order)), "row_id")

    def test_SNAP_04_rows_out_of_published_at_desc_posting_key_asc_order_are_refused(self):
        base = support.make_cards(3)

        def rows(*specs):
            cards = tuple(replace(card, row_id=row, published_at_us=CUTOFF - late * 1000,
                                  posting_key=f"test_publisher:GB:{key}")
                          for card, (row, late, key) in zip(base, specs))
            return snapshot(cards)

        good = {"newest first": ((0, 0, "c"), (1, 1, "b"), (2, 2, "a")),
                "key breaks the tie": ((0, 0, "a"), (1, 0, "b"), (2, 5, "0")),
                "prefix sorts first": ((0, 0, "a"), (1, 0, "aa"), (2, 0, "b"))}
        bad = {"oldest first": ((2, 0, "c"), (1, 1, "b"), (0, 2, "a")),
               "older row before newer": ((1, 0, "c"), (0, 1, "b"), (2, 2, "a")),
               "tie in descending key order": ((1, 0, "a"), (0, 0, "b"), (2, 5, "0")),
               "longer key before its prefix": ((1, 0, "a"), (0, 0, "aa"), (2, 0, "b")),
               "key order beats time": ((0, 1, "a"), (1, 0, "b"), (2, 2, "c"))}
        for name, specs in good.items():
            with self.subTest(accepted=name):
                self.assertEqual(self.exporter.export(rows(*specs)).record_count, 3)
        for name, specs in bad.items():
            with self.subTest(refused=name):
                self.refuses_export(rows(*specs))

    def test_SNAP_04_posting_key_tie_break_is_utf16_code_unit_order(self):
        wave, face = "test_publisher:GB:\uff5e", "test_publisher:GB:" + ASTRAL
        self.assertLess(wave, face)  # code point order
        self.assertLess(face.encode("utf-16-be"), wave.encode("utf-16-be"))  # code unit order
        base = support.make_cards(2)

        def pair(first, second):
            return snapshot(tuple(replace(card, posting_key=key, published_at_us=CUTOFF)
                                  for card, key in zip(base, (first, second))))

        jobs = json.loads(self.exporter.export(pair(face, wave)).data[0].data)["jobs"]
        self.assertEqual([(job["row_id"], job["posting_key"]) for job in jobs], [(0, face), (1, wave)])
        self.refuses_export(pair(wave, face))
        files = stored(self.exporter.export(pair(face, wave)))

        def exchange(document):
            first, second = document["jobs"]
            first["posting_key"], second["posting_key"] = second["posting_key"], first["posting_key"]

        edit(files, JOBS, exchange)
        reseal(files)
        self.refused(lambda: self.verify(files))

    def test_SNAP_04_skill_ids_keep_the_given_order(self):
        for skills in (("python", "sql"), ("sql", "python")):
            cards = with_card(0, 3, skill_ids=skills)
            jobs = json.loads(self.exporter.export(snapshot(cards)).data[0].data)["jobs"]
            self.assertEqual(jobs[0]["skill_ids"], list(skills))

    def test_model_values_of_the_wrong_type_are_refused_not_coerced(self):
        cards = support.make_cards(3)
        facets = support.make_facets(cards)
        cases = {
            "row_id bool": snapshot((replace(cards[0], row_id=False), *cards[1:]), facets),
            "row_id text": snapshot((replace(cards[0], row_id="0"),), support.make_facets(cards[:1])),
            "title None": snapshot(with_card(0, 3, title=None)),
            "title number": snapshot(with_card(0, 3, title=7)),
            "company bytes": snapshot(with_card(0, 3, company=b"Fixture Company")),
            "location empty": snapshot(with_card(0, 3, location="")),
            "mode empty": snapshot(with_card(0, 3, mode=""), facets),
            "source_url None": snapshot(with_card(0, 3, source_url=None)),
            "published_at float": snapshot(with_card(0, 3, published_at_us=float(cards[0].published_at_us))),
            "published_at bool": snapshot(with_card(0, 3, published_at_us=True)),
            "published_at text": snapshot(with_card(0, 3, published_at_us=iso(CUTOFF))),
            "published_at datetime": snapshot(with_card(0, 3, published_at_us=support.CUTOFF)),
            "skill id number": snapshot(with_card(0, 3, skill_ids=(1,)), facets),
            "facet rows bool": snapshot(cards[:1], swap(support.make_facets(cards[:1]), "role",
                                                        "data_engineer", row_ids=(False,))),
            "sort_order text": snapshot(cards, swap(facets, "role", "data_engineer", sort_order="0")),
            "link_origins text": snapshot(cards, sources=(
                replace(SOURCE, link_origins="https://publisher.example"),)),
            "coverage countries text": snapshot(cards, coverage=Coverage("GB", ("data_engineer",))),
            "snapshot published_at float": snapshot(cards, published_at_us=float(PUBLISHED)),
            "snapshot expires_at float": snapshot(cards, expires_at_us=float(EXPIRES)),
            "snapshot_id None": snapshot(cards, snapshot_id=None),
        }
        self.assertEqual(self.exporter.export(snapshot(cards, facets)).record_count, 3)
        for name, model in cases.items():
            with self.subTest(case=name):
                self.refuses_export(model)

    def test_model_values_that_cannot_be_ordered_are_refused_as_contract_violations(self):
        cards = support.make_cards(3)
        facets = support.make_facets(cards)
        cases = {
            "row_id None": snapshot((replace(cards[0], row_id=None), *cards[1:]), facets),
            "row_id text among numbers": snapshot((replace(cards[0], row_id="0"), *cards[1:]), facets),
            "skill_ids None": snapshot(with_card(0, 3, skill_ids=None), facets),
            "facet rows None": snapshot(cards, swap(facets, "role", "data_engineer", row_ids=None)),
            "sort_order None": snapshot(cards, swap(facets, "skill", "sql", sort_order=None)),
            "link_origins None": snapshot(cards, sources=(replace(SOURCE, link_origins=None),)),
        }
        for name, model in cases.items():
            with self.subTest(case=name):
                self.refuses_export(model)

    def test_text_given_for_a_tuple_field_is_not_split_into_characters(self):
        control = snapshot((), (), coverage=Coverage(("GB",), ("a", "b")))
        self.assertEqual(self.exporter.export(control).record_count, 0)
        with self.subTest(field="coverage.roles"):
            self.refuses_export(snapshot((), (), coverage=Coverage(("GB",), "ab")))
        cards = with_card(0, 3, skill_ids="sql")
        split = derive_facets(cards, {"s": "S", "q": "Q", "l": "L", "sql": "SQL", "python": "Python",
                                      "remote": "Remote", "hybrid": "Hybrid", "onsite": "On-site",
                                      "GB": "United Kingdom", "data_engineer": "Data Engineer"}.get)
        self.assertEqual({option.value for option in split if option.facet == "skill"},
                         {"s", "q", "l", "sql", "python"})
        with self.subTest(field="skill_ids"):
            self.refuses_export(snapshot(cards, split))

    def test_sources_are_unique_and_cover_every_listing(self):
        cards = support.make_cards(3)
        self.refuses_export(snapshot(cards, sources=(SOURCE, replace(SOURCE, label="Other Label"))), "sources")
        self.refuses_export(snapshot(cards, sources=(SOURCE, SOURCE)), "sources")
        self.refuses_export(snapshot(cards, sources=(MOCK,)), "source")
        self.refuses_export(snapshot(cards, sources=()), "source")
        self.assertEqual(self.exporter.export(snapshot(cards, sources=(MOCK, SOURCE))).record_count, 3)

    def test_concurrent_exports_on_one_exporter_are_byte_identical(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: stored(self.exporter.export(snapshot())), range(16)))
        self.assertEqual(len(results), 16)
        for files in results:
            self.assertEqual(files, self.files())

    def test_invalid_snapshot_ids_are_refused(self):
        for name in ("", "has space", "a" * 65, "-leading", "../../escape", "a/b", "ünïcode",
                     "gold_" + "1" * 32 + "\n"):
            with self.subTest(snapshot_id=name):
                self.refuses_export(snapshot((), (), snapshot_id=name))
        for name in ("a", "a" * 64, "gold_0", "A-b_9"):
            with self.subTest(accepted=name):
                bundle = self.exporter.export(snapshot((), (), snapshot_id=name))
                self.assertEqual(bundle.manifest.path, f"/data/v/{name}/manifest.json")


class LinksAndTimestamps(ExporterCase):
    def linked(self, url, **source):
        return snapshot(with_card(0, 3, source_url=url), sources=(replace(SOURCE, **source),))

    def test_SNAP_05_unsafe_source_urls_are_refused(self):
        bad = {
            "http": "http://publisher.example/listing/1",
            "userinfo": "https://user:pass@publisher.example/listing/1",
            "user name": "https://user@publisher.example/listing/1",
            "unapproved origin": "https://evil.example/listing/1",
            "lookalike suffix": "https://publisher.example.evil.example/listing/1",
            "subdomain": "https://www.publisher.example/listing/1",
            "other port": "https://publisher.example:8443/listing/1",
            "scheme relative": "//publisher.example/listing/1",
            "script": "javascript:alert(1)",
            "backslash authority": "https://evil.example\\@publisher.example/listing/1",
            "inner space": "https://publisher.example/listing 1",
            "untrimmed": " https://publisher.example/listing/1",
            "2049 units": "https://publisher.example/" + "a" * (2049 - 26),
            "empty": "",
        }
        for name, url in bad.items():
            with self.subTest(case=name):
                self.refuses_export(self.linked(url), "source_url")

    def test_SNAP_05_private_query_and_hash_parameters_are_refused(self):
        for name in PRIVATE_NAMES:
            for url in (f"https://publisher.example/listing/1?tracking=approved&{name}=x",
                        f"https://publisher.example/listing/1?{name}",
                        f"https://publisher.example/listing/1#{name}=x",
                        f"https://publisher.example/listing/1?tracking=approved#?{name}=x",
                        f"https://publisher.example/listing/1?tracking=approved#a=1&{name}=x"):
                with self.subTest(url=url):
                    self.refuses_export(self.linked(url), "source_url")

    def test_SNAP_05_unsafe_urls_are_refused_in_stored_bytes(self):
        for url in ("http://publisher.example/listing/1", "https://user@publisher.example/listing/1",
                    "https://evil.example/listing/1", "https://publisher.example/listing/1?api_key=x",
                    "https://publisher.example/listing/1#token=x", "HTTPS://publisher.example/listing/1"):
            with self.subTest(url=url):
                self.refuses_stored(JOBS, lambda d: d["jobs"][0].update(source_url=url), "source_url")

    def test_SNAP_05_approved_links_are_preserved_byte_for_byte(self):
        good = ("https://publisher.example/listing/1?tracking=approved",
                "https://publisher.example/Listing/1?tracking=approved&utm_source=job%20lens&ref=a+b%2f#apply",
                "https://publisher.example:443/listing/1?tracking=approved",
                "https://publisher.example/@handle/listing;v=1?application=7&keyword=data",
                "https://publisher.example",
                "https://publisher.example/" + "a" * (2048 - 26))
        for url in good:
            with self.subTest(url=url[:80]):
                bundle = self.exporter.export(self.linked(url))
                self.assertEqual(json.loads(bundle.data[0].data)["jobs"][0]["source_url"], url)
                self.assertIn(b'"source_url":"' + url.encode("ascii") + b'"', bundle.data[0].data)
        for card, job in zip(support.make_cards(), json.loads(self.bundle.data[0].data)["jobs"]):
            self.assertEqual(job["source_url"], card.source_url)
            self.assertTrue(job["source_url"].endswith("?tracking=approved"))

    def test_SNAP_05_links_must_be_on_one_of_the_source_link_origins(self):
        origins = ("https://publisher.example", "https://jobs.publisher.example:8443")
        for url in ("https://publisher.example/listing/1", "https://jobs.publisher.example:8443/x"):
            with self.subTest(accepted=url):
                self.assertEqual(self.exporter.export(self.linked(url, link_origins=origins)).record_count, 3)
        for url in ("https://jobs.publisher.example/x", "https://jobs.publisher.example:443/x",
                    "https://publisher.example:8443/x", "https://example.invalid/x"):
            with self.subTest(refused=url):
                self.refuses_export(self.linked(url, link_origins=origins), "source_url")
        other = snapshot(with_card(0, 3, source_url="https://example.invalid/x"), sources=(SOURCE, MOCK))
        self.refuses_export(other, "source_url")

    def test_SNAP_05_source_site_url_follows_the_same_rules(self):
        for url in ("http://publisher.example", "https://user@publisher.example",
                    "https://publisher.example/?token=x", "https://publisher.example/#secret=x",
                    "https://publisher.example/a b", ""):
            with self.subTest(refused=url):
                self.refuses_export(self.linked("https://publisher.example/x", site_url=url), "site_url")
        for url in ("https://about.publisher.example/company?ref=joblens", "https://publisher.example/"):
            with self.subTest(accepted=url):
                bundle = self.exporter.export(self.linked("https://publisher.example/x", site_url=url))
                self.assertEqual(json.loads(bundle.manifest.data)["sources"]["test_publisher"]["site_url"], url)

    def test_SNAP_06_every_timestamp_has_millisecond_utc_form(self):
        whole = (datetime(2026, 3, 1, 3, tzinfo=timezone.utc) - EPOCH) // timedelta(microseconds=1)
        for name, model in {"fraction": snapshot(), "whole second": snapshot(
                published_at_us=whole, expires_at_us=whole + 3600 * 1_000_000)}.items():
            files = {path: json.loads(data) for path, data in stored(self.exporter.export(model)).items()}
            stamps = [files[POINTER]["published_at"], files[POINTER]["expires_at"],
                      files[MANIFEST]["published_at"], *(job["published_at"] for job in files[JOBS]["jobs"])]
            with self.subTest(model=name):
                self.assertEqual(len(stamps), 27)
                for stamp in stamps:
                    self.assertRegex(stamp, STAMP)
                    self.assertTrue(STAMP.fullmatch(stamp), stamp)
        pointer = json.loads(self.bundle.pointer.data)
        self.assertEqual((pointer["published_at"], pointer["expires_at"]),
                         ("2026-03-01T03:00:00.250Z", "2026-03-03T03:00:00.250Z"))
        files = stored(self.exporter.export(snapshot(published_at_us=whole, expires_at_us=whole + 1000)))
        self.assertEqual(json.loads(files[POINTER])["published_at"], "2026-03-01T03:00:00.000Z")
        self.assertEqual(json.loads(files[POINTER])["expires_at"], "2026-03-01T03:00:00.001Z")
        newest = json.loads(files[JOBS])["jobs"][0]["published_at"]
        self.assertEqual(newest, "2026-03-01T00:00:00.000Z")

    def test_SNAP_06_microsecond_precision_is_refused_never_rounded(self):
        at = support.make_cards(3)[0].published_at_us
        self.assertEqual(at % 1000, 0)
        for extra in (1, 499, 500, 999, -1):
            with self.subTest(field="job", extra=extra):
                self.refuses_export(snapshot(with_card(0, 3, published_at_us=at + extra)))
            with self.subTest(field="snapshot published_at", extra=extra):
                self.refuses_export(snapshot(published_at_us=PUBLISHED + extra))
            with self.subTest(field="snapshot expires_at", extra=extra):
                self.refuses_export(snapshot(expires_at_us=EXPIRES + extra))
            with self.subTest(field="pointer_bytes", extra=extra):
                self.refused(lambda: self.exporter.pointer_bytes(SID, PUBLISHED + extra, EXPIRES))
                self.refused(lambda: self.exporter.pointer_bytes(SID, PUBLISHED, EXPIRES + extra))
        self.assertEqual(self.exporter.export(snapshot(with_card(0, 3, published_at_us=at + 1000))).record_count, 3)

    def test_SNAP_06_job_published_after_the_snapshot_is_refused(self):
        for at in (PUBLISHED, PUBLISHED - 1000):
            with self.subTest(accepted=at - PUBLISHED):
                bundle = self.exporter.export(snapshot(with_card(0, published_at_us=at)))
                self.assertEqual(json.loads(bundle.data[0].data)["jobs"][0]["published_at"], iso(at))
        for at in (PUBLISHED + 1000, PUBLISHED + 86_400_000_000, EXPIRES):
            with self.subTest(refused=at - PUBLISHED):
                self.refuses_export(snapshot(with_card(0, published_at_us=at)), "published_at")
        self.refuses_stored(JOBS, lambda d: d["jobs"][0].update(published_at=iso(PUBLISHED + 1000)),
                            "published_at")
        self.assertEqual(self.verify(self.tampered(
            JOBS, lambda d: d["jobs"][0].update(published_at=iso(PUBLISHED)))).record_count, 24)

    def test_SNAP_06_expiry_must_be_after_publication(self):
        for expires in (PUBLISHED, PUBLISHED - 1000, 0):
            with self.subTest(expires=expires):
                self.refuses_export(snapshot(expires_at_us=expires), "expires_at")
        year_10000 = 253_402_300_800 * 1_000_000
        self.refuses_export(snapshot(expires_at_us=year_10000))
        last = self.exporter.export(snapshot(expires_at_us=year_10000 - 1000))
        self.assertEqual(json.loads(last.pointer.data)["expires_at"], "9999-12-31T23:59:59.999Z")
        self.assertEqual(self.exporter.export(snapshot(expires_at_us=PUBLISHED + 1000)).record_count, 24)

    def test_SNAP_06_stored_timestamps_in_any_other_form_are_refused(self):
        bad = ("2026-03-01T00:00:00.000000Z", "2026-03-01T00:00:00.000+00:00", "2026-03-01T00:00:00.000z",
               "2026-03-01 00:00:00.000Z", "2026-02-30T00:00:00.000Z", "2026-03-01T24:00:00.000Z",
               "2026-03-01T00:00:60.000Z", "2026-03-01T00:00:00.000Z\n", "２０２６-03-01T00:00:00.000Z",
               "2026-03-01T00:00:00.0Z", "2026-03-01", "", "0000-01-01T00:00:00.000Z")
        for stamp in bad:
            with self.subTest(place="job", stamp=stamp):
                self.refuses_stored(JOBS, lambda d: d["jobs"][-1].update(published_at=stamp), "published_at")
            with self.subTest(place="pointer expiry", stamp=stamp):
                self.refuses_stored(POINTER, lambda d: d.update(expires_at=stamp))
        for stamp in (None, 1772323200000, 1772323200.25):
            with self.subTest(place="job", value=stamp):
                files = self.files()
                files[JOBS] = files[JOBS].replace(
                    b'"published_at":"' + json.loads(files[JOBS])["jobs"][-1]["published_at"].encode() + b'"',
                    b'"published_at":' + json.dumps(stamp).encode())
                self.assertNotEqual(files[JOBS], self.bundle.data[0].data)
                reseal(files)
                self.refused(lambda: self.verify(files))

    def test_SNAP_06_both_contract_timestamp_forms_are_read(self):
        # The v1 schema and the browser reader accept whole seconds as well as .sssZ.
        whole = (datetime(2026, 3, 1, 3, tzinfo=timezone.utc) - EPOCH) // timedelta(microseconds=1)
        for short in ((POINTER,), (MANIFEST,), (POINTER, MANIFEST)):
            with self.subTest(whole_seconds_in=short):
                files = stored(self.exporter.export(snapshot(
                    published_at_us=whole, expires_at_us=whole + 3600 * 1_000_000)))
                for path in short:
                    edit(files, path, lambda d: d.update(
                        {k: v.replace(".000Z", "Z") for k, v in d.items() if k.endswith("_at")}))
                verified = self.verify(files)
                self.assertEqual((verified.published_at_us, verified.expires_at_us),
                                 (whole, whole + 3600 * 1_000_000))
        jobs = self.tampered(JOBS, lambda d: d["jobs"][-1].update(published_at="2026-02-28T19:59:59Z"))
        self.assertEqual(self.verify(jobs).record_count, 24)
        # Still refused: another instant, an offset, microseconds.
        self.refuses_stored(MANIFEST, lambda d: d.update(published_at="2026-03-01T03:00:00Z"), "published_at")
        for bad in ("2026-03-02T03:00:00+00:00", "2026-03-02T03:00:00.000000Z"):
            self.refuses_stored(POINTER, lambda d: d.update(expires_at=bad), "")

    def test_optional_fields_are_omitted_never_null(self):
        cards = support.make_cards()
        jobs = json.loads(self.bundle.data[0].data)["jobs"]
        self.assertTrue(any(card.location is None for card in cards))
        self.assertTrue(any(card.mode is None for card in cards))
        for card, job in zip(cards, jobs):
            for name in ("location", "mode"):
                with self.subTest(row=card.row_id, field=name):
                    self.assertEqual(name in job, getattr(card, name) is not None)
                    self.assertIsNotNone(job.get(name, ""))
            self.assertEqual(job, expected_job(card))
        for artifact in (*self.bundle.immutable, self.bundle.pointer):
            self.assertNotIn(b"null", artifact.data)

    def test_explicit_null_in_stored_bytes_is_refused(self):
        row = next(card.row_id for card in support.make_cards() if card.location and card.mode)
        for name in ("location", "mode"):
            with self.subTest(field=name, value="null"):
                self.refuses_stored(JOBS, lambda d: d["jobs"][row].update({name: None}), name)
        absent = next(card.row_id for card in support.make_cards() if card.location is None)
        self.refuses_stored(JOBS, lambda d: d["jobs"][absent].update(location=None), "location")
        self.assertEqual(self.verify(self.tampered(
            JOBS, lambda d: d["jobs"][row].update(location="Test Leeds"))).record_count, 24)


class FacetsTextCoverage(ExporterCase):
    def setUp(self):
        self.cards = support.make_cards(6)
        self.options = support.make_facets(self.cards)

    def option(self, facet, value):
        return next(option for option in self.options if (option.facet, option.value) == (facet, value))

    def test_all_four_facet_groups_are_always_present(self):
        bare = tuple(replace(card, location=None, mode=None, skill_ids=()) for card in self.cards)
        for name, model in {"empty": snapshot((), ()), "no mode or skill": snapshot(bare)}.items():
            with self.subTest(model=name):
                facets = json.loads(self.exporter.export(model).data[1].data)["facets"]
                self.assertEqual(sorted(facets), sorted(FACETS))
                self.assertEqual((facets["mode"], facets["skill"]), ([], []))
        full = json.loads(self.bundle.data[1].data)
        self.assertEqual(set(full), {"schema_version", "snapshot_id", "facets"})
        self.assertEqual({facet: [option["id"] for option in options] for facet, options in full["facets"].items()},
                         {"role": ["data_engineer"], "country": ["GB"],
                          "mode": ["hybrid", "onsite", "remote"], "skill": ["python", "sql"]})

    def test_empty_snapshot_exports_verifies_and_keeps_the_source_entry(self):
        bundle = self.exporter.export(snapshot((), ()))
        self.assertEqual(bundle.record_count, 0)
        self.assertEqual(bundle.data[0].data, encode({"jobs": [], "schema_version": 1, "snapshot_id": SID}))
        self.assertEqual(json.loads(bundle.data[1].data)["facets"], {facet: [] for facet in FACETS})
        manifest = json.loads(bundle.manifest.data)
        self.assertEqual(manifest["sources"], {"test_publisher": {
            "public_index": True, "label": "Fixture Publisher", "site_url": "https://publisher.example",
            "link_origins": ["https://publisher.example"]}})
        self.assertEqual(manifest["files"]["jobs"], {"url": JOBS, **digest(bundle.data[0].data)})
        verified = self.exporter.verify(bundle.pointer.data, fetcher(stored(bundle)), expected=bundle.digests())
        self.assertEqual((verified.record_count, verified.sources), (0, (SOURCE,)))

    def test_options_follow_sort_order_and_sort_order_is_not_exported(self):
        modes = {"remote": 0, "onsite": 1, "hybrid": 2}
        options = tuple(replace(option, sort_order=modes[option.value]) if option.facet == "mode"
                        else option for option in self.options)
        bundle = self.exporter.export(snapshot(self.cards, options))
        self.assertEqual([option["id"] for option in json.loads(bundle.data[1].data)["facets"]["mode"]],
                         ["remote", "onsite", "hybrid"])
        self.assertNotIn(b"sort_order", bundle.data[1].data)

    def test_facets_must_agree_with_the_listing_rows(self):
        sql, remote = self.option("skill", "sql"), self.option("mode", "remote")
        without = next(card.row_id for card in self.cards if "sql" not in card.skill_ids)
        self.assertGreaterEqual(len(sql.row_ids), 2)
        modes = sum(option.facet == "mode" for option in self.options)
        skills = sum(option.facet == "skill" for option in self.options)
        spark = FacetOption("skill", "apache_spark", "Apache Spark", skills, (0,))
        bad = {
            "missing option": (renumbered(o for o in self.options if o is not remote), "mode"),
            "missing group": (tuple(o for o in self.options if o.facet != "skill"), "skill"),
            "extra row": (swap(self.options, "skill", "sql", row_ids=tuple(sorted((*sql.row_ids, without)))), "rows"),
            "missing row": (swap(self.options, "skill", "sql", row_ids=sql.row_ids[:-1]), "rows"),
            "unsorted rows": (swap(self.options, "skill", "sql", row_ids=sql.row_ids[::-1]), "rows"),
            "repeated row": (swap(self.options, "skill", "sql", row_ids=(sql.row_ids[0], *sql.row_ids)), None),
            "row that does not exist": (swap(self.options, "skill", "sql", row_ids=(*sql.row_ids, 99)), "rows"),
            "rows of another option": (swap(self.options, "mode", "remote",
                                            row_ids=self.option("mode", "hybrid").row_ids), "rows"),
            "duplicate option id": ((*self.options, replace(remote, sort_order=modes)), "mode"),
            "option nobody matches": ((*self.options, replace(spark, row_ids=())), "rows"),
            "option with borrowed rows": ((*self.options, spark), "rows"),
            "invalid option id": ((*self.options, FacetOption("skill", "not an id", "Label", skills, (0,))), "skill"),
        }
        self.assertEqual(self.exporter.export(snapshot(self.cards, self.options)).record_count, 6)
        for name, (options, needle) in bad.items():
            with self.subTest(case=name):
                self.refuses_export(snapshot(self.cards, options), needle)
        self.refuses_export(snapshot((), (FacetOption("role", "data_engineer", "Data Engineer", 0, ()),)), "rows")

    def test_sort_order_must_be_contiguous_from_zero_per_facet(self):
        bad = {
            "gap": swap(self.options, "mode", "remote", sort_order=7),
            "duplicate": swap(self.options, "mode", "remote", sort_order=0),
            "starts at one": tuple(replace(o, sort_order=o.sort_order + 1) if o.facet == "skill" else o
                                   for o in self.options),
            "negative": swap(self.options, "role", "data_engineer", sort_order=-1),
        }
        for name, options in bad.items():
            with self.subTest(case=name):
                self.refuses_export(snapshot(self.cards, options))

    def test_unknown_facet_names_are_refused(self):
        for facet in ("seniority", "Role", "skills", "", "salary"):
            with self.subTest(facet=facet):
                extra = FacetOption(facet, "senior", "Senior", 0, (0,))
                self.refuses_export(snapshot(self.cards, (*self.options, extra)))
        self.refuses_stored(FACETS_PATH, lambda d: d["facets"].update(seniority=[]))
        self.refuses_stored(FACETS_PATH, lambda d: d["facets"].pop("mode"))

    def test_facet_and_source_labels_follow_the_text_rule(self):
        for name, label in BAD_TEXT.items():
            with self.subTest(refused=name, place="facet"):
                self.refuses_export(snapshot(self.cards, swap(self.options, "mode", "remote", label=label)), "label")
            with self.subTest(refused=name, place="source"):
                self.refuses_export(snapshot(self.cards, self.options,
                                             sources=(replace(SOURCE, label=label),)), "label")
        for name, label in GOOD_TEXT.items():
            with self.subTest(accepted=name):
                bundle = self.exporter.export(snapshot(
                    self.cards, swap(self.options, "mode", "remote", label=label),
                    sources=(replace(SOURCE, label=label),)))
                modes = json.loads(bundle.data[1].data)["facets"]["mode"]
                rows = list(self.option("mode", "remote").row_ids)
                self.assertIn({"id": "remote", "label": label, "rows": rows}, modes)
                self.assertEqual(json.loads(bundle.manifest.data)["sources"]["test_publisher"]["label"], label)

    def test_every_javascript_trimmable_edge_is_refused(self):
        for code in JS_WHITESPACE:
            for label in (chr(code) + "Remote", "Remote" + chr(code)):
                with self.subTest(code=f"U+{code:04X}", leading=label[0] != "R"):
                    options = swap(self.options, "mode", "remote", label=label)
                    self.refuses_export(snapshot(self.cards, options), "label")
                    self.refuses_export(snapshot(with_card(0, 6, title=label)), "title")

    def test_title_company_and_location_follow_the_text_rule(self):
        for field in ("title", "company", "location"):
            for name, value in BAD_TEXT.items():
                with self.subTest(field=field, refused=name):
                    self.refuses_export(snapshot(with_card(0, 6, **{field: value})), field)
            for name, value in GOOD_TEXT.items():
                with self.subTest(field=field, accepted=name):
                    bundle = self.exporter.export(snapshot(with_card(0, 6, **{field: value})))
                    self.assertEqual(json.loads(bundle.data[0].data)["jobs"][0][field], value)

    def test_coverage_is_emitted_from_the_model(self):
        wide = Coverage(("GB", "NL"), ("data_engineer", "data_analyst"))
        manifest = json.loads(self.exporter.export(snapshot(coverage=wide)).manifest.data)
        self.assertEqual(manifest["coverage"],
                         {"countries": ["GB", "NL"], "roles": ["data_engineer", "data_analyst"]})
        self.assertEqual(json.loads(self.bundle.manifest.data)["coverage"],
                         {"countries": ["GB"], "roles": ["data_engineer"]})
        self.assertNotIn("coverage", json.loads(self.exporter.export(snapshot(coverage=None)).manifest.data))
        empty = self.exporter.export(snapshot((), (), coverage=Coverage((), ())))
        self.assertEqual(json.loads(empty.manifest.data)["coverage"], {"countries": [], "roles": []})

    def test_listing_outside_the_declared_coverage_is_refused(self):
        outside = {"other country": Coverage(("NL",), ("data_engineer",)),
                   "other role": Coverage(("GB",), ("data_analyst",)),
                   "no country": Coverage((), ("data_engineer",)), "no role": Coverage(("GB",), ())}
        for name, coverage in outside.items():
            with self.subTest(case=name):
                self.refuses_export(snapshot(coverage=coverage), "jobs[0]")
        stray = with_card(3, country="NL", posting_key="test_publisher:NL:0099",
                          published_at_us=support.make_cards()[3].published_at_us)
        both = Coverage(("GB", "NL"), ("data_engineer",))
        self.assertEqual(self.exporter.export(snapshot(stray, coverage=both)).record_count, 24)
        self.refuses_export(snapshot(stray), "jobs[3]")
        self.refuses_stored(MANIFEST, lambda d: d["coverage"].update(countries=["NL"]))
        self.refuses_stored(MANIFEST, lambda d: d["coverage"].update(roles=["data_analyst"]))

    def test_malformed_coverage_is_refused(self):
        for name, coverage in {"lowercase": Coverage(("gb",), ("data_engineer",)),
                               "three letters": Coverage(("GBR",), ("data_engineer",)),
                               "duplicate country": Coverage(("GB", "GB"), ("data_engineer",)),
                               "duplicate role": Coverage(("GB",), ("data_engineer", "data_engineer")),
                               "role not an id": Coverage(("GB",), ("data engineer",))}.items():
            with self.subTest(case=name):
                self.refuses_export(snapshot(coverage=coverage))


class PayloadBudget(ExporterCase):
    @staticmethod
    def fat(count, pad=0):
        """Cards of constant shape; pad more ASCII title bytes go to the first cards, 40 each."""
        cards = []
        for index in range(count):
            grow = min(40, pad)
            pad -= grow
            cards.append(JobCard(
                row_id=index, posting_key=f"test_publisher:GB:{index:06d}", title="T" * (200 + grow),
                company="C" * 240, location="L" * 240, country="GB", role_id="data_engineer",
                mode=None, published_at_us=CUTOFF, skill_ids=(), source="test_publisher",
                source_url="https://publisher.example/listing/" + "p" * 1900))
        assert pad == 0
        return tuple(cards)

    @classmethod
    def sized(cls, target):
        def size(cards):
            return len(expected_documents(snapshot(cards, derive_facets(cards)))[JOBS])

        count = target // 2900
        while size(cls.fat(count)) > target:
            count -= 1
        while size(cls.fat(count + 1)) <= target:
            count += 1
        cards = cls.fat(count, target - size(cls.fat(count)))
        assert size(cards) == target
        return cards

    @classmethod
    def whole(cls, target):
        """Cards whose complete four-file snapshot is exactly target bytes."""
        jobs = target - 20_000
        for _ in range(8):
            cards = cls.sized(jobs)
            missing = target - sum(map(len, expected_documents(snapshot(cards, derive_facets(cards))).values()))
            if not missing:
                return cards
            jobs += missing
        raise AssertionError("no exact size found")

    def test_budget_is_2_000_000_bytes_for_the_whole_snapshot(self):
        self.assertEqual(ex.MAX_SNAPSHOT_BYTES, 2_000_000)
        self.assertEqual(ex.MAX_CONTROL_BYTES, 262_144)
        self.assertTrue(issubclass(PayloadBudgetExceeded, ContractViolation))

    def test_data_files_within_the_budget_alone_are_refused_together(self):
        cards = tuple(replace(card, skill_ids=tuple(f"s{card.row_id:03d}x{n:03d}" for n in range(100)))
                      for card in support.make_cards(120))
        model = snapshot(cards, derive_facets(cards, lambda value: "\uff5e" * 40))
        documents = expected_documents(model)
        self.assertLess(max(map(len, documents.values())), ex.MAX_SNAPSHOT_BYTES)
        self.assertGreater(sum(map(len, documents.values())), ex.MAX_SNAPSHOT_BYTES)
        error = self.refuses_export(model, kind=PayloadBudgetExceeded)
        self.assertRegex(str(error), "four files together")

    def test_manifest_and_pointer_at_256_kibibytes_pass_and_one_byte_over_is_refused(self):
        # Trailing whitespace is valid JSON, so it sizes a stored control file exactly.
        for path in (MANIFEST, POINTER):
            for size, accepted in ((ex.MAX_CONTROL_BYTES, True), (ex.MAX_CONTROL_BYTES + 1, False)):
                with self.subTest(path=path, size=size):
                    files = self.files()
                    files[path] = files[path] + b" " * (size - len(files[path]))
                    self.assertEqual(len(files[path]), size)
                    if accepted:
                        self.assertEqual(self.verify(files).snapshot_id, SID)
                    else:
                        self.refused(lambda: self.verify(files), kind=PayloadBudgetExceeded)
        pointer = self.bundle.pointer.data
        at_budget = pointer + b" " * (ex.MAX_CONTROL_BYTES - len(pointer))
        self.assertEqual(self.exporter.pointer_snapshot_id(at_budget), SID)
        self.refused(lambda: self.exporter.pointer_snapshot_id(at_budget + b" "),
                     kind=PayloadBudgetExceeded)

    def test_manifest_between_the_two_budgets_is_refused_on_export(self):
        def model(count):
            return snapshot((), (), sources=tuple(
                SourceEntry(f"source{n:04d}", "\uff5e" * 240, "https://publisher.example/" + "a" * 2000,
                            ("https://publisher.example",)) for n in range(count)))

        size = len(expected_documents(model(120))[MANIFEST])
        self.assertTrue(ex.MAX_CONTROL_BYTES < size < ex.MAX_SNAPSHOT_BYTES, size)
        error = self.refuses_export(model(120), kind=PayloadBudgetExceeded)
        self.assertRegex(str(error), r"manifest\.json")

    def test_snapshot_at_the_budget_exports_and_one_byte_over_is_refused(self):
        cards = self.whole(ex.MAX_SNAPSHOT_BYTES)
        bundle = self.exporter.export(snapshot(cards, derive_facets(cards)))
        self.assertEqual(sum(map(len, stored(bundle).values())), 2_000_000)
        self.assertEqual(bundle.record_count, len(cards))
        self.assertEqual(len(json.loads(bundle.data[0].data)["jobs"]), len(cards))
        verified = self.exporter.verify(bundle.pointer.data, fetcher(stored(bundle)), expected=bundle.digests())
        self.assertEqual(verified.record_count, len(cards))

        over = self.whole(ex.MAX_SNAPSHOT_BYTES + 1)
        self.assertEqual(len(over), len(cards))
        error = self.refuses_export(snapshot(over, derive_facets(over)), kind=PayloadBudgetExceeded)
        self.assertRegex(str(error), "2000001")

    def test_facets_file_over_the_budget_is_refused(self):
        def model(jobs, label):
            cards = tuple(replace(card, skill_ids=tuple(f"s{card.row_id:02d}x{n:03d}" for n in range(100)))
                          for card in support.make_cards(jobs))
            return snapshot(cards, derive_facets(cards, lambda value: label))

        self.assertEqual(self.exporter.export(model(30, "Skill")).record_count, 30)
        heavy = model(30, "\uff5e" * 240)
        self.assertLess(len(expected_documents(heavy)[JOBS]), ex.MAX_SNAPSHOT_BYTES)
        self.assertGreater(len(expected_documents(heavy)[FACETS_PATH]), ex.MAX_SNAPSHOT_BYTES)
        error = self.refuses_export(heavy, kind=PayloadBudgetExceeded)
        self.assertRegex(str(error), r"facets\.json")

    def test_manifest_over_the_budget_is_refused(self):
        def model(count):
            return snapshot((), (), sources=tuple(
                SourceEntry(f"source{n:04d}", "\uff5e" * 240, "https://publisher.example/" + "a" * 2000,
                            ("https://publisher.example",)) for n in range(count)))

        self.assertEqual(len(json.loads(self.exporter.export(model(20)).manifest.data)["sources"]), 20)
        self.assertGreater(len(expected_documents(model(800))[MANIFEST]), ex.MAX_SNAPSHOT_BYTES)
        error = self.refuses_export(model(800), kind=PayloadBudgetExceeded)
        self.assertRegex(str(error), r"manifest\.json")

    def test_stored_manifest_declaring_bytes_over_the_budget_is_refused(self):
        def declare(size):
            return self.tampered(MANIFEST, lambda d: d["files"]["jobs"].update(bytes=size))

        for size in (ex.MAX_SNAPSHOT_BYTES + 1, 9007199254740991):
            with self.subTest(size=size):
                files = declare(size)
                self.refused(lambda: self.verify(files), kind=PayloadBudgetExceeded)
        rest = sum(len(data) for path, data in self.files().items() if path != JOBS)
        files = declare(ex.MAX_SNAPSHOT_BYTES - rest)  # the manifest grows by a few digits
        self.refused(lambda: self.verify(files), kind=PayloadBudgetExceeded)
        files = declare(ex.MAX_SNAPSHOT_BYTES - rest - 100)
        self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)

    def test_stored_artifact_over_the_budget_is_refused_before_anything_else(self):
        padding = b" " * (ex.MAX_SNAPSHOT_BYTES + 1)
        for path in (JOBS, FACETS_PATH, MANIFEST, POINTER):
            files = self.files()
            files[path] = files[path] + padding[len(files[path]):]
            self.assertEqual(len(files[path]), ex.MAX_SNAPSHOT_BYTES + 1)
            for expected in (None, self.bundle.digests()):
                with self.subTest(path=path, expected=expected is not None):
                    self.refused(lambda: self.verify(files, expected=expected), kind=PayloadBudgetExceeded)
        self.refused(lambda: self.exporter.pointer_snapshot_id(self.bundle.pointer.data + padding),
                     kind=PayloadBudgetExceeded)


class StoredBytes(ExporterCase):
    def test_verify_returns_what_is_stored(self):
        result = self.verify(self.files(), expected=self.bundle.digests())
        self.assertIsInstance(result, VerifiedSnapshot)
        self.assertEqual((result.snapshot_id, result.published_at_us, result.expires_at_us, result.record_count),
                         (SID, PUBLISHED, EXPIRES, 24))
        self.assertEqual(result.sources, (SOURCE,))
        self.assertEqual(result.digests, {path: digest(data) for path, data in self.files().items()})
        self.assertEqual(self.verify(self.files()), result)
        both = self.exporter.export(snapshot(sources=(SOURCE, MOCK)))
        self.assertEqual(self.exporter.verify(both.pointer.data, fetcher(stored(both))).sources, (MOCK, SOURCE))

    def test_flipped_byte_in_a_data_file_is_an_integrity_error(self):
        for path in (JOBS, FACETS_PATH):
            for position in range(0, len(self.files()[path]), 211):
                files = self.files()
                data = bytearray(files[path])
                data[position] ^= 0x01
                files[path] = bytes(data)
                with self.subTest(path=path, position=position):
                    self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)

    def test_flipped_byte_anywhere_differs_from_the_expected_digests(self):
        for path in (JOBS, FACETS_PATH, MANIFEST, POINTER):
            size = len(self.files()[path])
            for position in range(0, size, max(1, size // 40)):
                files = self.files()
                data = bytearray(files[path])
                data[position] ^= 0x20
                files[path] = bytes(data)
                with self.subTest(path=path, position=position):
                    self.refused(lambda: self.verify(files, expected=self.bundle.digests()),
                                 kind=ArtifactIntegrityError)

    def test_truncated_file_is_refused(self):
        for path in (JOBS, FACETS_PATH):
            for keep in (0, 1, len(self.files()[path]) // 2, len(self.files()[path]) - 1):
                files = self.files()
                files[path] = files[path][:keep]
                with self.subTest(path=path, keep=keep):
                    self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)
        files = self.files()
        files[MANIFEST] = files[MANIFEST][:-1]
        self.refused(lambda: self.verify(files))
        self.refused(lambda: self.verify(files, expected=self.bundle.digests()), kind=ArtifactIntegrityError)
        files = self.files()
        files[JOBS] += b" "
        self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)

    def test_missing_file_is_an_integrity_error(self):
        for path in (JOBS, FACETS_PATH, MANIFEST):
            files = self.files()
            del files[path]
            for expected in (None, self.bundle.digests()):
                with self.subTest(path=path, expected=expected is not None):
                    self.refused(lambda: self.verify(files, expected=expected), kind=ArtifactIntegrityError)

    def test_fetch_result_that_is_not_bytes_is_an_integrity_error(self):
        for value in ("{}", None, bytearray(b"{}"), {"jobs": []}):
            files = self.files()
            files[JOBS] = value
            with self.subTest(kind=type(value).__name__):
                self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)
        self.refused(lambda: self.exporter.verify(self.bundle.pointer.data.decode(), fetcher(self.files())),
                     kind=ArtifactIntegrityError)

    def test_wrong_manifest_descriptor_is_refused(self):
        size = len(self.bundle.data[0].data)
        integrity = {"one byte more": dict(bytes=size + 1), "one byte less": dict(bytes=size - 1),
                     "other checksum": dict(sha256="0" * 64),
                     "checksum of the other file": dict(sha256=self.bundle.data[1].sha256)}
        for name, change in integrity.items():
            with self.subTest(case=name):
                self.refuses_stored(MANIFEST, lambda d: d["files"]["jobs"].update(change),
                                    kind=ArtifactIntegrityError)
        contract = {"uppercase checksum": dict(sha256=self.bundle.data[0].sha256.upper()),
                    "short checksum": dict(sha256=self.bundle.data[0].sha256[:63]),
                    "zero bytes": dict(bytes=0), "text bytes": dict(bytes=str(size)),
                    "url of the other file": dict(url=FACETS_PATH),
                    "url of another snapshot": dict(url=f"/data/v/{OTHER}/jobs.json"),
                    "relative url": dict(url=JOBS.lstrip("/")),
                    "absolute url": dict(url="https://publisher.example" + JOBS)}
        for name, change in contract.items():
            with self.subTest(case=name):
                self.refuses_stored(MANIFEST, lambda d: d["files"]["jobs"].update(change))
        files = self.files()
        files[JOBS], files[FACETS_PATH] = files[FACETS_PATH], files[JOBS]
        self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)

    def test_manifest_or_data_of_another_snapshot_is_refused(self):
        other = self.exporter.export(snapshot(snapshot_id=OTHER))
        for path in (MANIFEST, JOBS, FACETS_PATH):
            with self.subTest(document=path, case="claims another snapshot"):
                self.refuses_stored(path, lambda d: d.update(snapshot_id=OTHER))
            with self.subTest(document=path, case="other schema version"):
                self.refuses_stored(path, lambda d: d.update(schema_version=2))
        files = self.files()
        files[MANIFEST] = other.manifest.data
        self.refused(lambda: self.verify(files))
        files = {path.replace(SID, OTHER): data for path, data in self.files().items()}
        files[POINTER] = other.pointer.data
        self.refused(lambda: self.verify(files))
        files = stored(other)
        self.assertEqual(self.verify(files).snapshot_id, OTHER)
        files[POINTER] = self.bundle.pointer.data
        self.refused(lambda: self.verify(files), kind=ArtifactIntegrityError)

    def test_pointer_times_must_match_the_manifest(self):
        cases = {"earlier publication": dict(published_at=iso(PUBLISHED - 1000)),
                 "later publication": dict(published_at=iso(PUBLISHED + 1000)),
                 "swapped": dict(published_at=iso(EXPIRES), expires_at=iso(PUBLISHED)),
                 "expiry equals publication": dict(expires_at=iso(PUBLISHED))}
        for name, change in cases.items():
            with self.subTest(case=name):
                self.refuses_stored(POINTER, lambda d: d.update(change))
        self.refuses_stored(MANIFEST, lambda d: d.update(published_at=iso(PUBLISHED + 1000)), "published_at")
        later = self.tampered(POINTER, lambda d: d.update(expires_at=iso(EXPIRES + 1000)))
        self.assertEqual(self.verify(later).expires_at_us, EXPIRES + 1000)
        self.refused(lambda: self.verify(later, expected=self.bundle.digests()), kind=ArtifactIntegrityError)

    def test_expected_digests_must_match_every_artifact_exactly(self):
        good = self.bundle.digests()
        self.assertEqual(set(good), {POINTER, MANIFEST, JOBS, FACETS_PATH})
        self.assertEqual(self.verify(self.files(), expected=good).digests, good)
        for path in good:
            cases = {"other checksum": {**good, path: {**good[path], "sha256": "0" * 64}},
                     "other size": {**good, path: {**good[path], "bytes": good[path]["bytes"] + 1}},
                     "no checksum": {**good, path: {"bytes": good[path]["bytes"]}},
                     "empty descriptor": {**good, path: {}},
                     "extra descriptor field": {**good, path: {**good[path], "etag": "x"}},
                     "missing path": {key: value for key, value in good.items() if key != path}}
            for name, expected in cases.items():
                with self.subTest(path=path, case=name):
                    self.refused(lambda: self.verify(self.files(), expected=expected),
                                 kind=ArtifactIntegrityError)
        for name, expected in {"extra path": {**good, f"/data/v/{SID}/metrics.json": good[JOBS]},
                               "extra pointer": {**good, "/data/latest.json": good[POINTER]},
                               "empty": {}}.items():
            with self.subTest(case=name):
                self.refused(lambda: self.verify(self.files(), expected=expected), kind=ArtifactIntegrityError)

    def test_stored_documents_must_be_strict_json(self):
        jobs = self.bundle.data[0].data
        first = b'"row_id":0,'
        self.assertEqual(jobs.count(first), 1)
        damaged = {
            "duplicate key": jobs[:-1] + b',"snapshot_id":"' + SID.encode() + b'"}',
            "duplicate row key": jobs.replace(first, first + first),
            "byte order mark": b"\xef\xbb\xbf" + jobs,
            "invalid UTF-8": jobs.replace(b"Needle Company", b"Needle Compan\xff"),
            "overlong UTF-8": jobs.replace(b"Needle Company", b"Needle\xc0\xa0Company"),
            "lone surrogate escape": jobs.replace(b"Needle Company", b"Needle \\ud83d Company"),
            "float row id": jobs.replace(first, b'"row_id":0.0,'),
            "exponent row id": jobs.replace(first, b'"row_id":0e0,'),
            "negative zero row id": jobs.replace(first, b'"row_id":-0,'),
            "text row id": jobs.replace(first, b'"row_id":"0",'),
            "boolean row id": jobs.replace(first, b'"row_id":false,'),
            "not a number": jobs.replace(first, b'"row_id":NaN,'),
            "trailing data": jobs + b"{}",
            "array": b"[" + jobs + b"]",
            "empty": b"",
            "utf-16": jobs.decode("utf-8").encode("utf-16"),
        }
        for name, data in damaged.items():
            files = self.files()
            self.assertNotEqual(data, jobs)
            files[JOBS] = data
            reseal(files)
            with self.subTest(case=name):
                self.refused(lambda: self.verify(files))
        facets = self.bundle.data[1].data
        for name, data in {"float row": facets.replace(b'"rows":[0,', b'"rows":[0.0,', 1),
                           "unsafe row": facets.replace(b'"rows":[0,', b'"rows":[0,9007199254740992,', 1),
                           "boolean row": facets.replace(b'"rows":[0,', b'"rows":[false,', 1),
                           "byte order mark": b"\xef\xbb\xbf" + facets}.items():
            files = self.files()
            self.assertNotEqual(data, facets)
            files[FACETS_PATH] = data
            reseal(files)
            with self.subTest(document="facets", case=name):
                self.refused(lambda: self.verify(files))
        files = self.files()
        files[JOBS] = jobs + b"\n"
        reseal(files)
        self.assertEqual(self.verify(files).record_count, 24)

    def test_stored_manifest_must_be_strict_json(self):
        manifest = self.bundle.manifest.data
        damaged = {"empty": b"", "byte order mark": b"\xef\xbb\xbf" + manifest,
                   "duplicate key": manifest[:-1] + b',"schema_version":1}',
                   "float version": manifest.replace(b'"schema_version":1', b'"schema_version":1.0'),
                   "trailing data": manifest + manifest, "object without fields": b"{}",
                   "invalid UTF-8": manifest.replace(b"Fixture Publisher", b"Fixture\xffPublisher")}
        for name, data in damaged.items():
            files = self.files()
            self.assertNotEqual(data, manifest)
            files[MANIFEST] = data
            with self.subTest(case=name):
                self.refused(lambda: self.verify(files))

    def test_stored_manifest_that_is_not_an_object_is_a_contract_violation(self):
        manifest = self.bundle.manifest.data
        self.assertEqual(self.verify(self.files()).record_count, 24)
        for name, data in {"array": b"[]", "array of manifest": b"[" + manifest + b"]", "null": b"null",
                           "number": b"1", "text": b'"manifest"', "boolean": b"true"}.items():
            files = self.files()
            files[MANIFEST] = data
            with self.subTest(case=name):
                self.refused(lambda: self.verify(files))

    def test_stored_data_documents_must_be_json_objects(self):
        for path in (JOBS, FACETS_PATH):
            for name, data in {"array": b"[]", "null": b"null", "number": b"1", "text": b'"x"'}.items():
                files = self.files()
                files[path] = data
                reseal(files)
                with self.subTest(path=path, case=name):
                    self.refused(lambda: self.verify(files))

    def test_stored_job_rules(self):
        last = 23
        key = support.make_cards()[last].posting_key
        bad = {
            "row id gap": (lambda d: d["jobs"][last].update(row_id=24), "row_id"),
            "row id repeats": (lambda d: d["jobs"][last].update(row_id=22), "row_id"),
            "first row is one": (lambda d: [job.update(row_id=job["row_id"] + 1) for job in d["jobs"]], "row_id"),
            "rows reversed": (lambda d: d["jobs"].reverse(), "row_id"),
            "row dropped": (lambda d: d["jobs"].pop(5), "row_id"),
            "duplicate posting key": (lambda d: d["jobs"][last].update(
                posting_key=d["jobs"][last - 1]["posting_key"]), "posting_key"),
            "lowercase country": (lambda d: d["jobs"][last].update(
                country="gb", posting_key=key.replace(":GB:", ":gb:")), "country"),
            "unknown source": (lambda d: d["jobs"][last].update(
                source="mock", posting_key=key.replace("test_publisher", "mock")), "source"),
            "duplicate skill": (lambda d: d["jobs"][last].update(skill_ids=["sql", "sql"]), None),
            "skill not an id": (lambda d: d["jobs"][last].update(skill_ids=["c sharp"]), None),
            "role not an id": (lambda d: d["jobs"][last].update(role_id="data engineer"), None),
            "mode not an id": (lambda d: d["jobs"][last].update(mode="on site"), None),
        }
        for name, (change, needle) in bad.items():
            with self.subTest(case=name):
                self.refuses_stored(JOBS, change, needle)

    def test_stored_source_rules(self):
        entry = lambda d: d["sources"]["test_publisher"]  # noqa: E731
        bad = {
            "public_index false": lambda d: entry(d).update(public_index=False),
            "public_index one": lambda d: entry(d).update(public_index=1),
            "no link origin": lambda d: entry(d).update(link_origins=[]),
            "duplicate link origin": lambda d: entry(d).update(link_origins=["https://publisher.example"] * 2),
            "source removed": lambda d: d["sources"].clear(),
            "source renamed": lambda d: d["sources"].update(mock=d["sources"].pop("test_publisher")),
            "source id not an id": lambda d: d["sources"].update({"not an id": dict(entry(d))}),
            "source id too long": lambda d: d["sources"].update({"s" * 65: dict(entry(d))}),
            "label missing": lambda d: entry(d).pop("label"),
            "files without facets": lambda d: d["files"].pop("facets"),
            "third file": lambda d: d["files"].update(metrics=dict(d["files"]["jobs"])),
        }
        for name, change in bad.items():
            with self.subTest(case=name):
                self.refuses_stored(MANIFEST, change)
        unused = self.tampered(MANIFEST, lambda d: d["sources"].update(mock=dict(entry(d))))
        self.assertEqual([source.source_id for source in self.verify(unused).sources], ["mock", "test_publisher"])


class ExporterInterface(ExporterCase):
    def test_json_exporter_implements_the_format_independent_interface(self):
        self.assertTrue(issubclass(ex.JsonSnapshotExporter, ex.SnapshotExporter))
        with self.assertRaises(TypeError):
            ex.SnapshotExporter()
        self.assertEqual((self.exporter.format_id, self.exporter.schema_version, self.exporter.pointer_path),
                         ("json-v1", 1, POINTER))
        self.assertEqual((ex.SCHEMA_VERSION, ex.POINTER_PATH), (1, POINTER))
        self.assertEqual(ex.version_path(SID, "manifest"), MANIFEST)
        self.assertEqual(ex.JsonSnapshotExporter(ContractSchema.load()).export(snapshot()).digests(),
                         self.bundle.digests())

    def test_version_paths_list_the_manifest_last(self):
        self.assertEqual(self.exporter.version_paths(SID), (JOBS, FACETS_PATH, MANIFEST))
        self.assertEqual(self.exporter.version_paths(OTHER)[-1], f"/data/v/{OTHER}/manifest.json")
        self.assertEqual(self.exporter.version_paths(SID), tuple(artifact.path for artifact in self.bundle.immutable))
        self.assertNotIn(POINTER, self.exporter.version_paths(SID))

    def test_bundle_immutable_order_and_digests(self):
        bundle = self.bundle
        self.assertIsInstance(bundle, ExportBundle)
        self.assertEqual((bundle.snapshot_id, bundle.format_id, bundle.record_count), (SID, "json-v1", 24))
        self.assertEqual([(artifact.path, artifact.role) for artifact in bundle.immutable],
                         [(JOBS, "data"), (FACETS_PATH, "data"), (MANIFEST, "manifest")])
        self.assertEqual(bundle.immutable, (*bundle.data, bundle.manifest))
        self.assertEqual((bundle.pointer.path, bundle.pointer.role), (POINTER, "pointer"))
        self.assertNotIn(bundle.pointer, bundle.immutable)
        self.assertEqual(list(bundle.digests()), [JOBS, FACETS_PATH, MANIFEST, POINTER])
        for artifact in (*bundle.immutable, bundle.pointer):
            with self.subTest(path=artifact.path):
                self.assertEqual(artifact.sha256, sha256(artifact.data).hexdigest())
                self.assertEqual(artifact.descriptor, digest(artifact.data))
                self.assertEqual(bundle.digests()[artifact.path], digest(artifact.data))
        manifest = json.loads(bundle.manifest.data)
        self.assertEqual(manifest["files"], {"jobs": {"url": JOBS, **digest(bundle.data[0].data)},
                                             "facets": {"url": FACETS_PATH, **digest(bundle.data[1].data)}})
        self.assertEqual(json.loads(bundle.pointer.data)["manifest_url"], MANIFEST)

    def test_only_the_four_contract_files_are_produced(self):
        for name, model in models().items():
            with self.subTest(model=name):
                bundle = self.exporter.export(model)
                names = [artifact.path.rsplit("/", 1)[1] for artifact in (*bundle.immutable, bundle.pointer)]
                self.assertEqual(names, ["jobs.json", "facets.json", "manifest.json", "current.json"])
                self.assertEqual(sorted(json.loads(bundle.manifest.data)["files"]), ["facets", "jobs"])

    def test_pointer_bytes_are_deterministic_and_equal_the_bundle_pointer(self):
        built = self.exporter.pointer_bytes(SID, PUBLISHED, EXPIRES)
        self.assertEqual(built, self.bundle.pointer.data)
        self.assertEqual(built, ex.JsonSnapshotExporter().pointer_bytes(SID, PUBLISHED, EXPIRES))
        self.assertEqual(built, encode({
            "snapshot_id": SID, "schema_version": 1, "manifest_url": MANIFEST,
            "published_at": "2026-03-01T03:00:00.250Z", "expires_at": "2026-03-03T03:00:00.250Z"}))
        self.assertEqual(self.exporter.pointer_snapshot_id(built), SID)
        self.assertNotEqual(built, self.exporter.pointer_bytes(SID, PUBLISHED, EXPIRES + 1000))
        self.assertNotEqual(built, self.exporter.pointer_bytes(OTHER, PUBLISHED, EXPIRES))
        other = self.exporter.pointer_bytes(OTHER, PUBLISHED, EXPIRES)
        self.assertEqual(self.exporter.pointer_snapshot_id(other), OTHER)

    def test_pointer_snapshot_id_is_strict(self):
        good = json.loads(self.bundle.pointer.data)
        self.assertEqual(self.exporter.pointer_snapshot_id(encode(good)), SID)
        changes = {
            "extra field": dict(extra=1), "forbidden field": dict(run_id=support.RUN_A),
            "version two": dict(schema_version=2), "version text": dict(schema_version="1"),
            "version true": dict(schema_version=True), "version null": dict(schema_version=None),
            "manifest of another snapshot": dict(manifest_url=f"/data/v/{OTHER}/manifest.json"),
            "relative manifest": dict(manifest_url=MANIFEST.lstrip("/")),
            "absolute manifest": dict(manifest_url="https://publisher.example" + MANIFEST),
            "manifest with query": dict(manifest_url=MANIFEST + "?v=2"),
            "manifest traversal": dict(manifest_url=f"/data/v/{SID}/../{SID}/manifest.json"),
            "jobs as manifest": dict(manifest_url=JOBS),
            "another snapshot id": dict(snapshot_id=OTHER), "snapshot id not an id": dict(snapshot_id="not an id"),
            "snapshot id number": dict(snapshot_id=1), "offset": dict(published_at="2026-03-01T03:00:00.250+00:00"),
            "microseconds": dict(published_at="2026-03-01T03:00:00.250000Z"),
            "impossible date": dict(published_at="2026-02-30T03:00:00.250Z"),
            "epoch number": dict(published_at=PUBLISHED // 1000),
            "expiry equals publication": dict(expires_at=good["published_at"]),
            "expiry before publication": dict(expires_at=iso(PUBLISHED - 1000)),
            "expiry null": dict(expires_at=None),
        }
        for name, change in changes.items():
            with self.subTest(case=name):
                self.refused(lambda: self.exporter.pointer_snapshot_id(encode({**good, **change})))
        for name in good:
            with self.subTest(missing=name):
                body = {key: value for key, value in good.items() if key != name}
                self.refused(lambda: self.exporter.pointer_snapshot_id(encode(body)))
        raw = self.bundle.pointer.data
        damaged = {"empty": b"", "not json": b"snapshot", "array": b"[" + raw + b"]", "null": b"null",
                   "text": b'"' + SID.encode() + b'"', "byte order mark": b"\xef\xbb\xbf" + raw,
                   "duplicate key": raw[:-1] + b',"snapshot_id":"' + SID.encode() + b'"}',
                   "duplicate key naming another snapshot": b'{"snapshot_id":"' + OTHER.encode() + b'",' + raw[1:],
                   "invalid UTF-8": raw.replace(b"gold_", b"gold\xff", 1), "trailing data": raw + raw,
                   "truncated": raw[:-1], "utf-16": raw.decode().encode("utf-16"),
                   "float version": raw.replace(b'"schema_version":1', b'"schema_version":1.0')}
        for name, data in damaged.items():
            with self.subTest(raw=name):
                self.assertNotEqual(data, raw)
                self.refused(lambda: self.exporter.pointer_snapshot_id(data))


class ReaderParity(ExporterCase):
    """Rules of web/src/lib/snapshot.ts that the JSON Schema alone does not express."""

    def beyond_schema(self, path, change, needle=None, kind=ContractViolation):
        files = self.tampered(path, change)
        if jsonschema is not None:
            for name, data in files.items():
                DraftSevenOracle.check(self, definition(name), json.loads(data))
        return self.refused(lambda: self.verify(files), needle, kind)

    def test_reader_parity_untrimmed_strings(self):
        last = lambda d: d["jobs"][-1]  # noqa: E731
        for edge in (" ", "\t", "\n", "\u00a0", "\u2003", "\u3000", "\ufeff"):
            cases = {"title": (JOBS, lambda d: last(d).update(title=last(d)["title"] + edge)),
                     "company": (JOBS, lambda d: last(d).update(company=edge + last(d)["company"])),
                     "location": (JOBS, lambda d: last(d).update(location="Test London" + edge)),
                     "posting_key": (JOBS, lambda d: last(d).update(posting_key=last(d)["posting_key"] + edge)),
                     "label": (FACETS_PATH, lambda d: d["facets"]["mode"][0].update(label=edge + "Hybrid")),
                     "sources": (MANIFEST, lambda d: d["sources"]["test_publisher"].update(
                         label="Fixture Publisher" + edge))}
            for field, (path, change) in cases.items():
                with self.subTest(field=field, edge=f"U+{ord(edge):04X}"):
                    self.beyond_schema(path, change, field)

    def test_reader_parity_length_is_counted_in_utf16_code_units(self):
        prefix = "test_publisher:GB:"
        long_key = prefix + ASTRAL * 248  # 266 code points, 514 code units
        fitting_key = prefix + ASTRAL * 247
        self.assertEqual((len(long_key), len(long_key.encode("utf-16-le")) // 2), (266, 514))
        last = lambda d: d["jobs"][-1]  # noqa: E731
        cases = {"title": (JOBS, lambda d: last(d).update(title=ASTRAL * 121)),
                 "company": (JOBS, lambda d: last(d).update(company=ASTRAL * 240)),
                 "location": (JOBS, lambda d: last(d).update(location=ASTRAL * 121)),
                 "posting_key": (JOBS, lambda d: last(d).update(posting_key=long_key)),
                 "label": (FACETS_PATH, lambda d: d["facets"]["mode"][0].update(label=ASTRAL * 121)),
                 "sources": (MANIFEST, lambda d: d["sources"]["test_publisher"].update(label=ASTRAL * 121))}
        for field, (path, change) in cases.items():
            with self.subTest(field=field):
                self.beyond_schema(path, change, field)
        fits = self.tampered(JOBS, lambda d: last(d).update(
            title=ASTRAL * 120, company=ASTRAL * 120, location=ASTRAL * 120, posting_key=fitting_key))
        self.assertEqual(self.verify(fits).record_count, 24)

    def test_reader_parity_posting_key_starts_with_source_and_country(self):
        for key in ("mock:GB:0001", "test_publisher:NL:0001", "test_publisher:GB:", "test_publisher:GB",
                    "TEST_PUBLISHER:GB:0001", "test_publisher:gb:0001", "0001", "x:test_publisher:GB:0001",
                    "test_publisher-GB-0001"):
            with self.subTest(stored=key):
                self.beyond_schema(JOBS, lambda d: d["jobs"][-1].update(posting_key=key), "posting_key")
            with self.subTest(exported=key):
                self.refuses_export(snapshot(with_card(23, posting_key=key)), "posting_key")
        kept = self.tampered(JOBS, lambda d: d["jobs"][-1].update(posting_key="test_publisher:GB:zz:9 9"))
        self.assertEqual(self.verify(kept).record_count, 24)

    def test_reader_parity_link_origin_must_be_one_of_the_source_link_origins(self):
        for url in ("https://evil.example/listing/1", "https://publisher.example.evil.example/listing/1",
                    "https://www.publisher.example/listing/1", "https://publisher.example:8443/listing/1",
                    "https://example.invalid/listing/1"):
            with self.subTest(url=url):
                self.beyond_schema(JOBS, lambda d: d["jobs"][0].update(source_url=url), "source_url")
        with self.subTest(case="origin approved for another source only"):
            self.beyond_schema(MANIFEST, lambda d: d["sources"].update(mock={
                "public_index": True, "label": "Mock Source", "site_url": "https://example.invalid",
                "link_origins": ["https://example.invalid", "https://publisher.example"]}) or d["sources"][
                    "test_publisher"].update(link_origins=["https://example.invalid"]), "source_url")
        with self.subTest(case="userinfo"):
            self.beyond_schema(JOBS, lambda d: d["jobs"][0].update(
                source_url="https://publisher.example@evil.example/listing/1"), "source_url")
        with self.subTest(case="private parameter"):
            self.beyond_schema(JOBS, lambda d: d["jobs"][0].update(
                source_url="https://publisher.example/listing/1?tracking=approved&signature=x"), "source_url")

    def test_reader_parity_link_origins_must_be_bare_origins(self):
        for origin in ("https://publisher.example/jobs", "https://publisher.example/?a=1",
                       "https://publisher.example?a=1", "https://publisher.example#top",
                       "https://user@publisher.example", "https://publisher.example/listing/"):
            with self.subTest(stored=origin):
                self.beyond_schema(MANIFEST, lambda d: d["sources"]["test_publisher"].update(
                    link_origins=[origin]), "link_origins")
            with self.subTest(exported=origin):
                self.refuses_export(snapshot(sources=(replace(SOURCE, link_origins=(origin,)),)), "link_origins")
        for origin in ("http://publisher.example", "publisher.example", "//publisher.example", "*",
                       "https://*.publisher.example", "https://publisher.example/", "https://publisher.example:443"):
            with self.subTest(not_canonical=origin):
                self.refuses_export(snapshot(sources=(replace(SOURCE, link_origins=(origin,)),)), "link_origins")
        both = replace(SOURCE, link_origins=("https://publisher.example", "https://jobs.publisher.example:8443"))
        manifest = json.loads(self.exporter.export(snapshot(sources=(both,))).manifest.data)
        self.assertEqual(manifest["sources"]["test_publisher"]["link_origins"], list(both.link_origins))

    def test_reader_parity_facets_agree_with_jobs(self):
        skill = lambda d, name: next(o for o in d["facets"]["skill"] if o["id"] == name)  # noqa: E731
        without = next(card.row_id for card in support.make_cards() if "python" not in card.skill_ids)
        bad = {
            "extra row": lambda d: skill(d, "python")["rows"].append(without) or skill(d, "python")["rows"].sort(),
            "missing row": lambda d: skill(d, "python")["rows"].pop(),
            "descending rows": lambda d: skill(d, "sql")["rows"].reverse(),
            "missing option": lambda d: d["facets"]["mode"].pop(),
            "empty group": lambda d: d["facets"]["country"].clear(),
            "duplicate option": lambda d: d["facets"]["role"].append(dict(d["facets"]["role"][0])),
            "option in the wrong group": lambda d: d["facets"]["mode"].append(d["facets"]["skill"].pop()),
            "row past the end": lambda d: skill(d, "sql")["rows"].append(24),
        }
        for name, change in bad.items():
            with self.subTest(case=name):
                self.beyond_schema(FACETS_PATH, change)
        with self.subTest(case="job changed under the facets"):
            self.beyond_schema(JOBS, lambda d: d["jobs"][without].update(skill_ids=["python"]))
        with self.subTest(case="mode removed under the facets"):
            row = next(card.row_id for card in support.make_cards() if card.mode)
            self.beyond_schema(JOBS, lambda d: d["jobs"][row].pop("mode"))
        reordered = self.tampered(FACETS_PATH, lambda d: d["facets"]["mode"].reverse())
        self.assertEqual(self.verify(reordered).record_count, 24)

    def test_reader_parity_checksum_and_size_of_data_files(self):
        self.beyond_schema(MANIFEST, lambda d: d["files"]["facets"].update(sha256="f" * 64),
                           kind=ArtifactIntegrityError)
        self.beyond_schema(MANIFEST, lambda d: d["files"]["facets"].update(bytes=1),
                           kind=ArtifactIntegrityError)


@unittest.skipUnless(jsonschema, "jsonschema is not installed")
class DraftSevenOracle(ExporterCase):
    @staticmethod
    @lru_cache(maxsize=None)
    def validator(name):
        schema = {"$schema": SCHEMA["$schema"], "$ref": f"#/definitions/{name}",
                  "definitions": SCHEMA["definitions"]}
        jsonschema.Draft7Validator.check_schema(schema)
        return jsonschema.Draft7Validator(schema)

    @staticmethod
    def check(test, name, document):
        test.assertEqual([error.message for error in DraftSevenOracle.validator(name).iter_errors(document)], [])

    def test_SNAP_01_every_exported_file_passes_strict_draft07_validation(self):
        jsonschema.Draft7Validator.check_schema(SCHEMA)
        whole = jsonschema.Draft7Validator(SCHEMA)
        for name, model in models().items():
            for path, data in stored(self.exporter.export(model)).items():
                with self.subTest(model=name, path=path):
                    document = json.loads(data)
                    self.check(self, definition(path), document)
                    self.assertEqual(list(whole.iter_errors(document)), [])
                    others = {"pointer", "manifest", "jobs", "facets"} - {definition(path)}
                    self.assertFalse(any(self.validator(other).is_valid(document) for other in others))

    def test_SNAP_01_schema_is_closed_and_agrees_with_the_bundled_validator(self):
        def closed(node):
            if isinstance(node, dict):
                if "properties" in node:
                    self.assertIs(node.get("additionalProperties"), False)
                for value in node.values():
                    closed(value)
            elif isinstance(node, list):
                for value in node:
                    closed(value)

        closed(SCHEMA)
        ours = ContractSchema.load()
        places = {POINTER: lambda d: d, MANIFEST: lambda d: d["sources"]["test_publisher"],
                  JOBS: lambda d: d["jobs"][0], FACETS_PATH: lambda d: d["facets"]["role"][0]}
        for path, select in places.items():
            document = json.loads(self.files()[path])
            with self.subTest(path=path, extra=False):
                self.assertTrue(self.validator(definition(path)).is_valid(document))
                self.assertEqual(ours.validate(definition(path), document), [])
            select(document)["extra"] = 1
            with self.subTest(path=path, extra=True):
                self.assertFalse(self.validator(definition(path)).is_valid(document))
                self.assertNotEqual(ours.validate(definition(path), document), [])

    def test_SNAP_02_schema_refuses_blocked_sources_in_any_letter_case(self):
        manifest = json.loads(self.bundle.manifest.data)
        entry = manifest["sources"].pop("test_publisher")
        for source in ("adzuna", "ADZUNA", "Adzuna", "aDzUnA", "remotive", "REMOTIVE", "Remotive"):
            with self.subTest(source=source):
                self.assertFalse(self.validator("manifest").is_valid({**manifest, "sources": {source: entry}}))
        self.assertTrue(self.validator("manifest").is_valid({**manifest, "sources": {"mocksource": entry}}))


if __name__ == "__main__":
    unittest.main()
