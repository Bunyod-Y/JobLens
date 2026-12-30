"""Canonical JSON, UTC text and contract schema checks against independent oracles. Temp files only."""
import copy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from data_platform.publishing import canonical as c
from data_platform.publishing import exporter
from data_platform.publishing.errors import ContractViolation
from data_platform.publishing.schema import SCHEMA_PATH, ContractSchema

try:
    import jsonschema
except ImportError:
    jsonschema = None

ROOT = Path(__file__).resolve().parents[2]
RAW = json.loads((ROOT / "contracts" / "public-snapshot-v1.schema.json").read_text(encoding="utf-8"))
READER = (ROOT / "web" / "src" / "lib" / "snapshot.ts").read_text(encoding="utf-8")
NODE = shutil.which("node")
MAX = 9007199254740991
# ECMAScript WhiteSpace and LineTerminator: everything String.prototype.trim removes.
JS_TRIM = frozenset([0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20, 0xA0, 0x1680, *range(0x2000, 0x200B),
                     0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF])
DEFINITIONS = ("pointer", "manifest", "jobs", "facets")
SID = "gold_" + "1f" * 16
STAMP = "2026-03-01T03:00:00.250Z"
ORIGIN = "https://publisher.example"
LONG_URL = "https://a.example/" + "a" * 2030
DROP = type("Drop", (), {"__repr__": lambda self: "DROP"})()
FULLWIDTH = "\uff12\uff10\uff12\uff16-03-01T03:00:00Z"
ARABIC = "2026-03-01T03:00:0\u0660Z"

ACCEPTED_STAMPS = {
    "2026-03-01T03:00:00Z": 1772334000000000,
    "2026-03-01T03:00:00.000Z": 1772334000000000,
    "2026-03-01T03:00:00.250Z": 1772334000250000,
    "2026-03-01T03:00:00.001Z": 1772334000001000,
    "1970-01-01T00:00:00Z": 0,
    "1969-12-31T23:59:59.999Z": -1000,
    "2024-02-29T12:00:00Z": 1709208000000000,
    "0001-01-01T00:00:00.000Z": -62135596800000000,
    "0999-12-31T23:59:59.999Z": -30610224000001000,
    "9999-12-31T23:59:59.999Z": 253402300799999000,
}
REJECTED_STAMPS = (
    "2026-03-01T03:00:00.123456Z", "2026-03-01T03:00:00.1234Z", "2026-03-01T03:00:00.25Z",
    "2026-03-01T03:00:00.2Z", "2026-03-01T03:00:00.Z", "2026-03-01T03:00:00,250Z",
    "2026-03-01T03:00:00+00:00", "2026-03-01T03:00:00.250+00:00", "2026-03-01T03:00:00+0000",
    "2026-03-01T03:00:00-05:00", "2026-03-01T03:00:00", "2026-03-01T03:00:00z",
    "2026-03-01t03:00:00Z", "2026-03-01 03:00:00Z", "2026-03-01T03:00:00Z\n",
    "2026-03-01T03:00:00Z\r\n", "\n2026-03-01T03:00:00Z", " 2026-03-01T03:00:00Z",
    "2026-03-01T03:00:00Z ", FULLWIDTH, ARABIC, "2026-02-30T00:00:00Z", "2023-02-29T00:00:00Z",
    "2026-04-31T00:00:00Z", "2026-13-01T00:00:00Z", "2026-00-10T00:00:00Z",
    "2026-03-00T00:00:00Z", "2026-03-32T00:00:00Z", "2026-03-01T24:00:00Z",
    "2026-03-01T03:60:00Z", "2026-03-01T23:59:60Z", "0000-01-01T00:00:00Z",
    "0000-12-31T23:59:59.999Z", "10000-01-01T00:00:00Z", "+002026-03-01T03:00:00Z",
    "-000001-01-01T00:00:00Z", "26-03-01T03:00:00Z", "2026-3-1T03:00:00Z", "2026-03-01",
    "2026-03-01T03:00Z", "20260301T030000Z", "")


# Patterns Python reads differently, with the ECMAScript verdict for each sample text.
PYTHON_ONLY = {
    r"\Aa": {"Aa": True, "xAa": True, "a": False},
    r"a\Z": {"aZ": True, "a": False},
    r"\a": {"a": True, "\x07": False},
    "a{,3}": {"a{,3}": True, "aaa": False, "": False},
    "[]a]": {"a": False, "]": False, "a]": False},
}


def reference(value):
    """The repository canonical JSON convention, restated independently."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                      allow_nan=False).encode("utf-8")


def nested(depth, leaf=0):
    value = leaf
    for _ in range(depth):
        value = [value]
    return value


def pointer():
    return {"snapshot_id": SID, "schema_version": 1, "manifest_url": f"/data/v/{SID}/manifest.json",
            "published_at": STAMP, "expires_at": "2026-03-03T03:00:00.250Z"}


def source():
    return {"public_index": True, "label": "Fixture Publisher", "site_url": ORIGIN,
            "link_origins": [ORIGIN]}


def descriptor(name):
    return {"url": f"/data/v/{SID}/{name}.json", "bytes": 1234, "sha256": "ab" * 32}


def manifest():
    return {"snapshot_id": SID, "schema_version": 1, "published_at": STAMP,
            "coverage": {"countries": ["GB"], "roles": ["data_engineer"]},
            "sources": {"test_publisher": source()},
            "files": {"jobs": descriptor("jobs"), "facets": descriptor("facets")}}


def job(row_id=0):
    return {"row_id": row_id, "posting_key": f"test_publisher:GB:{row_id:04d}",
            "title": "Fixture Engineer", "company": "Fixture Company", "location": "Test London",
            "country": "GB", "role_id": "data_engineer", "mode": "remote",
            "published_at": "2026-02-28T23:00:00Z", "skill_ids": ["python", "sql"],
            "source": "test_publisher", "source_url": f"{ORIGIN}/listing/{row_id}?tracking=approved"}


def jobs():
    return {"schema_version": 1, "snapshot_id": SID, "jobs": [job(0), job(1)]}


def option(value, label):
    return {"id": value, "label": label, "rows": [0, 1]}


def facets():
    return {"schema_version": 1, "snapshot_id": SID, "facets": {
        "role": [option("data_engineer", "Data Engineer")],
        "country": [option("GB", "United Kingdom (mock)")],
        "mode": [option("remote", "Remote")],
        "skill": [option("python", "Python"), option("sql", "SQL")]}}


VALID = {"pointer": pointer, "manifest": manifest, "jobs": jobs, "facets": facets}


def edited(document, path, value):
    """Deep copy with the node at path replaced, added or (DROP) removed."""
    if not path:
        return copy.deepcopy(value)
    result = copy.deepcopy(document)
    parent = result
    for step in path[:-1]:
        parent = parent[step]
    if value is DROP:
        del parent[path[-1]]
    else:
        parent[path[-1]] = copy.deepcopy(value)
    return result


def nodes(value, path=()):
    yield path, value
    children = value.items() if type(value) is dict else enumerate(value) if type(value) is list else ()
    for step, item in children:
        yield from nodes(item, path + (step,))


def at(path, *cases):
    return [(path, value, valid) for value, valid in cases]


def drops(path, *names):
    return [(path + (name,), DROP, False) for name in names]


def all_false(path, *values):
    return [(path, value, False) for value in values]


SRC = ("sources", "test_publisher")
FILE = ("files", "jobs")
JOB = ("jobs", 0)
OPT = ("facets", "skill", 0)
BLOCKED = ("adzuna", "Adzuna", "ADZUNA", "aDzUnA", "remotive", "Remotive", "REMOTIVE", "rEmOtIvE")
NEAR_BLOCKED = ("adzuna2", "xadzuna", "adzuna_", "adzun", "remotive-x", "remotiv", "a-remotive")
# (path, value, valid under draft-07). Every keyword of the contract schema appears at least once.
CORPUS = {
    "pointer": [
        *drops((), "snapshot_id", "schema_version", "manifest_url", "published_at", "expires_at"),
        *all_false(("extra",), 1), *all_false(("salary_min",), 1),
        *at(("snapshot_id",), ("a", True), ("A1_b-" + "z" * 59, True), ("a" * 65, False), ("", False),
            ("-a", False), ("_a", False), ("a b", False), ("a.b", False), ("a/b", False),
            ("\u00e9", False), (1, False), (None, False), (["a"], False)),
        *all_false(("schema_version",), 2, 0, True, "1", None, [1]),
        *at(("manifest_url",), ("/data/v/other/manifest.json", True),
            ("/data/v/x/manifestXjson", False), ("data/v/x/manifest.json", False),
            ("/data/v/x/manifest.json?x=1", False), ("/data/v//manifest.json", False),
            ("/data/v/x/y/manifest.json", False), ("/data/v/../manifest.json", False),
            ("https://evil.example/data/v/x/manifest.json", False),
            ("//evil.example/data/v/x/manifest.json", False), ("/data/v/x/manifest.json/", False),
            ("/data/v/x/jobs.json", False), (None, False)),
        *at(("published_at",), ("2026-03-01T03:00:00Z", True), ("2026-03-01T03:00:00.000Z", True),
            ("2026-02-30T03:00:00Z", True),  # draft-07 format is an annotation
            ("2026-03-01T03:00:00.25Z", False), ("2026-03-01T03:00:00.123456Z", False),
            ("2026-03-01T03:00:00+00:00", False), ("2026-03-01T03:00:00z", False),
            ("2026-03-01 03:00:00Z", False), ("2026-03-01", False), ("x2026-03-01T03:00:00Z", False),
            ("2026-03-01T03:00:00Zx", False), (1772334000, False), (None, False)),
        *all_false(("expires_at",), "", None),
    ],
    "manifest": [
        (("coverage",), DROP, True),
        *drops((), "snapshot_id", "schema_version", "published_at", "sources", "files"),
        *all_false(("metrics",), {}), *all_false(("schema_version",), 2, True, "1"),
        *at(("coverage",), ({"countries": [], "roles": []}, True), ({}, False),
            ({"countries": ["GB"]}, False), ({"roles": []}, False), ([], False), (None, False),
            ({"countries": [], "roles": [], "sources": []}, False)),
        *at(("coverage", "countries"), (["GB", "NL"], True), (["GB", "GB"], False), (["gb"], False),
            (["GBR"], False), (["G"], False), ([1], False), ("GB", False), (None, False)),
        *at(("coverage", "roles"), (["a", "b"], True), (["a", "a"], False), ([""], False),
            (["a b"], False), ([None], False)),
        *at(("sources",), ({}, True), ({"a": source(), "b": source()}, True), ([], False),
            *(({name: source()}, False) for name in BLOCKED),
            *(({name: source()}, True) for name in NEAR_BLOCKED),
            *(({name: source()}, False) for name in ("bad key", "", "-x", "a" * 65, "a.b")),
            *(({"ok": value}, False) for value in ("x", [], None, True, 1))),
        *drops(SRC, "public_index", "label", "site_url", "link_origins"),
        *all_false(SRC + ("attribution",), "x"), *all_false(SRC + ("permission_id",), "x"),
        *all_false(SRC + ("public_index",), False, 1, "true", None),
        *at(SRC + ("label",), ("x" * 240, True), ("\U0001f600" * 240, True), (" padded ", True),
            ("x" * 241, False), ("\U0001f600" * 241, False), ("", False), (5, False), (None, False)),
        *at(SRC + ("site_url",), ("https://", True), (LONG_URL, True), (LONG_URL + "a", False),
            ("http://publisher.example", False), ("HTTPS://publisher.example", False),
            ("ftp://publisher.example", False), (" https://publisher.example", False),
            (None, False), (1, False)),
        *at(SRC + ("link_origins",), ([ORIGIN, "https://b.example"], True), ([], False),
            ([ORIGIN, ORIGIN], False), (["http://a.example"], False), (ORIGIN, False), ([1], False),
            ([None], False), (None, False)),
        *drops(("files",), "jobs", "facets"), *all_false(("files", "metrics"), descriptor("jobs")),
        *all_false(("files",), {}, [], None),
        *drops(FILE, "url", "bytes", "sha256"), *all_false(FILE + ("etag",), "x"),
        *at(FILE + ("url",), (f"/data/v/{SID}/facets.json", True), ("/data/v/x/jobs.json", True),
            ("/data/v/x/metrics.json", False), ("/data/v/x/jobsXjson", False),
            ("/data/v/x/jobs.json.gz", False), ("https://cdn.example/data/v/x/jobs.json", False),
            (None, False)),
        *at(FILE + ("bytes",), (1, True), (MAX, True), (0, False), (-1, False), (True, False),
            ("10", False), (None, False)),
        *at(FILE + ("sha256",), ("0" * 64, True), ("A" * 64, False), ("a" * 63, False),
            ("a" * 65, False), ("g" * 64, False), ("", False), (None, False), (0, False)),
    ],
    "jobs": [
        *drops((), "schema_version", "snapshot_id", "jobs"), *all_false(("metrics",), {}),
        *at(("jobs",), ([], True), ({}, False), ([1], False), (["x"], False), (None, False)),
        *all_false(("jobs", 1), {}, None, []),
        *drops(JOB, "row_id", "posting_key", "title", "company", "country", "role_id",
               "published_at", "skill_ids", "source", "source_url"),
        (JOB + ("location",), DROP, True), (JOB + ("mode",), DROP, True),
        *(all_false(JOB + (name,), 1)[0] for name in (
            "salary_min", "description", "seniority_level", "business_hash", "run_id")),
        *at(JOB + ("location",), (None, True), ("x" * 240, True), ("", False), ("x" * 241, False),
            (5, False), (False, False), ([], False)),
        *at(JOB + ("mode",), (None, True), ("hybrid", True), ("bad mode", False), ("", False),
            (1, False), (False, False)),
        *at(JOB + ("row_id",), (MAX, True), (7, True), (-1, False), (True, False), ("0", False),
            (None, False)),
        *at(JOB + ("posting_key",), ("x", True), ("x" * 512, True), ("x" * 513, False), ("", False),
            (1, False)),
        *all_false(JOB + ("title",), "", "x" * 241, None), *all_false(JOB + ("company",), "", None),
        *at(JOB + ("country",), ("NL", True), ("gb", False), ("GBR", False), ("G", False),
            ("G1", False), ("", False), (None, False)),
        *all_false(JOB + ("role_id",), "data engineer", "", None),
        *at(JOB + ("published_at",), ("2026-02-28T23:00:00.000Z", True),
            ("2026-02-28T23:00:00.123456Z", False), ("2026-02-28T23:00:00+00:00", False),
            (None, False)),
        *at(JOB + ("skill_ids",), ([], True), (["sql", "SQL"], True), (["sql", "sql"], False),
            (["a b"], False), ("sql", False), ([1], False), (None, False)),
        *at(JOB + ("source",), ("adzuna", True),  # the schema blocks names only as manifest keys
            ("bad source", False), (None, False)),
        *at(JOB + ("source_url",), ("https://x", True), ("http://publisher.example/1", False),
            (LONG_URL + "a", False), (None, False)),
    ],
    "facets": [
        *drops((), "schema_version", "snapshot_id", "facets"), *all_false(("aggregates",), {}),
        *drops(("facets",), "role", "country", "mode", "skill"),
        *all_false(("facets", "seniority"), []), *all_false(("facets",), {}, [], None),
        *at(("facets", "mode"), ([], True), ("x", False), (None, False), ([1], False)),
        *drops(OPT, "id", "label", "rows"),
        *(all_false(OPT + (name,), 1)[0] for name in ("posting_count", "sort_order", "translation_key")),
        *at(OPT + ("id",), ("x", True), ("A-b_9", True), ("", False), ("bad id", False),
            ("a" * 65, False), (1, False)),
        *at(OPT + ("label",), ("x" * 240, True), ("", False), ("x" * 241, False), (None, False)),
        *at(OPT + ("rows",), ([], True), ([1, 0], True), ([MAX], True), ([0, 0], False),
            ([-1], False), ([True], False), (["0"], False), ([0, None], False), (0, False),
            (None, False)),
    ],
}


# Supported keywords in positions the contract schema does not use them in.
MINI = {
    "const null": {"const": None}, "const text": {"const": "a"}, "const list": {"const": [1, True, None]},
    "const object": {"const": {"a": [1], "b": None}}, "const zero": {"const": 0},
    "const false": {"const": False}, "const one": {"const": 1}, "const true": {"const": True},
    "bounds": {"minimum": 2, "maximum": 4}, "lengths": {"minLength": 2, "maxLength": 3},
    "unique": {"uniqueItems": True, "minItems": 2}, "pattern": {"pattern": "^[a-c]{2,3}$"},
    "items": {"type": "array", "items": {"type": "integer", "minimum": 0}},
    "additional schema": {"type": "object", "properties": {"a": {"type": "string"}},
                          "additionalProperties": {"type": "integer"}, "required": ["a"]},
    "additional true": {"type": "object", "properties": {"a": {"const": 1}}, "additionalProperties": True},
    "property names": {"propertyNames": {"maxLength": 2, "pattern": "^[a-z]+$"}},
    "one of": {"oneOf": [{"type": "integer"}, {"minimum": 3}, {"type": "string"}]},
    "all of": {"allOf": [{"type": "string"}, {"minLength": 2}, {"pattern": "^a"}]},
    "any of": {"anyOf": [{"type": "null"}, {"type": "array", "minItems": 1}]},
    "not": {"not": {"type": "string"}}, "not not": {"not": {"not": {"const": 1}}},
    "ref": {"$ref": "#/definitions/leaf"}, "required": {"required": ["a", "b"]}, "empty": {},
    "ref items": {"type": "array", "items": {"$ref": "#/definitions/leaf"}, "uniqueItems": True},
    "ref sibling": {"$ref": "#/definitions/leaf", "minimum": 2},
    "leaf": {"type": "integer", "maximum": 3}}
MINI_INSTANCES = [
    None, True, False, 0, 1, 2, 3, 4, 5, -1, "", "a", "ab", "abc", "abcd", "b", "\U0001f600\U0001f600", [],
    [1], [1, 1], [1, True], [0, False], [1, 2], [4, 2], [-1], ["a", "a"], [[1], [1]], [[1], [True]],
    [{"a": 1}, {"a": 1}], [{"a": 1}, {"a": True}], [{"b": 1, "a": 2}, {"a": 2, "b": 1}], [None, None],
    [1, True, None], [1, 1, None], {}, {"a": 1}, {"a": True}, {"a": "x"}, {"a": "x", "b": 1},
    {"a": "x", "b": "y"}, {"abc": 1}, {"A": 1}, {"a": [1], "b": None}, {"b": None, "a": [1]},
    {"a": [True], "b": None}]


def replacements(value):
    """Mutations of one node, limited to values strict JSON parsing can produce."""
    found = [None, True, False, 0, 1, -1, "", "x", [], {}, [value], {"x": value}]
    if type(value) is str:
        found += [value + "x", "x" + value, value[:-1], value.upper(), value.lower(),
                  value.replace(".", "X"), "\u00e9", "a\nb", "x" * 241, "x" * 2049, " " + value]
    elif type(value) is int:
        found += [value + 1, 2, MAX, -MAX, str(value)]
    elif type(value) is list:
        found += [value + value, value[:1], value[1:], value + [None], value + [1], value + ["x"],
                  value[::-1]]
    elif type(value) is dict:
        found += [{**value, "extra": 1}, {**value, "description": "x"}]
        found += [{key: item for key, item in value.items() if key != name} for name in value]
    return found


def run_node(test_class, script, payload):
    scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
    test_class.addClassCleanup(scratch.cleanup)
    program, data = Path(scratch.name) / "oracle.js", Path(scratch.name) / "input.json"
    program.write_text(script, encoding="utf-8")
    data.write_text(json.dumps(payload), encoding="utf-8")
    done = subprocess.run([NODE, str(program), str(data)], capture_output=True, timeout=120)
    if done.returncode:
        raise RuntimeError(done.stderr.decode("utf-8", "replace")[-400:])
    return json.loads(done.stdout.decode("utf-8"))


class CanonicalBytes(unittest.TestCase):
    def test_SNAP_04_key_order_never_changes_the_bytes(self):
        forward = {"b": {"y": [1, {"k": None, "a": True}], "x": "\u00e9"}, "a": 0, "B": False}
        backward = {"B": False, "a": 0, "b": {"x": "\u00e9", "y": [1, {"a": True, "k": None}]}}
        expected = b'{"B":false,"a":0,"b":{"x":"\xc3\xa9","y":[1,{"a":true,"k":null}]}}'
        self.assertEqual(expected, c.canonical_bytes(forward))
        self.assertEqual(expected, c.canonical_bytes(backward))
        self.assertEqual(c.sha256_hex(expected), c.sha256_hex(c.canonical_bytes(backward)))
        self.assertNotEqual(expected, c.canonical_bytes({**forward, "a": 1}))

    def test_SNAP_04_tuple_and_list_serialize_identically(self):
        self.assertEqual(b'{"k":[1,[2,"x"],[]]}', c.canonical_bytes({"k": (1, (2, "x"), ())}))
        self.assertEqual(c.canonical_bytes({"k": [1, [2, "x"], []]}),
                         c.canonical_bytes({"k": (1, [2, "x"], ())}))
        self.assertNotEqual(c.canonical_bytes([1, 2]), c.canonical_bytes((2, 1)))

    def test_SNAP_04_bytes_follow_the_repository_canonical_json_convention(self):
        values = [None, True, False, 0, -1, MAX, -MAX, "", "plain", "Z\u00fcrich \u65e5\u672c \U0001f600",
                  'quote " backslash \\ newline \n tab \t nul \x00 del \x7f', "\u2028\u2029\ufeff",
                  [], {}, [[], {}], {"": ""}, {"a": [1, {"b": [None, True]}], "A": "x", "\u00e9": 1},
                  {"z": 1, "a": 2, "m": {"z": 1, "a": 2}}, manifest(), jobs(), facets(), pointer()]
        for value in values:
            with self.subTest(value=ascii(value)[:60]):
                self.assertEqual(reference(value), c.canonical_bytes(value))

    def test_output_is_utf8_without_escapes_bom_or_trailing_newline(self):
        data = c.canonical_bytes({"t": "Z\u00fcrich \u65e5\u672c \U0001f600", "q": 'a"b\\c\n'})
        self.assertEqual(b'{"q":"a\\"b\\\\c\\n","t":"Z\xc3\xbcrich \xe6\x97\xa5\xe6\x9c\xac '
                         b'\xf0\x9f\x98\x80"}', data)
        for document in (pointer(), manifest(), jobs(), facets()):
            data = c.canonical_bytes(document)
            self.assertFalse(data.startswith(b"\xef\xbb\xbf"))
            self.assertNotIn(data[-1:], (b"\n", b"\r", b" "))
            self.assertNotIn(b"\n", data)
            self.assertNotIn(b": ", data)
            self.assertNotIn(b", ", data)

    def test_bool_and_integer_stay_distinct(self):
        self.assertEqual(b"[true,1,false,0,null]", c.canonical_bytes([True, 1, False, 0, None]))
        self.assertNotEqual(c.canonical_bytes({"v": True}), c.canonical_bytes({"v": 1}))
        self.assertNotEqual(c.canonical_bytes({"v": False}), c.canonical_bytes({"v": 0}))
        self.assertIs(True, c.strict_loads(c.canonical_bytes([True]))[0])
        self.assertIs(int, type(c.strict_loads(c.canonical_bytes([1]))[0]))

    def test_integers_are_limited_to_the_javascript_safe_range(self):
        self.assertEqual(b"[9007199254740991,-9007199254740991]", c.canonical_bytes([MAX, -MAX]))
        self.assertEqual(MAX, c.MAX_SAFE_INTEGER)
        for value in (MAX + 1, -MAX - 1, 2 ** 63, 10 ** 30):
            for wrapped in (value, [value], {"k": (value,)}):
                with self.subTest(value=value, shape=type(wrapped).__name__):
                    with self.assertRaises(ContractViolation):
                        c.canonical_bytes(wrapped)

    def test_unsupported_values_are_refused_never_coerced(self):
        bad = {
            "float": 1.0, "float zero": 0.0, "nan": float("nan"), "infinity": float("inf"),
            "bytes": b"x", "bytearray": bytearray(b"x"), "set": {1}, "frozenset": frozenset({1}),
            "datetime": datetime(2026, 3, 1, tzinfo=timezone.utc), "decimal": Decimal("1"),
            "complex": 1j, "object": object(), "range": range(2), "lone high surrogate": "\ud800",
            "lone low surrogate": "a\udc00", "int key": {1: "x"}, "none key": {None: 1},
            "bool key": {True: 1}, "tuple key": {("a",): 1}, "bytes key": {b"a": 1},
            "surrogate key": {"\ud800": 1}}
        shapes = {"top": lambda v: v, "list": lambda v: [v], "tuple": lambda v: (0, v),
                  "dict": lambda v: {"k": v}, "deep": lambda v: {"k": [{"j": (v,)}]}}
        for shape, wrap in shapes.items():
            self.assertTrue(c.canonical_bytes(wrap("ok")))
            for name, value in bad.items():
                with self.subTest(shape=shape, value=name):
                    with self.assertRaises(ContractViolation):
                        c.canonical_bytes(wrap(value))

    def test_canonical_bytes_round_trip_through_strict_loads(self):
        for document in (pointer(), manifest(), jobs(), facets(), {"t": "\U0001f600\u00e9", "n": [MAX, -MAX]}):
            data = c.canonical_bytes(document)
            self.assertEqual(document, c.strict_loads(data))
            self.assertEqual(data, c.canonical_bytes(c.strict_loads(data)))

    def test_sha256_hex_known_answers(self):
        self.assertEqual("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                         c.sha256_hex(b""))
        self.assertEqual("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
                         c.sha256_hex(b"abc"))
        self.assertRegex(c.sha256_hex(c.canonical_bytes(jobs())), r"\A[a-f0-9]{64}\Z")


class StrictLoads(unittest.TestCase):
    def refused(self, data):
        with self.assertRaises(ContractViolation) as caught:
            c.strict_loads(data)
        return caught.exception

    def test_plain_json_is_parsed_exactly(self):
        text = (b' {"a":[1,-2,0,true,false,null,"x"],"b":{"c":"\\u00e9\\n","d":"\\ud83d\\ude00"},'
                b'"e":9007199254740991,"f":-9007199254740991}\n')
        value = c.strict_loads(text)
        self.assertEqual({"a": [1, -2, 0, True, False, None, "x"],
                          "b": {"c": "\u00e9\n", "d": "\U0001f600"}, "e": MAX, "f": -MAX}, value)
        self.assertEqual([int, int, int, bool, bool], [type(item) for item in value["a"][:5]])
        self.assertEqual("\u00e9", c.strict_loads('"\u00e9"'.encode("utf-8")))
        self.assertEqual("x\ufeff", c.strict_loads('"x\ufeff"'.encode("utf-8")))

    def test_duplicate_keys_are_refused_at_any_depth(self):
        self.assertEqual({"a": {"k": 1}, "b": {"k": 2}, "c": [{"k": 3}, {"k": 4}]},
                         c.strict_loads(b'{"a":{"k":1},"b":{"k":2},"c":[{"k":3},{"k":4}]}'))
        for text in (b'{"a":1,"a":1}', b'{"a":1,"b":2,"a":3}', b'{"x":{"a":1,"a":2}}',
                     b'[{"a":1,"a":2}]', b'{"x":[0,{"y":{"a":null,"a":null}}]}',
                     b'{"a":1,"\\u0061":2}', b'{"":1,"":2}', b'[[[{"k":[],"k":[]}]]]'):
            with self.subTest(text=text):
                self.refused(text)

    def test_floats_exponents_and_non_finite_numbers_are_refused(self):
        for text in (b"0", b"-1", b"10", b"[1,2]", b'{"n":120}'):
            self.assertIsNotNone(c.strict_loads(text))
        for token in (b"1.0", b"1.5", b"0.0", b"-0.0", b"-0", b"1e2", b"1E2", b"1e+2", b"1e-2",
                      b"0e0", b"1.0e0", b"1e400", b"NaN", b"Infinity", b"-Infinity"):
            for text in (token, b"[" + token + b"]", b'{"n":' + token + b"}", b'[{"n":[0,' + token + b"]}]"):
                with self.subTest(text=text):
                    self.refused(text)

    def test_integers_outside_the_safe_range_are_refused(self):
        self.assertEqual([MAX, -MAX], c.strict_loads(b"[9007199254740991,-9007199254740991]"))
        for token in (b"9007199254740992", b"-9007199254740992", b"18446744073709551616",
                      b"1" + b"0" * 40, b"9" * 5000, b"-" + b"9" * 5000):
            for text in (token, b'{"n":[' + token + b"]}"):
                with self.subTest(text=text[:24]):
                    self.refused(text)

    def test_byte_order_mark_and_invalid_utf8_are_refused(self):
        self.assertEqual({"a": 1}, c.strict_loads(b'{"a":1}'))
        for name, text in {
                "utf-8 bom": b'\xef\xbb\xbf{"a":1}', "bom before scalar": b"\xef\xbb\xbf1",
                "invalid byte": b'"\xff"', "truncated sequence": b'"\xc3"',
                "overlong": b'"\xc0\xaf"', "encoded surrogate": b'"\xed\xa0\x80"',
                "above U+10FFFF": b'"\xf4\x90\x80\x80"', "latin-1": '"\u00e9"'.encode("latin-1"),
                "utf-16": '{"a":1}'.encode("utf-16"), "utf-16-le": '{"a":1}'.encode("utf-16-le"),
                "utf-32": '{"a":1}'.encode("utf-32")}.items():
            with self.subTest(case=name):
                self.refused(text)

    def test_escaped_lone_surrogates_are_refused(self):
        self.assertEqual("\U0001f600", c.strict_loads(b'"\\ud83d\\ude00"'))
        for text in (b'"\\ud800"', b'"\\udc00"', b'"\\ude00\\ud83d"', b'"a\\ud83dz"',
                     b'{"\\ud800":1}', b'[{"k":["\\udfff"]}]'):
            with self.subTest(text=text):
                self.refused(text)

    def test_malformed_documents_are_refused(self):
        for text in (b"", b" ", b"{", b"[1,]", b'{"a":1,}', b"{'a':1}", b"{a:1}", b'{"a":1} {}',
                     b"[1] 2", b"01", b"+1", b".5", b"1.", b"0x10", b"1_000", b"undefined", b"None",
                     b"True", b"nul", b'"a\x01b"', b'"a\nb"', b'"\\x41"', b"// c\n1", b"/* c */1",
                     '\u0661'.encode("utf-8"), b"\x00", b"1\x00"):
            with self.subTest(text=text):
                self.refused(text)

    def test_only_bytes_are_accepted(self):
        self.assertEqual({"a": 1}, c.strict_loads(b'{"a":1}'))
        for value in ('{"a":1}', None, 1, ["{}"], {"a": 1}):
            with self.subTest(kind=type(value).__name__):
                self.refused(value)

    def test_deep_nesting_is_refused_without_crashing_the_process(self):
        self.assertEqual(nested(50), c.strict_loads(b"[" * 50 + b"0" + b"]" * 50))
        for depth in (5_000, 100_000):
            for text in (b"[" * depth + b"]" * depth, b'{"a":' * depth + b"1" + b"}" * depth,
                         b"[" * depth):
                with self.subTest(depth=depth, opening=text[:2]):
                    self.refused(text)
        child = (
            "import sys\n"
            "from data_platform.publishing.canonical import strict_loads\n"
            "from data_platform.publishing.errors import ContractViolation\n"
            "for depth in (20000, 2000000):\n"
            "    for text in (b'[' * depth + b']' * depth, b'{\"a\":' * depth + b'1' + b'}' * depth,\n"
            "                 b'[{\"a\":' * depth + b'1' + b'}]' * depth, b'[' * depth):\n"
            "        try:\n"
            "            strict_loads(text)\n"
            "        except ContractViolation:\n"
            "            continue\n"
            "        sys.exit(3)\n"
            "print('refused')\n")
        done = subprocess.run([sys.executable, "-B", "-c", child], cwd=ROOT, capture_output=True,
                              timeout=300)
        self.assertEqual((0, b"refused"), (done.returncode, done.stdout.strip()), done.stderr[-400:])

    def test_refusal_never_echoes_document_content(self):
        for text in (b'{"private-marker-7f3a": 1.5}', b'{"k":"private-marker-7f3a","k":1}',
                     b'["private-marker-7f3a", 9007199254740992]'):
            problem = self.refused(text)
            self.assertNotIn("private-marker", str(problem) + repr(problem.reasons))


class UtcText(unittest.TestCase):
    def test_SNAP_06_round_trip_is_exact(self):
        samples = [*ACCEPTED_STAMPS.values(), 1000, -62135596800000000 + 1000, 1709251199999000,
                   951782400000000, 4102444800000000, 253402300799999000 - 1000]
        for micros in samples:
            with self.subTest(micros=micros):
                text = c.utc_text(micros)
                self.assertRegex(text, r"\A[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z\Z")
                self.assertEqual(micros, c.utc_micros(text))
                self.assertEqual(text, c.utc_text(c.utc_micros(text)))

    def test_SNAP_06_always_three_fraction_digits(self):
        for micros, text in ((0, "1970-01-01T00:00:00.000Z"), (1772334000000000, "2026-03-01T03:00:00.000Z"),
                             (1772334000250000, "2026-03-01T03:00:00.250Z"),
                             (1772334000001000, "2026-03-01T03:00:00.001Z"),
                             (1772334000120000, "2026-03-01T03:00:00.120Z"),
                             (-1000, "1969-12-31T23:59:59.999Z"),
                             (1709251199999000, "2024-02-29T23:59:59.999Z")):
            self.assertEqual(text, c.utc_text(micros))

    def test_SNAP_06_exact_millisecond_is_required_and_never_rounded(self):
        self.assertEqual("2026-03-01T03:00:00.001Z", c.utc_text(1772334000001000))
        for micros in (1, 999, 1001, 1999, -1, -999, 1772334000000001, 1772334000000499,
                       1772334000000500, 1772334000000999, 1772334000250001):
            with self.subTest(micros=micros):
                with self.assertRaises(ContractViolation):
                    c.utc_text(micros)
        for value in (1000.0, 0.0, True, False, "1000", None, Decimal(1000), b"0"):
            with self.subTest(kind=type(value).__name__):
                with self.assertRaises(ContractViolation):
                    c.utc_text(value)

    def test_years_below_1000_are_zero_padded(self):
        for year, prefix in ((1, "0001-"), (9, "0009-"), (99, "0099-"), (999, "0999-"), (1000, "1000-")):
            micros = c.epoch_micros(datetime(year, 6, 15, 12, 30, 45, 250000))
            self.assertEqual(f"{prefix}06-15T12:30:45.250Z", c.utc_text(micros))
            self.assertEqual(micros, c.utc_micros(f"{prefix}06-15T12:30:45.250Z"))

    def test_range_is_years_1_to_9999(self):
        low, high = -62135596800000000, 253402300799999000
        self.assertEqual("0001-01-01T00:00:00.000Z", c.utc_text(low))
        self.assertEqual("9999-12-31T23:59:59.999Z", c.utc_text(high))
        for micros in (low - 1000, high + 1000, -(10 ** 20), 10 ** 20, 10 ** 40):
            with self.subTest(micros=micros):
                with self.assertRaises(ContractViolation):
                    c.utc_text(micros)

    def test_SNAP_06_contract_forms_are_parsed(self):
        for text, micros in ACCEPTED_STAMPS.items():
            with self.subTest(text=text):
                self.assertEqual(micros, c.utc_micros(text))
                self.assertIs(int, type(c.utc_micros(text)))

    def test_SNAP_06_other_forms_are_refused(self):
        for text in REJECTED_STAMPS:
            with self.subTest(text=ascii(text)):
                with self.assertRaises(ContractViolation):
                    c.utc_micros(text)
        for value in (None, 1772334000, b"2026-03-01T03:00:00Z", datetime(2026, 3, 1), ["2026-03-01T03:00:00Z"]):
            with self.subTest(kind=type(value).__name__):
                with self.assertRaises(ContractViolation):
                    c.utc_micros(value)

    def test_refusal_never_echoes_the_text(self):
        with self.assertRaises(ContractViolation) as caught:
            c.utc_micros("2026-02-30T00:00:00Z marker-7f3a")
        self.assertNotIn("marker", str(caught.exception))

    def test_epoch_micros_naive_is_utc_and_aware_is_converted(self):
        naive = datetime(2026, 3, 1, 3, 0, 0, 250000)
        self.assertEqual(1772334000250000, c.epoch_micros(naive))
        self.assertEqual(1772334000250000, c.epoch_micros(naive.replace(tzinfo=timezone.utc)))
        for hours in (5, -8, 14, -12):
            zone = timezone(timedelta(hours=hours, minutes=30 if hours == 5 else 0))
            local = naive.replace(tzinfo=timezone.utc).astimezone(zone)
            self.assertEqual(1772334000250000, c.epoch_micros(local))
        self.assertEqual(0, c.epoch_micros(datetime(1970, 1, 1)))
        self.assertEqual(-1, c.epoch_micros(datetime(1969, 12, 31, 23, 59, 59, 999999)))
        self.assertEqual(-62135596800000000, c.epoch_micros(datetime(1, 1, 1)))
        self.assertEqual(253402300799999999, c.epoch_micros(datetime(9999, 12, 31, 23, 59, 59, 999999)))
        self.assertIs(int, type(c.epoch_micros(naive)))
        self.assertEqual("2026-03-01T03:00:00.250Z", c.utc_text(c.epoch_micros(naive)))

    def test_SNAP_06_reader_and_schema_share_the_timestamp_pattern(self):
        pattern = RAW["definitions"]["utc"]["pattern"]
        self.assertEqual(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?Z$", pattern)
        self.assertIn(f"/{pattern}/.test(", READER)


class TextHelpers(unittest.TestCase):
    def test_utf16_length_counts_code_units(self):
        for text, length in (("", 0), ("a", 1), ("\u00e9", 1), ("e\u0301", 2), ("\u65e5\u672c", 2),
                             ("\U0001f600", 2), ("a\U0001f600b", 4), ("\U0010ffff", 2),
                             ("\ud800", 1), ("\uffff", 1), ("\U00010000" * 120, 240)):
            with self.subTest(text=ascii(text)[:24]):
                self.assertEqual(length, c.utf16_length(text))

    def test_js_trimmed_uses_exactly_the_ecmascript_trim_set(self):
        self.assertEqual(25, len(JS_TRIM))
        leading = {point for point in range(0x110000) if not c.js_trimmed(chr(point) + "x")}
        trailing = {point for point in range(0x110000) if not c.js_trimmed("x" + chr(point))}
        alone = {point for point in range(0x110000) if not c.js_trimmed(chr(point))}
        self.assertEqual(sorted(JS_TRIM), sorted(leading))
        self.assertEqual(sorted(JS_TRIM), sorted(trailing))
        self.assertEqual(sorted(JS_TRIM), sorted(alone))
        for point in sorted(JS_TRIM):
            self.assertTrue(c.js_trimmed("x" + chr(point) + "y"), hex(point))
            self.assertFalse(c.js_trimmed(chr(point) + "x" + chr(point)), hex(point))

    def test_js_trimmed_differs_from_python_strip_in_both_directions(self):
        for point in (0x1C, 0x1D, 0x1E, 0x1F, 0x85):
            with self.subTest(point=hex(point)):
                self.assertEqual("", chr(point).strip())
                self.assertTrue(c.js_trimmed(chr(point) + "x" + chr(point)))
        self.assertEqual("\ufeff", "\ufeff".strip())
        self.assertFalse(c.js_trimmed("\ufeffx"))
        self.assertFalse(c.js_trimmed("x\ufeff"))
        for text in ("", "x", "a b", "\u200bx\u200b", "\u180ex", "x\u2060", "\x00x\x00", "x\x7f"):
            with self.subTest(text=ascii(text)):
                self.assertTrue(c.js_trimmed(text))


class SchemaLoading(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        cls.scratch = Path(scratch.name)
        cls.count = 0

    def load(self, node, **top):
        type(self).count += 1
        path = self.scratch / f"schema-{self.count}.json"
        path.write_text(json.dumps({"definitions": {"x": node}, **top}), encoding="utf-8")
        return ContractSchema.load(path)

    def test_SNAP_01_repository_schema_loads_and_accepts_contract_documents(self):
        self.assertEqual(ROOT / "contracts" / "public-snapshot-v1.schema.json", SCHEMA_PATH)
        for schema in (ContractSchema.load(), ContractSchema.load(SCHEMA_PATH)):
            for definition, build in VALID.items():
                self.assertEqual([], schema.validate(definition, build()))
                self.assertNotEqual([], schema.validate(definition, {}))

    def test_unreadable_schema_files_are_refused(self):
        cases = {"missing.json": None, "broken.json": "{", "array.json": "[]", "scalar.json": "1",
                 "empty.json": "", "no-definitions.json": '{"title": "x"}',
                 "definitions-list.json": '{"definitions": []}'}
        for name, body in cases.items():
            path = self.scratch / name
            if body is not None:
                path.write_text(body, encoding="utf-8")
            with self.subTest(name=name):
                with self.assertRaises(ContractViolation):
                    ContractSchema.load(path)
        with self.assertRaises(ContractViolation):
            ContractSchema.load(self.scratch)

    def test_unknown_definitions_are_refused(self):
        schema = ContractSchema.load()
        self.assertEqual([], schema.validate("pointer", pointer()))
        for name in ("metrics", "Pointer", "", "pointer/properties", "#/definitions/pointer"):
            with self.subTest(name=name):
                with self.assertRaises(ContractViolation):
                    schema.validate(name, pointer())
                with self.assertRaises(ContractViolation):
                    schema.properties(name)

    def test_unsupported_keywords_are_refused_wherever_they_appear(self):
        places = {
            "definition": lambda node: node, "property": lambda node: {"properties": {"p": node}},
            "items": lambda node: {"items": node}, "anyOf": lambda node: {"anyOf": [{"type": "null"}, node]},
            "allOf": lambda node: {"allOf": [node]}, "oneOf": lambda node: {"oneOf": [node]},
            "not": lambda node: {"not": node}, "propertyNames": lambda node: {"propertyNames": node},
            "additionalProperties": lambda node: {"additionalProperties": node},
            "nested": lambda node: {"properties": {"p": {"items": {"anyOf": [{"not": node}]}}}}}
        for place, wrap in places.items():
            self.assertIsInstance(self.load(wrap({"type": "string", "minLength": 1})), ContractSchema)
            for keyword, value in {"enum": ["a"], "maxItems": 3, "if": {}, "patternProperties": {},
                                   "dependencies": {}, "contains": {}, "exclusiveMinimum": 0,
                                   "multipleOf": 2, "minProperties": 1, "default": 1, "$id": "x",
                                   "$comment": "x", "examples": [], "unevaluatedProperties": False,
                                   "x-internal": True}.items():
                with self.subTest(place=place, keyword=keyword):
                    with self.assertRaises(ContractViolation):
                        self.load(wrap({"type": "string", keyword: value}))
        self.assertIsInstance(self.load({"type": "string"}, title="ok", **{"$schema": RAW["$schema"]}),
                              ContractSchema)
        with self.assertRaises(ContractViolation):
            self.load({"type": "string"}, patternProperties={})

    def test_unsupported_types_references_and_formats_are_refused(self):
        for node in ({"type": "string", "format": "uri"}, {"type": "string", "format": "date-time"},
                     {"type": "integer"}, {"type": "null"}, {"type": "object"}, {"type": "array"},
                     {"properties": {"p": {"$ref": "#/definitions/x"}}}):
            self.assertIsInstance(self.load(node), ContractSchema)
        bad = {
            "type boolean": {"type": "boolean"}, "type number": {"type": "number"},
            "type any": {"type": "any"}, "type list": {"type": ["string", "null"]},
            "type none": {"type": None}, "boolean schema": True,
            "remote ref": {"$ref": "https://json-schema.org/draft-07/schema#"},
            "file ref": {"$ref": "other.json#/definitions/x"}, "root ref": {"$ref": "#"},
            "pointer ref": {"$ref": "#/properties/p"}, "missing ref": {"$ref": "#/definitions/absent"},
            "nested ref": {"$ref": "#/definitions/x/properties/p"}, "ref not text": {"$ref": 1},
            "format email": {"format": "email"}, "format hostname": {"format": "hostname"},
            "format uri-reference": {"format": "uri-reference"}, "format time": {"format": "time"},
            "format regex": {"format": "regex"}}
        nests = {"definition": lambda node: node, "nested": lambda node: {"properties": {"p": {"items": node}}}}
        for name, node in bad.items():
            for place, nest in nests.items():
                with self.subTest(case=name, place=place):
                    with self.assertRaises(ContractViolation):
                        self.load(nest(node))

    def test_patterns_with_non_portable_constructs_are_refused(self):
        bad = {r"\b": r"\bword", r"\B": r"a\Bb", r"\s": r"a\sb", r"\S": r"\S+", r"\w": r"^\w+$",
               r"\W": r"\W", "unicode escape": r"\u0041", "hex escape": r"\x41",
               "property escape": r"\p{L}", "named backreference": r"(?<n>a)\k<n>",
               "lookbehind": "(?<=a)b", "negative lookbehind": "(?<!a)b", "named group": "(?<n>a)",
               "backreference": r"(a)\1", "inline flag": "(?i)a", "unescaped dot": "a.b",
               "dot star": "^.*$", "dot after class": "^[a-z].$", "dot after escape": r"^\..$",
               "does not compile": "(", "not text": 5}
        nests = {"definition": lambda node: node, "nested": lambda node: {"propertyNames": {"not": node}}}
        for name, pattern in bad.items():
            for place, nest in nests.items():
                with self.subTest(case=name, place=place):
                    with self.assertRaises(ContractViolation):
                        self.load(nest({"pattern": pattern}))
        schema = self.load({"type": "string", "pattern": r"^a\.b[.]c\\d\d$"})
        self.assertEqual([], schema.validate("x", "a.b.c\\d7"))
        self.assertNotEqual([], schema.validate("x", "aXb.c\\d7"))
        self.assertNotEqual([], schema.validate("x", "a.bXc\\d7"))

    def test_patterns_python_reads_differently_are_refused_or_keep_their_ecmascript_meaning(self):
        self.assertEqual([], self.load({"type": "string", "pattern": r"^Aa\.Z$"}).validate("x", "Aa.Z"))
        for pattern, verdicts in PYTHON_ONLY.items():
            with self.subTest(pattern=pattern):
                try:
                    schema = self.load({"type": "string", "pattern": pattern})
                except ContractViolation:
                    continue
                self.assertEqual(verdicts, {text: schema.validate("x", text) == [] for text in verdicts})

    def test_dollar_means_end_of_input_only(self):
        cases = {"^a$": ("a", ["a\n", "a\r", "a\n\n", "\na", "ab"]),
                 "^[$a]+$": ("a$", ["a$\n", "b"]), r"^a\$$": ("a$", ["a", "a$\n", "a$$"]),
                 r"^[\]$]+$": ("]$", ["]$\n", "a"]), r"^\[a$": ("[a", ["[a\n", "a"]),
                 "a$": ("xa", ["a\n", "ab"])}
        for pattern, (good, bad) in cases.items():
            schema = self.load({"type": "string", "pattern": pattern})
            with self.subTest(pattern=pattern):
                self.assertEqual([], schema.validate("x", good))
                for text in bad:
                    self.assertNotEqual([], schema.validate("x", text), ascii(text))

    def test_properties_returns_the_declared_names(self):
        schema = ContractSchema.load()
        declared = {name: set(node.get("properties", {})) for name, node in RAW["definitions"].items()}
        self.assertEqual({"snapshot_id", "schema_version", "manifest_url", "published_at", "expires_at"},
                         declared["pointer"])
        for name, names in declared.items():
            with self.subTest(definition=name):
                self.assertEqual(frozenset(names), schema.properties(name))
                self.assertIsInstance(schema.properties(name), frozenset)
        self.assertEqual(frozenset(), schema.properties("id"))

    def test_SNAP_03_allowlist_constants_equal_the_schema_property_sets(self):
        definitions = RAW["definitions"]
        expected = {
            "POINTER_FIELDS": definitions["pointer"], "MANIFEST_FIELDS": definitions["manifest"],
            "COVERAGE_FIELDS": definitions["manifest"]["properties"]["coverage"],
            "SOURCE_FIELDS": definitions["source"], "FILE_FIELDS": definitions["file"],
            "JOBS_FIELDS": definitions["jobs"], "JOB_FIELDS": definitions["job"],
            "FACETS_FIELDS": definitions["facets"], "FACET_OPTION_FIELDS": definitions["facetOption"]}
        for constant, node in expected.items():
            with self.subTest(constant=constant):
                self.assertIs(False, node["additionalProperties"])
                names = getattr(exporter, constant)
                self.assertEqual(len(names), len(set(names)))
                self.assertEqual(set(node["properties"]), set(names))
        job_node = definitions["job"]
        self.assertEqual(set(job_node["properties"]) - set(job_node["required"]),
                         set(exporter.JOB_OPTIONAL_FIELDS))
        self.assertEqual(set(definitions["manifest"]["properties"]["files"]["properties"]),
                         set(exporter.DATA_FILES))
        self.assertEqual(1, definitions["pointer"]["properties"]["schema_version"]["const"])
        self.assertEqual(1, exporter.SCHEMA_VERSION)


class SchemaValidation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schema = ContractSchema.load()

    def valid(self, definition, document):
        return self.schema.validate(definition, document) == []

    def test_SNAP_02_blocked_sources_are_rejected_in_every_letter_case(self):
        def cases(word):
            found = [""]
            for letter in word:
                found = [prefix + form for prefix in found for form in (letter, letter.upper())]
            return found

        names = cases("adzuna") + cases("remotive")
        self.assertEqual(64 + 256, len(set(names)))
        for name in names:
            document = edited(manifest(), ("sources",), {name: source(), "test_publisher": source()})
            self.assertFalse(self.valid("manifest", document), name)
        for name in NEAR_BLOCKED + ("mocksource", "test_publisher", "Adzuna-UK", "x"):
            document = edited(manifest(), ("sources",), {name: source()})
            self.assertTrue(self.valid("manifest", document), name)

    def test_SNAP_03_unlisted_fields_are_rejected_in_every_object(self):
        fields = ("description", "salary_min", "seniority_level", "business_hash", "run_id",
                  "posting_count", "metrics", "extra")
        checked = 0
        for definition, build in VALID.items():
            for path, node in nodes(build()):
                if type(node) is not dict or path == ("sources",):  # source ids are open-ended keys
                    continue
                for name in fields:
                    for value in ("x", 1, None, node):
                        document = edited(build(), path + (name,), value)
                        self.assertFalse(self.valid(definition, document), (definition, path, name))
                        checked += 1
        self.assertGreater(checked, 500)

    def test_integer_means_int_and_never_bool(self):
        for definition, path, good in (("manifest", FILE + ("bytes",), 1), ("jobs", JOB + ("row_id",), 1),
                                       ("pointer", ("schema_version",), 1),
                                       ("facets", OPT + ("rows", 0), 5)):
            build = VALID[definition]
            self.assertTrue(self.valid(definition, edited(build(), path, good)), path)
            for value in (True, False):
                self.assertFalse(self.valid(definition, edited(build(), path, value)), (path, value))
        self.assertFalse(self.valid("manifest", edited(manifest(), SRC + ("public_index",), 1)))

    def test_problems_name_the_path_and_rule_never_instance_values(self):
        marker = "private-marker-7f3a"
        documents = {
            "pointer": edited(edited(pointer(), ("snapshot_id",), marker + " x"), ("published_at",), marker),
            "manifest": edited(edited(manifest(), SRC + ("site_url",), "http://" + marker),
                               ("coverage", "countries"), [marker, marker]),
            "jobs": edited(edited(jobs(), JOB + ("mode",), marker + "!"), JOB + ("row_id",), -77123),
            "facets": edited(facets(), OPT + ("rows",), [marker, 88123, 88123])}
        for definition, document in documents.items():
            problems = self.schema.validate(definition, document)
            self.assertGreaterEqual(len(problems), 2, definition)
            for problem in problems:
                self.assertIs(str, type(problem))
                self.assertRegex(problem, r"\A\$[^:]*: [A-Za-z][A-Za-z ]*\Z")
                self.assertNotIn(marker, problem)
                self.assertNotIn("77123", problem)
                self.assertNotIn("88123", problem)

    def test_validate_never_raises_for_non_json_values(self):
        surrogate = "\ud800"
        odd = [1.5, -0.0, float("nan"), float("inf"), 10 ** 400, b"x", bytearray(b"x"), (), ("a",), {1},
               frozenset(), object(), datetime(2026, 3, 1), Decimal(1), 1j, range(2), len,
               {1: 2}, {None: 1}, {("a",): 1}, {surrogate: surrogate}, [surrogate, surrogate],
               [1.0, 1.0], [float("nan")], {"snapshot_id": 1.0}]
        checked = 0
        for definition, build in VALID.items():
            for path, _ in nodes(build()):
                for value in odd:
                    with self.subTest(definition=definition, path=path, value=ascii(value)[:32]):
                        problems = self.schema.validate(definition, edited(build(), path, value))
                        self.assertTrue(problems)
                        self.assertTrue(all(type(problem) is str for problem in problems))
                    checked += 1
                self.assertIs(list, type(self.schema.validate(definition, edited(build(), path, surrogate))))
        self.assertGreater(checked, 2000)

    def test_validate_never_raises_for_deeply_nested_values(self):
        def body(depth):
            return (b'{"snapshot_id":"a","schema_version":1,"published_at":"2026-03-01T03:00:00Z",'
                    b'"sources":{},"files":{},"coverage":{"roles":[],"countries":['
                    + b"[" * depth + b"]" * depth + b"]}}")

        deep = nested(5000)
        places = (("pointer", ()), ("pointer", ("snapshot_id",)), ("jobs", ("jobs",)), ("jobs", JOB),
                  ("facets", ("facets", "role")), ("manifest", ("coverage", "countries", 0)),
                  ("manifest", ("coverage", "roles", 0)), ("manifest", SRC + ("link_origins", 0)),
                  ("jobs", JOB + ("skill_ids", 0)), ("facets", OPT + ("rows", 0)))
        for definition, path in places:
            document = VALID[definition]()
            parent = document
            for step in path[:-1]:
                parent = parent[step]
            if path:
                parent[path[-1]] = deep
            with self.subTest(definition=definition, path=path):
                self.assertTrue(self.schema.validate(definition, document if path else deep))
        low, high, document = 1, sys.getrecursionlimit() + 64, None
        while low <= high:  # deepest document the strict parser accepts from this frame
            middle = (low + high) // 2
            try:
                document = c.strict_loads(body(middle))
                low = middle + 1
            except ContractViolation:
                high = middle - 1
        self.assertIsNotNone(document)
        with self.subTest(case="deepest document strict_loads accepts"):
            self.assertTrue(self.schema.validate("manifest", document))


@unittest.skipUnless(jsonschema, "jsonschema is not installed")
class SchemaDifferential(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        jsonschema.Draft7Validator.check_schema(RAW)
        cls.schema = ContractSchema.load()
        cls.oracle = {name: jsonschema.Draft7Validator(
            {"$ref": f"#/definitions/{name}", "definitions": RAW["definitions"]}) for name in DEFINITIONS}

    def test_SNAP_01_valid_documents_pass_both_validators(self):
        for definition, build in VALID.items():
            self.assertTrue(self.oracle[definition].is_valid(build()), definition)
            self.assertEqual([], self.schema.validate(definition, build()), definition)
            for other in DEFINITIONS:
                if other != definition:
                    self.assertFalse(self.oracle[other].is_valid(build()))
                    self.assertNotEqual([], self.schema.validate(other, build()))

    def test_SNAP_01_explicit_corpus_matches_draft_07(self):
        verdicts = {name: [0, 0] for name in DEFINITIONS}
        for definition, cases in CORPUS.items():
            for path, value, expected in cases:
                document = edited(VALID[definition](), path, value)
                with self.subTest(definition=definition, path=path, value=ascii(value)[:48]):
                    self.assertEqual(document, c.strict_loads(json.dumps(document).encode("utf-8")))
                    self.assertEqual(expected, self.oracle[definition].is_valid(document), "jsonschema")
                    self.assertEqual(expected, self.schema.validate(definition, document) == [], "publisher")
                verdicts[definition][expected] += 1
        self.assertGreaterEqual(sum(map(sum, verdicts.values())), 300)
        for definition, (invalid, valid) in verdicts.items():
            self.assertGreaterEqual(invalid, 30, definition)
            self.assertGreaterEqual(valid, 5, definition)

    def test_SNAP_01_mutation_sweep_matches_draft_07(self):
        disagreements, verdicts = [], [0, 0]
        for definition, build in VALID.items():
            for path, node in nodes(build()):
                for value in replacements(node):
                    document = edited(build(), path, value)
                    self.assertEqual(document, c.strict_loads(json.dumps(document).encode("utf-8")))
                    theirs = self.oracle[definition].is_valid(document)
                    ours = self.schema.validate(definition, document) == []
                    verdicts[theirs] += 1
                    if ours != theirs:
                        disagreements.append((definition, path, ascii(value)[:48], ours, theirs))
        self.assertEqual([], disagreements[:10])
        self.assertGreater(verdicts[0], 1000)
        self.assertGreater(verdicts[1], 60)

    def test_supported_keywords_keep_draft_07_semantics_in_any_position(self):
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(scratch.cleanup)
        path = Path(scratch.name) / "mini.json"
        path.write_text(json.dumps({"definitions": MINI}), encoding="utf-8")
        schema, disagreements, verdicts = ContractSchema.load(path), [], [0, 0]
        for name in MINI:
            oracle = jsonschema.Draft7Validator({"$ref": f"#/definitions/{name}", "definitions": MINI})
            for instance in MINI_INSTANCES:
                ours, theirs = schema.validate(name, instance) == [], oracle.is_valid(instance)
                verdicts[theirs] += 1
                # draft-07 ignores keywords beside $ref; applying them can only refuse more
                if ours != theirs and not (name == "ref sibling" and theirs):
                    disagreements.append((name, ascii(instance), ours, theirs))
        self.assertEqual([], disagreements)
        self.assertGreater(min(verdicts), 300)

    def test_documented_strictness_is_one_sided(self):
        stricter = [
            ("pointer", ("snapshot_id",), SID + "\n"), ("pointer", ("manifest_url",), f"/data/v/{SID}/manifest.json\n"),
            ("pointer", ("published_at",), STAMP + "\n"), ("pointer", ("expires_at",), "2026-03-03T03:00:00Z\n"),
            ("manifest", FILE + ("sha256",), "ab" * 32 + "\n"), ("manifest", FILE + ("url",), f"/data/v/{SID}/jobs.json\n"),
            ("manifest", ("coverage", "countries"), ["GB\n"]), ("manifest", ("coverage", "roles"), ["data_engineer\n"]),
            ("manifest", ("sources",), {"test_publisher\n": source()}),
            ("jobs", JOB + ("country",), "GB\n"), ("jobs", JOB + ("role_id",), "data_engineer\n"),
            ("jobs", JOB + ("mode",), "remote\n"), ("jobs", JOB + ("skill_ids",), ["sql\n"]),
            ("jobs", JOB + ("published_at",), "2026-02-28T23:00:00Z\n"), ("facets", OPT + ("id",), "python\n"),
            ("pointer", ("published_at",), FULLWIDTH), ("pointer", ("expires_at",), ARABIC),
            ("jobs", JOB + ("published_at",), "2026-02-28T23:00:0\u0be6Z"),
            ("manifest", ("published_at",), "\u0662\u0660\u0662\u0666-03-01T03:00:00.250Z"),
            ("pointer", ("schema_version",), 1.0), ("manifest", FILE + ("bytes",), 1234.0),
            ("jobs", JOB + ("row_id",), 0.0), ("facets", OPT + ("rows",), [0.0, 1.0]),
            ("jobs", ("schema_version",), 1.0)]
        for definition, path, value in stricter:
            document = edited(VALID[definition](), path, value)
            with self.subTest(definition=definition, path=path, value=ascii(value)[:40]):
                self.assertTrue(self.oracle[definition].is_valid(document), "jsonschema accepts")
                self.assertNotEqual([], self.schema.validate(definition, document), "publisher refuses")
        for definition, build in VALID.items():
            self.assertTrue(self.oracle[definition].is_valid(build()))
            self.assertEqual([], self.schema.validate(definition, build()))


NODE_ORACLE = r"""
const input = JSON.parse(require("fs").readFileSync(process.argv[2], "utf8"));
const trim = [];
for (let unit = 0; unit <= 0xffff; unit++) if (String.fromCharCode(unit).trim() === "") trim.push(unit);
const astral = input.astral.filter((point) => String.fromCodePoint(point).trim() === "");
const iso = input.millis.map((ms) => new Date(ms).toISOString());
const stamp = new RegExp(input.stamp);
const parsed = input.stamps.map((text) => {
  if (!(text.trim() === text && text.length > 0 && text.length <= 240 && stamp.test(text))) return null;
  const date = new Date(text);
  const same = Number.isFinite(date.getTime())
    && date.toISOString().replace(".000Z", "Z") === text.replace(".000Z", "Z");
  return same ? date.getTime() : null;
});
const matches = input.patterns.map((source) => ["", "u"].map((flags) => {
  const expression = new RegExp(source, flags);
  return input.samples.map((sample) => expression.test(sample));
}));
const lengths = input.samples.map((sample) => sample.length);
const legacy = input.legacy.map(([source, samples]) => samples.map((sample) => new RegExp(source).test(sample)));
process.stdout.write(JSON.stringify({ trim, astral, iso, parsed, matches, lengths, legacy }));
"""


@unittest.skipUnless(NODE, "Node.js is not on PATH")
class EcmaScriptOracle(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        scratch = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        cls.addClassCleanup(scratch.cleanup)
        cls.scratch = Path(scratch.name)
        cls.patterns = sorted({node["pattern"] for _, node in nodes(RAW)
                               if type(node) is dict and type(node.get("pattern")) is str})
        cls.patterns += ["^[$a]+$", r"^a\$$", r"^[\]$]+$", r"^a\.b[.]c$", r"^\d+$", r"^\D+$", "^(a|b)+$"]
        base = ["", "a", "A", "gold_abc", "-a", "a" * 64, "a" * 65, "GB", "gb", "GBR", "adzuna",
                "ADZUNA", "AdZuNa", "remotive", "Remotive", "adzuna2", "xadzuna", "12", "a.b.c",
                "aXb.c", "a$", "]$", "$", "2026-03-01T03:00:00Z", "2026-03-01T03:00:00.250Z",
                "2026-03-01T03:00:00.25Z", "2026-03-01T03:00:00.123456Z", FULLWIDTH, ARABIC,
                "\u0661\u0662", "\uff21\uff22", "https://a.example", "http://a.example",
                "HTTPS://a.example", "/data/v/x/manifest.json", "/data/v/x/manifestXjson",
                "/data/v/x/jobs.json", "/data/v/x/facets.json", "/data/v/x/metrics.json",
                "ab" * 32, "AB" * 32, "g" * 64, "f" * 63, "\U0001f600", "\u212a", "\u017f"]
        cls.samples = base + [text + tail for text in base for tail in ("\n", "\r", "\r\n", "\u2028", "\x00")]
        cls.samples += ["\n" + text for text in base] + [" " + text for text in base]
        cls.millis = [0, 1, 999, 1000, -1, 1772334000250, 1772334000000, -62135596800000,
                      -30610224000001, 253402300799999, 1709251199999, 951782400000, 4102444800000]
        cls.stamps = [*ACCEPTED_STAMPS, *REJECTED_STAMPS]
        cls.result = run_node(cls, NODE_ORACLE, {
            "astral": [0x1D7D8, 0x1F600, 0x10000, 0x10FFFF, 0xE0020], "millis": cls.millis,
            "stamp": RAW["definitions"]["utc"]["pattern"], "stamps": cls.stamps,
            "patterns": cls.patterns, "samples": cls.samples,
            "legacy": [[pattern, list(verdicts)] for pattern, verdicts in PYTHON_ONLY.items()]})

    def test_js_trimmed_agrees_with_string_trim(self):
        self.assertEqual(sorted(JS_TRIM), self.result["trim"])
        self.assertEqual([], self.result["astral"])
        for unit in range(0x10000):
            if c.js_trimmed(chr(unit)) != (unit not in self.result["trim"]):
                self.fail(hex(unit))

    def test_utf16_length_agrees_with_string_length(self):
        self.assertEqual(self.result["lengths"], [c.utf16_length(sample) for sample in self.samples])

    def test_SNAP_06_utc_text_agrees_with_to_iso_string(self):
        self.assertEqual(self.result["iso"], [c.utc_text(ms * 1000) for ms in self.millis])

    def test_SNAP_06_utc_micros_agrees_with_the_reader_timestamp_rule(self):
        accepted = 0
        for text, theirs in zip(self.stamps, self.result["parsed"]):
            try:
                ours = c.utc_micros(text)
            except ContractViolation:
                ours = None
            with self.subTest(text=ascii(text)):
                if text.startswith("0000-"):  # year 0 is outside the publisher's range by design
                    self.assertIsNone(ours)
                else:
                    self.assertEqual(None if theirs is None else theirs * 1000, ours)
            accepted += ours is not None
        self.assertEqual(len(ACCEPTED_STAMPS), accepted)

    def test_python_only_pattern_table_states_the_ecmascript_verdicts(self):
        self.assertEqual([list(verdicts.values()) for verdicts in PYTHON_ONLY.values()], self.result["legacy"])

    def test_schema_patterns_agree_with_ecmascript_regexp(self):
        self.assertGreaterEqual(len(self.patterns), 14)
        for pattern, (plain, unicode_mode) in zip(self.patterns, self.result["matches"]):
            path = self.scratch / "pattern.json"
            path.write_text(json.dumps({"definitions": {"x": {"type": "string", "pattern": pattern}}}),
                            encoding="utf-8")
            schema = ContractSchema.load(path)
            ours = [schema.validate("x", sample) == [] for sample in self.samples]
            with self.subTest(pattern=pattern):
                self.assertEqual(plain, unicode_mode)
                self.assertEqual([], [ascii(sample) for sample, mine, theirs
                                      in zip(self.samples, ours, plain) if mine != theirs][:10])
                self.assertIn(True, plain)
                self.assertIn(False, plain)


if __name__ == "__main__":
    unittest.main()
