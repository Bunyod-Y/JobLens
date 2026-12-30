"""Strict draft-07 validation against the repository's public snapshot schema.

The schema file in contracts/ is the export allowlist and stays the single
source of truth: nothing here restates its rules. Only the keywords that
schema uses are implemented, and loading refuses any other keyword, so a
contract change can never be silently ignored by an older validator.
"""
import json
from pathlib import Path
import re

from .canonical import canonical_bytes
from .errors import ContractViolation

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "contracts" / "public-snapshot-v1.schema.json"

_ANNOTATIONS = {"$schema", "title", "format"}
_FORMATS = {"date-time", "uri"}  # annotation only in draft-07; real checks live in the exporter
_KEYWORDS = _ANNOTATIONS | {
    "definitions", "$ref", "type", "const", "pattern", "minLength", "maxLength",
    "minimum", "maximum", "required", "properties", "additionalProperties", "propertyNames",
    "items", "minItems", "uniqueItems", "anyOf", "allOf", "oneOf", "not"}
_TYPES = {
    "string": lambda v: type(v) is str,
    "integer": lambda v: type(v) is int,
    "null": lambda v: v is None,
    "object": lambda v: type(v) is dict,
    "array": lambda v: type(v) is list,
}
# Only escapes that mean the same in ECMAScript and Python: \d, \D and escaped punctuation.
_SAFE_ESCAPES = frozenset("dD.\\/^$|?*+()[]{}-")
# Groups other than (?:...), an empty class, an open-ended {,n} and possessive
# quantifiers (a quantifier followed by +) differ or do not exist in ECMAScript.
_UNSUPPORTED_PATTERN = re.compile(r"\(\?[^:]|\[\]|\[\^\]|\{,|[*+?}]\+")


def _pattern(source):
    """Translate an ECMAScript pattern. Python '$' also matches before a final newline."""
    if type(source) is not str or _UNSUPPORTED_PATTERN.search(source):
        raise ContractViolation("schema pattern uses an unsupported construct")
    out, in_class, index = [], False, 0
    while index < len(source):
        char = source[index]
        if char == "\\":
            if source[index + 1:index + 2] not in _SAFE_ESCAPES or index + 1 >= len(source):
                raise ContractViolation("schema pattern uses an unsupported construct")
            out.append(source[index:index + 2])
            index += 2
            continue
        if char == "[":
            in_class = True
        elif char == "]":
            in_class = False
        if char == "." and not in_class:  # ECMAScript and Python exclude different line ends
            raise ContractViolation("schema pattern uses an unsupported construct")
        out.append(r"\Z" if char == "$" and not in_class else char)
        index += 1
    try:
        return re.compile("".join(out), re.ASCII)
    except re.error:
        raise ContractViolation("schema pattern does not compile") from None


def _same(left, right):
    try:
        return canonical_bytes(left) == canonical_bytes(right)
    except ContractViolation:
        return False


class ContractSchema:
    def __init__(self, document):
        if type(document) is not dict or type(document.get("definitions")) is not dict:
            raise ContractViolation("schema has no definitions")
        self._definitions = document["definitions"]
        self._patterns = {}
        self._prepare(document)

    @classmethod
    def load(cls, path: Path = SCHEMA_PATH):
        try:
            return cls(json.loads(Path(path).read_text(encoding="utf-8")))
        except (OSError, ValueError) as exc:
            raise ContractViolation("public snapshot schema is unreadable") from exc

    def _prepare(self, node):
        if type(node) is not dict:
            raise ContractViolation("schema node is not an object")
        unknown = set(node) - _KEYWORDS
        if unknown:
            raise ContractViolation(f"unsupported schema keyword: {sorted(unknown)[0]}")
        if "format" in node and node["format"] not in _FORMATS:
            raise ContractViolation("unsupported schema format")
        shapes = {"definitions": dict, "properties": dict, "required": list, "anyOf": list,
                  "allOf": list, "oneOf": list, "uniqueItems": bool, "minLength": int,
                  "maxLength": int, "minimum": int, "maximum": int, "minItems": int}
        if any(name in node and type(node[name]) is not shape for name, shape in shapes.items()):
            raise ContractViolation("schema keyword has an unsupported value")
        if "type" in node and (type(node["type"]) is not str or node["type"] not in _TYPES):
            raise ContractViolation("unsupported schema type")
        if "$ref" in node:
            self._resolve(node["$ref"])
        if "pattern" in node:
            self._patterns[node["pattern"]] = _pattern(node["pattern"])
        for key in ("definitions", "properties"):
            for child in node.get(key, {}).values():
                self._prepare(child)
        for key in ("items", "propertyNames", "not"):
            if key in node:
                self._prepare(node[key])
        if type(node.get("additionalProperties")) is dict:
            self._prepare(node["additionalProperties"])
        elif type(node.get("additionalProperties", True)) is not bool:
            raise ContractViolation("unsupported additionalProperties")
        for key in ("anyOf", "allOf", "oneOf"):
            for child in node.get(key, ()):
                self._prepare(child)

    def _resolve(self, ref):
        prefix = "#/definitions/"
        name = ref[len(prefix):] if type(ref) is str and ref.startswith(prefix) else None
        if name not in self._definitions:
            raise ContractViolation("unsupported schema reference")
        return self._definitions[name]

    def _definition(self, name):
        if type(name) is not str:
            raise ContractViolation("unsupported schema reference")
        return self._resolve("#/definitions/" + name)

    def properties(self, definition: str) -> frozenset:
        return frozenset(self._definition(definition).get("properties", {}))

    def validate(self, definition: str, instance) -> list:
        """Problems as '<path>: <rule>' without instance values. Empty means valid."""
        problems = []
        try:
            self._validate(self._definition(definition), instance, "$", problems)
        except RecursionError:
            problems.append("$: value is nested too deeply")
        return problems

    def _valid(self, node, value):
        problems = []
        self._validate(node, value, "$", problems)
        return not problems

    def _validate(self, node, value, path, problems):
        def fail(rule):
            problems.append(f"{path}: {rule}")

        if value is not None and type(value) not in (dict, list, str, int, bool):
            fail("not a JSON value this contract allows")  # floats included
            return
        if "$ref" in node:
            self._validate(self._resolve(node["$ref"]), value, path, problems)
        if "type" in node and not _TYPES[node["type"]](value):
            fail(f"expected {node['type']}")
            return
        if "const" in node and not (type(value) is type(node["const"]) and _same(value, node["const"])):
            fail("const")
        if type(value) is str:
            if "minLength" in node and len(value) < node["minLength"]:
                fail("minLength")
            if "maxLength" in node and len(value) > node["maxLength"]:
                fail("maxLength")
            if "pattern" in node and not self._patterns[node["pattern"]].search(value):
                fail("pattern")
        if type(value) is int:
            if "minimum" in node and value < node["minimum"]:
                fail("minimum")
            if "maximum" in node and value > node["maximum"]:
                fail("maximum")
        if type(value) is list:
            if "minItems" in node and len(value) < node["minItems"]:
                fail("minItems")
            if node.get("uniqueItems"):
                try:
                    unique = len({canonical_bytes(item) for item in value}) == len(value)
                except ContractViolation:
                    unique = False
                if not unique:
                    fail("uniqueItems")
            if "items" in node:
                for index, item in enumerate(value):
                    self._validate(node["items"], item, f"{path}[{index}]", problems)
        if type(value) is dict:
            declared = node.get("properties", {})
            for name in node.get("required", ()):
                if name not in value:
                    problems.append(f"{path}.{name}: required")
            extra = node.get("additionalProperties", True)
            for name, item in value.items():
                if "propertyNames" in node and not self._valid(node["propertyNames"], name):
                    fail("propertyNames")
                if name in declared:
                    self._validate(declared[name], item, f"{path}.{name}", problems)
                elif extra is False:
                    fail("additionalProperties")
                elif type(extra) is dict:
                    self._validate(extra, item, f"{path}.{name}", problems)
        if "allOf" in node and not all(self._valid(option, value) for option in node["allOf"]):
            fail("allOf")
        if "anyOf" in node and not any(self._valid(option, value) for option in node["anyOf"]):
            fail("anyOf")
        if "oneOf" in node and sum(self._valid(option, value) for option in node["oneOf"]) != 1:
            fail("oneOf")
        if "not" in node and self._valid(node["not"], value):
            fail("not")
