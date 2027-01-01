"""Discover literal error emitters in production, independently of the mapping."""
import ast
from pathlib import Path
import re
import unittest

from data_platform.monitoring.health import failure_class


def strings(expr):
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        yield expr.value
    elif isinstance(expr, ast.IfExp):
        yield from strings(expr.body)
        yield from strings(expr.orelse)
    elif isinstance(expr, ast.Dict):
        for item in expr.values:
            yield from strings(item)
    elif isinstance(expr, ast.Call) and isinstance(expr.func, ast.Attribute) and expr.func.attr == "get":
        yield from strings(expr.func.value)
        if len(expr.args) > 1:
            yield from strings(expr.args[1])
    elif isinstance(expr, ast.BoolOp):
        for item in expr.values:
            yield from strings(item)


def codes(source):
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.keyword) and node.arg == "error_code":
            yield from strings(node.value)
        if isinstance(node, ast.Assign):
            for target in node.targets:
                pairs = [(target, node.value)]
                if isinstance(target, ast.Tuple) and isinstance(node.value, ast.Tuple):
                    pairs = zip(target.elts, node.value.elts)
                for left, right in pairs:
                    if ast.unparse(left).split(".")[-1] in ("error_code", "code", "CRITICAL_BRONZE_FAILURE"):
                        yield from strings(right)
        if isinstance(node, ast.Dict):
            for key, val in zip(node.keys, node.values):
                if isinstance(key, ast.Constant) and key.value == "error_code":
                    yield from strings(val)
        if isinstance(node, ast.Call):
            name = ast.unparse(node.func).split(".")[-1]
            pos = {"block_run": 1, "block_manifest_row": 3, "finalize_run": 3,
                   "update_run_status": 2, "BudgetBlockedError": 0}.get(name)
            if pos is not None and len(node.args) > pos:
                yield from strings(node.args[pos])
        if isinstance(node, ast.FunctionDef) and node.name in ("_verdict", "_close_earlier_night"):
            for child in ast.walk(node):
                if isinstance(child, ast.Return) and isinstance(child.value, ast.Tuple):
                    yield from strings(child.value.elts[1])
                if isinstance(child, ast.Assign) and ast.unparse(child.targets[0]) == "reason":
                    yield from strings(child.value)
                if isinstance(child, ast.JoinedStr) and ast.unparse(child).startswith("f'{stage}_"):
                    for part in child.values[1:]:
                        if isinstance(part, ast.FormattedValue):
                            part = part.value
                        for ending in strings(part):
                            for stage in ("bronze", "silver", "gold"):
                                yield stage + "_" + ending.lstrip("_")
    yield from re.findall(r"error_code\s*=\s*'([a-zA-Z0-9_]+)'", source)


class Mapping(unittest.TestCase):
    def test_all_literal_emitters(self):
        base = Path(__file__).resolve().parents[2] / "data_platform"
        found = set()
        for file in base.rglob("*.py"):
            if "monitoring" not in file.parts:
                found.update(codes(file.read_text(encoding="utf-8-sig")))
        self.assertTrue({"gold_not_ready", "HTTP_403_FORBIDDEN", "critical_dq_failure",
                         "PUBLICATION_ERROR", "GOLD_CAPTURE_BLOCKED", "READBACK_MISMATCH"} <= found)
        self.assertEqual({c for c in found if failure_class(c) == "UNCLASSIFIED"}, set())

    def test_new_literal_is_detected(self):
        src = "def _verdict(): return st.FAILED, 'another_code'"
        self.assertEqual(list(codes(src)), ["another_code"])
        self.assertEqual(failure_class("another_code"), "UNCLASSIFIED")

    def test_generated_codes(self):
        cases = {"preflight_blocked:API_ACCESS_not_granted:detail": "PERMISSION",
                 "silver_blocked:INTERNAL_TRANSFORMATION denied: detail": "PERMISSION",
                 "budget_blocked:budget_disabled": "OPERATOR", "INVALID_RESPONSE:invalid_page": "SOURCE",
                 "bronze_checks_not_proven": "EVIDENCE", "silver_unsettled": "INTERRUPTED",
                 "gold_cancelled": "INTERRUPTED", "bronze_partial": "SOURCE",
                 "preflight_blocked:unknown": "UNCLASSIFIED", "gold_future": "UNCLASSIFIED"}
        for code, expected in cases.items():
            self.assertEqual(failure_class(code), expected, code)
