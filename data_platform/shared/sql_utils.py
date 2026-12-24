"""JobLens reusable SQL file utilities (Phase 4).

Two responsibilities, both proven during Phase 3 provisioning:

1. Quote-aware statement splitting. A naive split on ';' breaks on semicolons inside
   SQL string literals (Phase 3 found 19 such COMMENT strings). The splitter honours
   SQL '' escaping.

2. Idempotent DDL execution against production or its test twin. Test tables are
   generated from the SAME file by prefix substitution (joblens.<layer>. ->
   joblens.test.<layer>_) - there is exactly one schema definition, never two.
   DELTA_CONSTRAINT_ALREADY_EXISTS is a safe no-op (constraints already applied).

Runtime note (verified Phase 3): this Spark runtime rejects inline CHECK constraints
inside CREATE TABLE bodies (ONLY_PRIMARY_KEY_AND_FOREIGN_KEY_CONSTRAINTS_SUPPORTED)
but enforces ALTER TABLE ... ADD CONSTRAINT, so setup files keep constraints in a
trailing CONSTRAINTS SECTION.
"""

from pathlib import Path


def split_statements(text: str):
    """Split SQL text on ';', ignoring semicolons inside '...' literals (with ''
    escapes), inside -- line comments, and inside /* */ block comments.
    Comment-only fragments are dropped (not executed)."""
    statements, buf = [], []
    in_string = False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if in_string:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and text[i + 1] == "'":
                    buf.append("'")
                    i += 1
                else:
                    in_string = False
        else:
            nxt = text[i + 1] if i + 1 < n else ""
            if ch == "-" and nxt == "-":
                while i < n and text[i] != "\n":   # line comment: copy verbatim
                    buf.append(text[i])
                    i += 1
                continue
            if ch == "/" and nxt == "*":           # block comment: copy verbatim
                buf.append(ch)
                buf.append(nxt)
                i += 2
                while i < n:
                    buf.append(text[i])
                    if text[i] == "*" and i + 1 < n and text[i + 1] == "/":
                        buf.append("/")
                        i += 1
                        break
                    i += 1
                continue
            if ch == "'":
                in_string = True
                buf.append(ch)
            elif ch == ";":
                stmt = "".join(buf).strip()
                if stmt and any(not ln.lstrip().startswith("--")
                                for ln in stmt.splitlines()):
                    statements.append(stmt)
                buf = []
            else:
                buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail and any(not ln.lstrip().startswith("--") for ln in tail.splitlines()):
        statements.append(tail)
    return statements


def layer_prefixes(layer: str):
    """(production_prefix, test_prefix) for a layer, following the resolver convention
    joblens.test.<layer>_<table>."""
    return f"joblens.{layer}.", f"joblens.test.{layer}_"


def run_sql_file(path, layer: str, target: str = "production", spark=None):
    """Execute a setup SQL file against production tables or their test twins.

    target='production' runs the file as-is; target='test' substitutes the layer prefix
    first. Returns a per-statement report: status 'executed' or 'exists' (constraint
    already present - idempotent no-op). Any other failure propagates.
    """
    from pyspark.sql import SparkSession

    spark = spark or SparkSession.getActiveSession()
    prod_prefix, test_prefix = layer_prefixes(layer)
    text = Path(path).read_text(encoding="utf-8")
    if target == "test":
        text = text.replace(prod_prefix, test_prefix)
    elif target != "production":
        raise ValueError(f"unknown target {target!r} (expected 'production' or 'test')")

    report = []
    for stmt in split_statements(text):
        head = " ".join(stmt.split())[:72]
        try:
            spark.sql(stmt)
            report.append({"statement": head, "status": "executed"})
        except Exception as exc:  # noqa: BLE001 - classified below
            if "DELTA_CONSTRAINT_ALREADY_EXISTS" in str(exc):
                report.append({"statement": head, "status": "exists"})
            else:
                raise
    return report
