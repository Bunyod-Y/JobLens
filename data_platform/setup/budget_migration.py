"""Explicit schema-only migration. Run with writers drained, one approved table at a time."""
import re


def migrate(spark, table: str) -> bool:
    """Return True only when this invocation added the column. Never backfill ownership."""
    if table not in ("joblens.test.metadata_api_request_budget",
                     "joblens.metadata.api_request_budget") and not re.fullmatch(
            r"joblens\.test\.budget_probe_[0-9a-f]{32}", table):
        raise ValueError("unexpected budget table")

    def present():
        fields = [f for f in spark.table(table).schema.fields if f.name.lower() == "attempt_states"]
        if not fields:
            return False
        if (len(fields) != 1 or fields[0].name != "attempt_states" or
                fields[0].dataType.simpleString() != "map<string,string>" or not fields[0].nullable):
            raise RuntimeError("incompatible attempt_states schema")
        return True

    if present():
        return False
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (attempt_states MAP<STRING, STRING>)").collect()
    if not present():
        raise RuntimeError("migration not confirmed")
    return True
