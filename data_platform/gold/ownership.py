"""Non-expiring singleton ownership for the isolated Gold writer.

A committed conditional update on the same pre-existing Delta row arbitrates
all writers. No time-based stealing. Unknown outcomes leave the owner in place.
The guard must be provisioned separately and protected from administrative DDL.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import uuid4

from .context import snapshot_id
from .inputs import isolated, require, table

_current = ContextVar("gold_writer", default=None)


def _target(spark):
    isolated()
    name = table("metadata", "gold_writer_guard")
    info = spark.sql(f"DESCRIBE DETAIL {name}").first()
    require(info.format == "delta" and info.properties.get("delta.isolationLevel") == "Serializable"
            and info.id, "Gold requires a serializable Delta guard")
    return name, info.id


def _read(spark, name):
    rows = spark.sql(f"SELECT resource, generation, owner, run_id, acquired_at FROM {name} LIMIT 2").collect()
    require(len(rows) == 1 and rows[0].resource == "gold" and type(rows[0].generation) is int
            and rows[0].generation >= 0, "Invalid Gold guard singleton")
    row = rows[0]
    require((row.owner is None) == (row.run_id is None) == (row.acquired_at is None),
            "Incomplete owner evidence")
    return row


@dataclass(frozen=True)
class Claim:
    name: str
    table_id: str
    run_id: str
    token: str
    generation: int

    def check(self, spark):
        require(_target(spark) == (self.name, self.table_id), "Guard table changed")
        row = _read(spark, self.name)
        require((row.owner, row.run_id, row.generation) == (self.token, self.run_id, self.generation),
                "Stale or missing Gold ownership")

    def release(self, spark):
        self.check(spark)
        spark.sql(f"""
            UPDATE {self.name} SET owner=NULL, run_id=NULL, acquired_at=NULL
            WHERE resource='gold' AND generation={self.generation}
              AND owner='{self.token}' AND run_id='{self.run_id}'
        """)
        row = _read(spark, self.name)
        require(row.generation > self.generation or
                (row.generation == self.generation and row.owner is None), "Release not confirmed")


def acquire(spark, run_id):
    snapshot_id(run_id)  # canonical UUID only
    name, identity = _target(spark)
    row = _read(spark, name)
    require(row.owner is None, "Gold writer already owned, including interrupted attempts")
    claim = Claim(name, identity, run_id, uuid4().hex, row.generation + 1)
    spark.sql(f"""
        UPDATE {name} SET generation=generation+1, owner='{claim.token}',
          run_id='{run_id}', acquired_at=current_timestamp()
        WHERE resource='gold' AND owner IS NULL AND generation={row.generation}
    """)
    claim.check(spark)
    return claim


def assert_owner(spark, run_id):
    claim = _current.get()
    require(claim is not None and claim.run_id == run_id, "Missing Gold attempt ownership")
    claim.check(spark)


def settled(spark, run_id):
    name, _ = _target(spark)
    return _read(spark, name).run_id != run_id


@contextmanager
def exclusive(spark, run_id):
    claim = acquire(spark, run_id)
    marker = _current.set(claim)
    try:
        yield claim
        # Never release from finally after a crash or an ambiguous write.
        claim.release(spark)
    finally:
        _current.reset(marker)
