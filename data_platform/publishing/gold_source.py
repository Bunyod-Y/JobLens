"""Port through which the publisher reads Gold, and the checks it applies to what it reads.

Only job_explorer and filter_options have an approved public projection.
The five other Gold datasets cannot be requested through this port.
"""
from abc import ABC, abstractmethod
from dataclasses import asdict
from datetime import datetime
import json
import re

from data_platform.gold.context import snapshot_id as gold_snapshot_id  # pure, no Spark

from .canonical import canonical_bytes, epoch_micros, sha256_hex
from .errors import ContractViolation, LineageConflict, PublicationBlocked
from .model import APPROVED_PROJECTIONS, GoldSnapshot

_SHA256 = re.compile(r"[a-f0-9]{64}", re.ASCII)
# The cutoff form Gold itself accepts (gold/context.py).
_CUTOFF = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z", re.ASCII)


class GoldSnapshotSource(ABC):
    @abstractmethod
    def load(self, run_id: str) -> GoldSnapshot:
        """Read the approved projections of a READY Gold snapshot.

        Implementations confirm readiness before and after reading and raise
        PublicationBlocked otherwise. Rows of a snapshot that is not ready
        must never be returned.
        """


def approved_dataset(name: str) -> str:
    """Gold table behind an approved projection. Anything else is refused."""
    if type(name) is not str or name not in APPROVED_PROJECTIONS:
        raise PublicationBlocked(f"no approved public projection named {name!r}")
    return APPROVED_PROJECTIONS[name]


def snapshot_id_for(run_id: str) -> str:
    try:
        return gold_snapshot_id(run_id)
    except (ValueError, TypeError, AttributeError):
        raise PublicationBlocked("run id is not a canonical UUID") from None


def projection_sha256(snapshot: GoldSnapshot) -> str:
    """Digest of the projected rows, independent of any export format."""
    try:
        return sha256_hex(canonical_bytes({
            "jobs": [asdict(card) for card in sorted(snapshot.jobs, key=lambda card: card.row_id)],
            "facets": [asdict(option) for option in sorted(
                snapshot.facets, key=lambda option: (option.facet, option.sort_order, option.value))]}))
    except (ContractViolation, TypeError) as exc:
        raise LineageConflict("Gold rows are not plain contract values") from exc


def check_snapshot(run_id: str, snapshot: GoldSnapshot) -> None:
    """Verify that what was read is the pinned build of exactly this run and scope."""
    lineage = snapshot.lineage
    try:
        pinned = (lineage.run_id == run_id and lineage.snapshot_id == snapshot_id_for(run_id)
                  and type(lineage.inventory_sha256) is str
                  and bool(_SHA256.fullmatch(lineage.inventory_sha256))
                  and type(lineage.context_json) is str and type(lineage.cutoff_us) is int
                  and sha256_hex(lineage.context_json.encode()) == lineage.inventory_sha256)
    except UnicodeEncodeError:
        pinned = False
    if not pinned:
        raise LineageConflict("Gold lineage does not match its pinned inventory digest")
    try:
        context = json.loads(lineage.context_json)
        spec = context["spec"]
        cutoff = _cutoff(spec["as_of_at"])
        pinned = (context["run"], spec["snapshot_id"], spec["source_id"], spec["country_code"],
                  spec["role_id"], cutoff)
        complete = all(context[key] for key in ("pins", "identities", "grants", "barrier"))
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        raise LineageConflict("Gold inventory context is unreadable") from None
    if not complete or pinned != (run_id, lineage.snapshot_id, lineage.source_id,
                                  lineage.country_code, lineage.role_id, lineage.cutoff_us):
        raise LineageConflict("Gold lineage fields disagree with the pinned inventory")
    for card in snapshot.jobs:
        if (card.source, card.country, card.role_id) != (
                lineage.source_id, lineage.country_code, lineage.role_id):
            raise LineageConflict("a Gold row lies outside the snapshot scope")
        if type(card.published_at_us) is not int or card.published_at_us > lineage.cutoff_us:
            raise LineageConflict("a Gold row has no valid instant at or before the snapshot cutoff")


def _cutoff(text):
    if type(text) is not str or not _CUTOFF.fullmatch(text):
        raise ValueError("not a Gold cutoff")
    return epoch_micros(datetime.fromisoformat(text.replace("Z", "+00:00")))
