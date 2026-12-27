"""Isolated v2 Skill Matching Policy (Phase 6F-B).

Implements the Driver-approved target semantics WITHOUT modifying existing
dictionary version 1 behavior in data_platform/silver/skill_extractor.py:

  1. Longest-span-first, non-overlapping direct alias matching with character
     word boundaries (^|[^a-z0-9]) ... ($|[^a-z0-9]).
     Tie-break order: longest span DESC, matching_priority DESC, start offset
     ASC, skill_id ASC, normalized_alias ASC (100% deterministic).
  2. Explicit, metadata-driven parent-skill rollups (parent_skill_id mapping,
     cycle-safe transitive closure). Equivalent aliases of a child skill
     produce IDENTICAL skill sets (e.g., 'ADF' == 'Azure Data Factory' ->
     {azure, azure_data_factory}; 'Amazon S3' == 'AWS S3' -> {amazon_s3, aws}).
  3. 'SQL Server' / 'Microsoft SQL Server' / 'MSSQL' do NOT imply the 'sql'
     language skill. Independent explicit 'SQL' mentions outside the
     'sql server' span DO still match 'sql'.
  4. Evidence preservation: each output skill distinguishes DIRECT vs
     PARENT_ROLLUP origin (matched_aliases retains direct alias text;
     rolled_up_from records child skill IDs).

IMPORTANT: No metadata DDL migration or dictionary v1 reinterpretation is
performed here. Rollout requires Driver approval of the dictionary v2
migration plan reported in Phase 6F-B.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Iterable, Mapping

# Candidate explicit parent-skill edges for a future dictionary_version >= 2
# (NOT applied to dictionary_version 1 or seeded production metadata).
PROPOSED_V2_PARENT_MAP: dict[str, str] = {
    "amazon_s3": "aws",
    "redshift": "aws",
    "amazon_kinesis": "aws",
    "azure_data_factory": "azure",
    "synapse": "azure",
    "event_hubs": "azure",
    "adls": "azure",
    "microsoft_fabric": "azure",
    "bigquery": "gcp",
}


@dataclass(frozen=True)
class AliasRule:
    skill_id: str
    alias: str
    normalized_alias: str
    matching_priority: int = 1


@dataclass(frozen=True)
class SpanMatch:
    skill_id: str
    alias: str
    normalized_alias: str
    start: int
    end: int
    matching_priority: int


def normalize_text(title: str | None, description: str | None) -> str:
    """Collapse internal whitespace and lowercase combined title + description."""
    parts = [p.strip() for p in (title or "", description or "") if p and p.strip()]
    return re.sub(r"\s+", " ", " ".join(parts)).lower()


def rules_from_dictionary_json(dictionary: Mapping) -> list[AliasRule]:
    """Build deterministic AliasRule list from skill_dictionary.json shape."""
    rules: list[AliasRule] = []
    for skill in dictionary["skills"]:
        sid = skill["skill_id"]
        for alias in skill["aliases"]:
            norm = alias.strip().lower()
            rules.append(
                AliasRule(
                    skill_id=sid,
                    alias=alias,
                    normalized_alias=norm,
                    matching_priority=len(norm.split()),
                )
            )
    return rules


def _validate_parent_map(parent_map: Mapping[str, str]) -> None:
    """Fail closed on self-loops or cycles in metadata parent_skill_id edges."""
    for start in parent_map:
        visited: set[str] = set()
        curr: str | None = start
        while curr is not None:
            if curr in visited:
                raise ValueError(f"Cycle detected in parent_skill_id map involving {curr!r}")
            visited.add(curr)
            curr = parent_map.get(curr)


def find_non_overlapping_direct_matches(
    text: str, rules: Iterable[AliasRule]
) -> list[SpanMatch]:
    """Find longest-span-first non-overlapping word-bounded alias matches."""
    if not text:
        return []
    candidates: list[SpanMatch] = []
    for rule in rules:
        norm = rule.normalized_alias
        if not norm:
            continue
        pattern = re.compile(r"(?<![a-z0-9])" + re.escape(norm) + r"(?![a-z0-9])")
        for m in pattern.finditer(text):
            candidates.append(
                SpanMatch(
                    skill_id=rule.skill_id,
                    alias=rule.alias,
                    normalized_alias=norm,
                    start=m.start(),
                    end=m.end(),
                    matching_priority=rule.matching_priority,
                )
            )
    # Longest span first, then priority DESC, earliest offset, deterministic id/alias.
    candidates.sort(
        key=lambda c: (
            -(c.end - c.start),
            -c.matching_priority,
            c.start,
            c.skill_id,
            c.normalized_alias,
        )
    )
    accepted: list[SpanMatch] = []
    for cand in candidates:
        if any(not (cand.end <= a.start or cand.start >= a.end) for a in accepted):
            continue
        accepted.append(cand)
    accepted.sort(key=lambda c: (c.start, c.skill_id, c.normalized_alias))
    return accepted


def match_posting_skills(
    title: str | None,
    description: str | None,
    rules: Iterable[AliasRule],
    parent_map: Mapping[str, str] | None = None,
) -> list[dict]:
    """Match skills under the approved v2 policy with explicit rollup provenance.

    Returns a sorted list of dicts per skill_id:
      {
        "skill_id": str,
        "matched_aliases": list[str],   # direct alias strings (empty if rollup-only)
        "match_sources": list[str],     # subset of ["DIRECT", "PARENT_ROLLUP"]
        "rolled_up_from": list[str],    # child skill_ids triggering this parent rollup
      }
    """
    parents = dict(parent_map or {})
    _validate_parent_map(parents)

    norm_text = normalize_text(title, description)
    spans = find_non_overlapping_direct_matches(norm_text, rules)

    aliases_by_skill: dict[str, set[str]] = defaultdict(set)
    sources_by_skill: dict[str, set[str]] = defaultdict(set)
    rolled_from: dict[str, set[str]] = defaultdict(set)

    direct_skills: set[str] = set()
    for sp in spans:
        direct_skills.add(sp.skill_id)
        aliases_by_skill[sp.skill_id].add(sp.alias)
        sources_by_skill[sp.skill_id].add("DIRECT")

    # Apply explicit transitive parent rollups.
    for child in sorted(direct_skills):
        curr = parents.get(child)
        immediate = child
        while curr is not None:
            sources_by_skill[curr].add("PARENT_ROLLUP")
            rolled_from[curr].add(immediate)
            immediate = curr
            curr = parents.get(curr)

    all_ids = sorted(sources_by_skill)
    return [
        {
            "skill_id": sid,
            "matched_aliases": sorted(aliases_by_skill[sid]),
            "match_sources": sorted(sources_by_skill[sid]),
            "rolled_up_from": sorted(rolled_from[sid]),
        }
        for sid in all_ids
    ]
