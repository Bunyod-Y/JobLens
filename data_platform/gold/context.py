"""Immutable build parameters. Dates are ISO UTC calendar boundaries."""
from dataclasses import dataclass, replace
from datetime import date, datetime, timezone
import re
from uuid import UUID

from data_platform.config import settings

# Synthetic and real postings never meet: each environment builds only its own sources.
SOURCES = {"test": ("mocksource", "mock", "test_publisher"), "production": ("adzuna",)}


def snapshot_id(run_id):
    if str(UUID(run_id)) != run_id:
        raise ValueError("Use a canonical UUID")
    return "gold_" + UUID(run_id).hex


@dataclass(frozen=True)
class BuildSpec:
    bronze_run_id: str
    silver_run_id: str
    as_of_at: str
    period_start: str
    period_end: str
    dictionary_version: int
    source_id: str = "mocksource"
    country_code: str = "GB"
    role_id: str = "data_engineer"
    planned_pages: int | None = None
    source_reported_total: int | None = None
    stable_total: bool | None = None
    snapshot_id: str = ""

    @property
    def scope_id(self):
        return f"{self.source_id}:{self.country_code}:{self.role_id}"

    @property
    def cutoff(self):
        return datetime.fromisoformat(self.as_of_at.replace("Z", "+00:00"))

    def bind(self, run_id):
        sid = snapshot_id(run_id)
        if self.snapshot_id not in ("", sid):
            raise ValueError("Conflicting snapshot")
        if self.source_id not in SOURCES[settings.ENVIRONMENT]:
            raise ValueError("Only isolated mock sources are allowed in test, only real ones in production")
        if not re.fullmatch("[A-Z]{2}", self.country_code) or not re.fullmatch(
                "[A-Za-z0-9][A-Za-z0-9_-]{0,63}", self.role_id) or self.role_id in ("silver", "gold"):
            raise ValueError("Invalid scope")
        if (not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z", self.as_of_at)
                or self.cutoff.tzinfo != timezone.utc):
            raise ValueError("Expected UTC cutoff")
        if (any(date.fromisoformat(d).isoformat() != d for d in (self.period_start, self.period_end))
                or not date.fromisoformat(self.period_start) < date.fromisoformat(self.period_end) <= self.cutoff.date()):
            raise ValueError("Use a complete half-open UTC reporting period")
        if type(self.dictionary_version) is not int or self.dictionary_version < 1:
            raise ValueError("Invalid dictionary version")
        if not self.bronze_run_id or not self.silver_run_id or len({
                run_id, self.bronze_run_id, self.silver_run_id}) != 3:
            raise ValueError("Expected distinct run IDs")
        for count in (self.planned_pages, self.source_reported_total):
            if count is not None and (type(count) is not int or count < 0):
                raise ValueError("Invalid plan evidence")
        if self.stable_total is not None and type(self.stable_total) is not bool:
            raise ValueError("Invalid total stability flag")
        return replace(self, snapshot_id=sid)
