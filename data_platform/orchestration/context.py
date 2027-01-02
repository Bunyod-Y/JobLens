"""Execution identity, validated parameters and derived Gold dates. No Spark, no I/O.

Every identity is a pure function of the job parameters, so a retry, a repair or
a second start of the same night always addresses the same rows.
"""
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import re
from uuid import NAMESPACE_URL, UUID, uuid5

from data_platform.config import settings
from .termination import canonical_job_run_id

PIPELINE = "nightly_snapshot"
STAGES = ("bronze", "silver", "gold")
SCHEDULED = "scheduled"
# Asia/Tashkent has no daylight saving time. A fixed offset needs no zone database.
SCHEDULE_OFFSET = timedelta(hours=5)

# At 22:00 UTC a 7-day window cannot cover 7 whole UTC days, so Bronze fetches 8.
LOOKBACK_DAYS = 8
PERIOD_DAYS = 7
# Gold rejects a scope whose rows carry different dictionary versions, and Silver
# reclassifies only changed postings. A new version needs a full Silver rebuild first.
DICTIONARY_VERSION = 1
# Longer than the 24-hour cadence: a night that finishes later than the one before
# must not leave a gap without listings.
SNAPSHOT_TTL = timedelta(hours=30)

_NAMESPACE = uuid5(NAMESPACE_URL, "joblens/pipeline-execution/v1")
_LABEL = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
_COMMIT = re.compile(r"[0-9a-f]{40}")


class InvalidParameters(ValueError):
    """The job was started with parameters this pipeline does not accept."""


class ScopeNotConfigured(InvalidParameters):
    """The scope is retired or was never configured. Nothing of it may be started or finished."""


@dataclass(frozen=True)
class Scope:
    source_id: str
    country_code: str
    role_id: str
    role_alias: str
    page_size: int
    budget_identity: str
    generator_version: int  # of synthetic.py: recovery must re-derive the same postings
    lookback_days: int = LOOKBACK_DAYS
    dictionary_version: int = DICTIONARY_VERSION

    @property
    def scope_id(self):
        return f"{self.source_id}:{self.country_code}:{self.role_id}"

    def digest(self):
        """Everything a recovered run must find unchanged."""
        return sha256(json.dumps(asdict(self), sort_keys=True).encode()).hexdigest()


# One role per country: Gold treats a later Bronze run of another role in the same
# source and country as a competing write. "mock" is not used by the test suites.
# A process sees only the scopes of its own environment.
SCOPES = {scope.scope_id: scope for scope in {
    "test": (Scope("mock", "GB", "data_engineer", "Data Engineer", 20, "nightly", 1),),
    # Dictionary version 2 also finds the role inside longer titles.
    "production": (Scope("adzuna", "GB", "data_engineer", "Data Engineer", 50,
                         "adzuna-shared-account", 1, lookback_days=30, dictionary_version=2),),
}[settings.ENVIRONMENT]}
# Scopes that ran before and were removed from SCOPES. Move a scope here instead of only
# deleting it: its unfinished nights then stop the pipeline with a clear reason. To settle
# them, configure the scope again, finish or repair the night, then retire it.
RETIRED_SCOPES = frozenset()


def configured_scope(scope_id):
    if scope_id in RETIRED_SCOPES:  # wins even if someone configures it again by mistake
        raise ScopeNotConfigured(f"scope {scope_id} is retired")
    if scope_id not in SCOPES:
        raise ScopeNotConfigured("unknown scope: not configured in this environment")
    return SCOPES[scope_id]


@dataclass(frozen=True)
class Execution:
    """One logical night. ``generation`` replaces stages that ended without success."""
    scope: Scope
    logical_date: date
    label: str
    generation: int
    job_run_id: str
    code_commit: str

    @property
    def execution_id(self):
        return str(uuid5(_NAMESPACE, "|".join(
            (PIPELINE, self.scope.scope_id, self.logical_date.isoformat(), self.label))))

    @property
    def run_mode(self):
        return "SCHEDULED" if self.label == SCHEDULED else "MANUAL"


def stage_run_id(execution_id, stage, generation):
    if stage not in STAGES or type(generation) is not int or generation < 0:
        raise ValueError("unknown stage or generation")
    return str(uuid5(UUID(execution_id), f"{stage}|{generation}"))


def parse_execution(*, scope, logical_date, label, generation, job_run_id, code_commit):
    """Validate the text parameters of a job run. Nothing here can enable a safety switch."""
    configured = configured_scope(scope)
    try:
        day = date.fromisoformat(logical_date)
        if day.isoformat() != logical_date:
            raise ValueError
    except (TypeError, ValueError):
        raise InvalidParameters("logical_date must be YYYY-MM-DD") from None
    if not isinstance(label, str) or not _LABEL.fullmatch(label):
        raise InvalidParameters("label must be 1-32 characters of a-z, 0-9, _ or -")
    if not isinstance(generation, str) or not re.fullmatch(r"0|[1-9][0-9]?", generation):
        raise InvalidParameters("generation must be a number from 0 to 99")
    if not canonical_job_run_id(job_run_id):
        raise InvalidParameters("job_run_id must be the numeric id of the job run")
    if not isinstance(code_commit, str) or not _COMMIT.fullmatch(code_commit):
        raise InvalidParameters("code_commit must be a full Git commit id")
    return Execution(configured, day, label, int(generation), job_run_id, code_commit)


def require_current(execution, now):
    """Refuse to *start* a night that is not today or yesterday in Tashkent.

    Bronze always fetches a window that ends now. An older date would name a night
    whose data this run cannot fetch any more.
    """
    today = (now.astimezone(timezone.utc) + SCHEDULE_OFFSET).date()
    if execution.logical_date not in (today, today - timedelta(days=1)):
        raise InvalidParameters("a new execution must be for today or yesterday (Asia/Tashkent)")


def gold_dates(bronze_started_us):
    """Cutoff and reporting period of a Bronze run, as BuildSpec text.

    The cutoff is the exact start of the Bronze run: coverage needs a window end that
    is not after the cutoff, and every observation of the run carries that instant.
    The period is the last PERIOD_DAYS complete UTC days before it.
    """
    if type(bronze_started_us) is not int:
        raise ValueError("Bronze start must be epoch microseconds")
    cutoff = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=bronze_started_us)
    end = cutoff.date()
    return {"as_of_at": cutoff.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "period_start": (end - timedelta(days=PERIOD_DAYS)).isoformat(),
            "period_end": end.isoformat()}
