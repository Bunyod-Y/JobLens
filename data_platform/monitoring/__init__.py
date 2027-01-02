"""Shared, compute-free operational health contract."""
from datetime import datetime, timezone

from data_platform.config.settings import ENVIRONMENT

VERSION = 1
VOLUME = f"/Volumes/joblens/{'test' if ENVIRONMENT == 'test' else 'metadata'}/operational_health"
CHANNEL = "test" if ENVIRONMENT == "test" else "public"  # of publication records
LATEST = VOLUME + "/latest.json"
LEVELS = ("OK", "UNKNOWN", "WARN", "CRITICAL")
STALE_HOURS = 6
FRESH_HOURS = 26
CRITICAL_HOURS = 50
EXPIRY_HOURS = 6
DURATION_MINUTES = 30


def worst(statuses):
    return max(statuses, key=LEVELS.index, default="UNKNOWN")


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("timezone required")
    return value.astimezone(timezone.utc)


def iso(value):
    return utc(value).isoformat().replace("+00:00", "Z")


def expiry_status(hours):
    return "CRITICAL" if hours <= 0 else "WARN" if hours < EXPIRY_HOURS else "OK"
