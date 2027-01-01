"""Read nightly Jobs and Files metadata only. No compute dependencies."""
import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
from itertools import islice
import json
from pathlib import Path
import re
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_platform.monitoring import (FRESH_HOURS, LATEST, STALE_HOURS, VERSION,
                                      expiry_status, utc, worst)

JOB = "joblens-nightly-snapshot"
MAX_BYTES = 65536
RESULTS = {"SUCCESS", "FAILED", "TIMEDOUT", "CANCELED", "SUCCESS_WITH_FAILURES",
           "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "EXCLUDED", "DISABLED", "MAXIMUM_CONCURRENT_RUNS_REACHED"}


def value(field):
    return getattr(field, "value", field)


def age(now, run):
    """Return hours, or None when this run's start cannot establish an age."""
    start_ms = getattr(run, "start_time", None)
    now_ms = now.timestamp() * 1000
    if type(start_ms) is not int or not 0 < start_ms <= now_ms:
        return None
    return (now_ms - start_ms) / 3_600_000


def alert_count(settings):
    """Number of failure alert addresses, 0 when the configuration cannot be used.

    A blank entry makes the whole list unusable: nobody can tell from here whether the
    remaining addresses still get the mail. Callers report the count, never an address.
    """
    addresses = getattr(getattr(settings, "email_notifications", None), "on_failure", None)
    if not isinstance(addresses, (list, tuple)) or not all(
            isinstance(a, str) and any(c.isprintable() and not c.isspace() for c in a) for a in addresses):
        return 0
    return len(addresses)


TASHKENT = timezone(timedelta(hours=5))


def planned_start(schedule, now):
    """Latest daily start whose grace period has elapsed, in Tashkent."""
    cron = getattr(schedule, "quartz_cron_expression", None)
    match = isinstance(cron, str) and re.fullmatch(r"([0-9]{1,2}) ([0-9]{1,2}) ([0-9]{1,2}) [*] [*] [?]", cron)
    if not match or getattr(schedule, "timezone_id", None) != "Asia/Tashkent":
        return None
    second, minute, hour = map(int, match.groups())
    cutoff = now.astimezone(TASHKENT) - timedelta(minutes=30)
    try:
        planned = cutoff.replace(hour=hour, minute=minute, second=second, microsecond=0)
    except ValueError:
        return None
    if planned > cutoff:
        planned -= timedelta(days=1)
    return planned


def scheduled_start(jobs, job_id, schedule, now):
    planned = planned_start(schedule, now)
    if planned is None:
        return "UNKNOWN", "schedule not understood"
    since = int((planned - timedelta(minutes=1)).timestamp()) * 1000
    runs = jobs.list_runs(job_id=job_id, start_time_from=since)
    for count, run in enumerate(islice(runs, 101), 1):
        if value(getattr(run, "trigger", None)) == "PERIODIC":
            return "OK", "scheduled start found"
        if count > 100:
            return "UNKNOWN", "scheduled start search exceeded 100 runs"
    return "CRITICAL", "scheduled start missing"


def job_checks(jobs, now, expect_paused, add):
    matches = list(islice(jobs.list(name=JOB), 2))
    if len(matches) != 1 or not matches[0].job_id:
        add("UNKNOWN", "job missing or ambiguous")
        return
    job_id = matches[0].job_id
    settings = jobs.get(job_id=job_id).settings
    pause = value(getattr(getattr(settings, "schedule", None), "pause_status", None))
    active = pause == "UNPAUSED"
    if pause not in ("PAUSED", "UNPAUSED"):
        add("UNKNOWN", "schedule unavailable")
    elif active == expect_paused:
        add("CRITICAL", "unexpected schedule " + pause)
    else:
        add("OK", "schedule " + pause)
    if not alert_count(settings):
        add("WARN", "no failure alert address")

    if active:
        try:
            add(*scheduled_start(jobs, job_id, settings.schedule, now))
        except Exception:
            add("UNKNOWN", "Jobs unavailable")
    elif next(iter(jobs.list_runs(job_id=job_id, limit=1)), None) is None:
        add("UNKNOWN", "no runs")
        return
    # A queued run can hide both an older active run and the last completed result.
    for run in jobs.list_runs(job_id=job_id, active_only=True):
        active_age = age(now, run)
        if active_age is None:
            add("UNKNOWN", "active run start unavailable")
        elif active_age > STALE_HOURS:
            add("CRITICAL", "active over limit")
            break
    last = next(iter(jobs.list_runs(job_id=job_id, completed_only=True, limit=1)), None)
    result = value(getattr(getattr(last, "state", None), "result_state", None))
    if result is None:
        details = getattr(getattr(last, "status", None), "termination_details", None)
        result = value(getattr(details, "code", None))
    if result not in RESULTS:
        add("UNKNOWN", "last result unavailable")
    else:
        add("OK" if result == "SUCCESS" else "CRITICAL", "last " + result)


def health_checks(files, now, add):
    with closing(files.download(LATEST).contents) as stream:
        raw = stream.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError
    report = json.loads(raw)
    checks = {c["id"]: c for c in report["checks"]}
    if (report["schema_version"] != VERSION or len(report["checks"]) != 10
            or set(checks) != {f"H{i:02}" for i in range(1, 11)}
            or report["status"] != worst(c["status"] for c in checks.values())):
        raise ValueError
    elapsed = (now - utc(report["evaluated_at"])).total_seconds() / 3600
    if elapsed < 0:
        raise ValueError
    findings = ", ".join(f"{key} {row['status']}" for key, row in checks.items()
                         if row["status"] != "OK")
    add(report["status"], f"health {elapsed:.1f}h old" + (f" ({findings})" if findings else ""))
    if elapsed > FRESH_HOURS:
        add("WARN", "stale health")
    snapshot = checks["H08"]
    if snapshot["status"] == "UNKNOWN":
        add("UNKNOWN", "snapshot unavailable")
    elif snapshot["observed"]["live"] is False:
        add("CRITICAL", "no live snapshot")
    elif snapshot["observed"]["live"] is True:
        remaining = (utc(snapshot["observed"]["expires_at"]) - now).total_seconds() / 3600
        message = (f"snapshot expired {abs(remaining):.1f}h ago" if remaining <= 0
                   else f"snapshot expires in {remaining:.1f}h")
        add(expiry_status(remaining), message)
    else:
        add("UNKNOWN", "snapshot evidence invalid")


def inspect_status(client, now, expect_paused=False):
    findings = []

    def add(level, message):
        findings.append((level, message))

    try:
        job_checks(client.jobs, now, expect_paused, add)
    except Exception:
        add("UNKNOWN", "Jobs unavailable")
    try:
        health_checks(client.files, now, add)
    except Exception:
        add("UNKNOWN", "health file missing or unreadable")
    level = worst(k for k, _ in findings)
    return level, "; ".join(f"{k} {text}" for k, text in findings)


def main(argv=None, factory=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True)
    parser.add_argument("--expect-paused", action="store_true")
    args = parser.parse_args(argv)
    if not args.profile.strip():
        parser.error("a named profile is required")
    try:
        if factory is None:
            from databricks.sdk import WorkspaceClient
            factory = WorkspaceClient
        client = factory(profile=args.profile)
    except Exception:
        print("UNKNOWN client unavailable")
        return 1
    level, text = inspect_status(client, datetime.now(timezone.utc), args.expect_paused)
    print(level, "-", text)
    return {"OK": 0, "WARN": 1, "UNKNOWN": 1, "CRITICAL": 2}[level]


if __name__ == "__main__":
    sys.exit(main())
