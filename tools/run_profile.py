"""Profile a saved Jobs run and Query History export, entirely offline.

Usage: python tools/run_profile.py RUN.json HISTORY.json

Rows are per task attempt. Waiting is the union of statement intervals, so
parallel reads count once. Statement time sums durations for comparison with
the original assessment. Processing sums task_total_time_ms (worker time,
not elapsed time). Unknown metrics are null. No query text or IDs are emitted.
"""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import re


def number(value):
    if type(value) is int and value >= 0:
        return value
    return None


def interval(query):
    start = number(query.get("query_start_time_ms"))
    end = number(query.get("query_end_time_ms") or query.get("execution_end_time_ms"))
    if start is None:
        return None
    if end is None and number(query.get("duration")) is not None:
        end = start + query["duration"]
    if end is None or end < start:
        return None
    return start, end


def waiting(queries):
    spans = [interval(q) for q in queries]
    if None in spans:
        return None
    elapsed = end = 0
    for left, right in sorted(spans):
        elapsed += max(0, right - max(left, end))
        end = max(end, right)
    return elapsed


def total(values):
    result = 0
    for value in values:
        if number(value) is None:
            return None
        result += value
    return result


def profile(run, history):
    if isinstance(history, dict):
        history = history["res"]
    if not isinstance(history, list) or not isinstance(run["tasks"], list):
        raise ValueError
    tasks = sorted(run["tasks"], key=lambda t: t.get("start_time") or 0)
    task_ids = {str(t["run_id"]) for t in tasks}
    if len(task_ids) != len(tasks) or "None" in task_ids:
        raise ValueError
    grouped = defaultdict(list)
    unmatched = 0
    for q in history:
        job = (q.get("query_source") or {}).get("job_info") or {}
        key = str(job.get("job_task_run_id"))
        if key in task_ids:
            grouped[key].append(q)
        else:
            unmatched += 1

    rows = []
    for t in tasks:
        queries = grouped[str(t["run_id"])]
        name = t["task_key"]
        rows.append({
            "task": name if re.fullmatch(r"[A-Za-z0-9_-]{1,100}", name) else "redacted",
            "attempt": number(t.get("attempt_number", 0)),
            "startup_ms": number(t.get("setup_duration")),
            "run_ms": number(t.get("execution_duration")),
            "statements": len(queries),
            "waiting_ms": waiting(queries),
            "statement_ms": total(q.get("duration") for q in queries),
            "processing_ms": total((q.get("metrics") or {}).get("task_total_time_ms") for q in queries),
            "bytes_read": total((q.get("metrics") or {}).get("read_bytes") for q in queries),
        })
    return {"tasks": rows, "unattributed_statements": unmatched}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run", type=Path)
    parser.add_argument("history", type=Path)
    args = parser.parse_args(argv)
    try:
        report = profile(json.loads(args.run.read_text(encoding="utf-8-sig")),
                         json.loads(args.history.read_text(encoding="utf-8-sig")))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        parser.error("cannot read saved run or query history")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
