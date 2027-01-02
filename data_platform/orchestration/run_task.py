"""Entry point of every task of the nightly job (Databricks Python script task).

The bundle deploys the repository layout as files, because the publisher finds
its contract schema by repository path. The root is therefore a parameter.
"""
import argparse
import json
import os
import sys


def _arguments(argv):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("task")
    for name in ("repo-root", "scope", "logical-date", "label", "generation", "job-run-id", "code-commit"):
        parser.add_argument(f"--{name}", required=True)
    return parser.parse_args(argv)


def session():
    """A Spark session with the exact time zone name Gold requires; serverless has Etc/UTC."""
    from pyspark.sql import SparkSession
    from data_platform.gold.inputs import isolated
    isolated()  # refuse before touching Spark unless the safety switches fit the environment
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def _enter_environment(scope):
    """Real sources run only in production, synthetic ones only in test. Decided before any import."""
    environment = "production" if scope.startswith("adzuna:") else "test"
    os.environ["JOBLENS_ENVIRONMENT"] = environment
    from data_platform.config import settings
    if settings.ENVIRONMENT != environment:
        raise RuntimeError("this process already works in the other environment")


def main(argv):
    args = _arguments(argv)
    sys.dont_write_bytecode = True
    if args.repo_root not in sys.path:
        sys.path.insert(0, args.repo_root)
    _enter_environment(args.scope)
    from data_platform.orchestration.context import parse_execution
    from data_platform.orchestration.stages import TASKS, Services
    from data_platform.orchestration.state import Store

    if args.task not in TASKS:
        raise ValueError(f"unknown task {args.task!r}")
    execution = parse_execution(
        scope=args.scope, logical_date=args.logical_date, label=args.label,
        generation=args.generation, job_run_id=args.job_run_id, code_commit=args.code_commit)
    row = TASKS[args.task](Store(session()), Services(), execution)
    print(json.dumps({"task": args.task, "execution_id": row.execution_id, "status": row.status,
                      "runs": {"bronze": row.bronze_run_id, "silver": row.silver_run_id,
                               "gold": row.gold_run_id}, "publication": row.publication}, indent=2))


if __name__ == "__main__":
    main(sys.argv[1:])
