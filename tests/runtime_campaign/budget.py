"""One opt-in Connect campaign. Only UUID-owned joblens.test Delta tables."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
import sys
from threading import Barrier
from time import monotonic
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

from data_platform.ingestion import ingestion_service as service, request_audit as audit
from data_platform.ingestion import request_budget as budget
from data_platform.orchestration import context, stages, synthetic
from data_platform.setup.budget_migration import migrate
from data_platform.shared import metadata_reader as md
from tests.runtime_campaign.origins import require_checkout

ROOT = Path(__file__).resolve().parents[2]
check = TestCase()


def fixture_schema(name):
    ddl = (ROOT / "data_platform/setup/04_create_metadata_tables.sql").read_text(encoding="utf8")
    body = ddl.split(f"CREATE TABLE IF NOT EXISTS joblens.metadata.{name} (", 1)[1].split("\n)", 1)[0]
    return body.split(",\n  attempt_states ", 1)[0]


def race(identity, keys):
    # Both pre-reads must finish before either writer enters the MERGE.
    barrier = Barrier(len(keys), timeout=90)
    read = budget.get_budget_rows

    def synchronized(*args):
        rows = read(*args)
        if all(not row["attempt_states"] for row in rows):
            barrier.wait()
        return rows

    def reserve(key):
        try:
            budget.reserve("mock", identity, reservation_id=key)
            return key
        except budget.BudgetBlockedError as exc:
            check.assertIn(exc.reason, ("budget_write_rejected", "budget_write_unknown"))
            return None

    with patch.object(budget, "get_budget_rows", synchronized), ThreadPoolExecutor(len(keys)) as pool:
        wins = list(filter(None, pool.map(reserve, keys)))
    check.assertEqual(len(wins), 1)
    rows = read("mock", identity)
    check.assertEqual(len(rows), 2)
    for row in rows:
        check.assertEqual((row["reserved_requests"], row["consumed_requests"]), (1, 2))
        check.assertEqual(row["attempt_states"], {wins[0]: "reserved:1"})
    print(identity, "PASS", flush=True)


def flow(spark):
    # Keep the nightly synthetic payload, fit it in one request.
    scope = replace(context.SCOPES["mock:GB:data_engineer"], budget_identity="flow", page_size=50)
    adapter = synthetic.adapter(scope, date(2026, 1, 1))
    config = stages._bronze_config(scope)

    def key(run, n=1):
        return budget.attempt_key(run, f"{run}-p1", n)

    def verify(held, charged):
        rows = budget.get_budget_rows("mock", "flow")
        check.assertEqual(len(rows), 1)
        check.assertEqual((rows[0]["reserved_requests"], rows[0]["consumed_requests"]),
                          (held, charged))
        return rows[0]["attempt_states"]

    def execute(run, point, recovering=False):
        with patch.object(service, "rm") as runs:
            runs.initialize_run.return_value = dict(run_id=run, status="RUNNING" if recovering else "CREATED")
            service.run_ingestion(adapter, config, run_id=run, failure_injection={"point": point},
                                  run_mode="RECOVERY" if recovering else "MANUAL")

    # Drop the acknowledgement only after the real Delta command returns.
    commits = []

    def lose_ack(statement, **kwargs):
        result = spark.sql(statement, **kwargs)
        if statement.lstrip().startswith("MERGE"):
            commits.append(result.collect())
            raise TimeoutError("injected after commit")
        return result

    with patch.object(adapter, "fetch_page", wraps=adapter.fetch_page) as fetch:
        with patch.object(budget, "_spark") as session:
            session.return_value.sql.side_effect = lose_ack
            with check.assertRaisesRegex(budget.BudgetBlockedError, "budget_write_unknown"):
                execute("lost", "F03")
        check.assertEqual(len(commits), 1)
        check.assertEqual(verify(1, 0), {key("lost"): "reserved:1"})
        with check.assertRaisesRegex(budget.BudgetBlockedError, "duplicate_reservation"):
            execute("lost", "F03")
        with check.assertRaisesRegex(budget.BudgetBlockedError, "missing_reservation"):
            budget.release("mock", "flow", reservation_id=key("other"))
        print("lost acknowledgement and unauthorized release PASS", flush=True)

        with check.assertRaisesRegex(service.IngestionInterrupt, "F02"):
            execute("hold", "F02")
        check.assertEqual(budget.reconcile_run("hold", "mock", "flow")["released"], 1)
        check.assertEqual(verify(1, 0), {key("lost"): "reserved:1", key("hold"): "released:1"})
        check.assertEqual(audit.attempts_for_run("hold")[0]["request_status"], "SKIPPED")

        # _now is the service's first operation after charge and before fetch.
        with patch.object(service, "_now", side_effect=InterruptedError("before dispatch")):
            with check.assertRaisesRegex(InterruptedError, "before dispatch"):
                execute("crash", "F03")
        fetch.assert_not_called()
        check.assertEqual(verify(1, 1)[key("crash")], "consumed:1")
        with check.assertRaisesRegex(budget.BudgetBlockedError, "missing_reservation"):
            budget.release("mock", "flow", reservation_id=key("crash"))
        with check.assertRaisesRegex(service.IngestionInterrupt, "F03"):
            execute("crash", "F03", recovering=True)
        fetch.assert_called_once()
        check.assertEqual(verify(1, 2), {key("lost"): "reserved:1", key("hold"): "released:1",
                                          key("crash"): "consumed:1", key("crash", 2): "consumed:1"})
        check.assertEqual([(r["attempt_number"], r["request_status"]) for r in audit.attempts_for_run("crash")],
                          [(1, "SKIPPED"), (2, "SUCCESS")])
    print("ownership, pre-fetch crash and MockAdapter recovery PASS", flush=True)


def campaign(spark):
    tag = uuid4().hex
    table = f"joblens.test.budget_probe_{tag}"
    manifest = f"joblens.test.manifest_probe_{tag}"
    targets = {("metadata", "api_request_budget"): table, ("metadata", "query_manifests"): manifest}
    print("isolated fixture suffix", tag, flush=True)
    with ExitStack() as stack:
        for (_, name), target in targets.items():
            spark.sql(f"CREATE TABLE {target} ({fixture_schema(name)}) USING DELTA").collect()
            stack.callback(lambda t=target: spark.sql(f"DROP TABLE {t}").collect())
        spark.sql(f"""INSERT INTO {table}
            SELECT concat('mock#', id, '#', win), 'mock', id, win, NULL, NULL,
                   lim, held, charged, 0, true, current_timestamp(), current_timestamp()
            FROM VALUES ('legacy','DAILY',10,1,2), ('flow','DAILY',10,0,0),
              ('quota','DAILY',3,0,2), ('quota','MONTHLY',5,0,2),
              ('duplicate','DAILY',5,0,2), ('duplicate','MONTHLY',5,0,2)
            AS fixtures(id, win, lim, held, charged)""").collect()
        check.assertTrue(migrate(spark, table))
        for module in (budget, audit, service, md):
            stack.enter_context(patch.object(module, "_spark", return_value=spark))
        stack.enter_context(patch.object(md, "table", lambda layer, name: targets[layer, name]))
        stack.enter_context(patch.object(md, "get_pipeline_run", return_value={"started_at": datetime(2026, 1, 1)}))
        stack.enter_context(patch.object(service, "check_mock_eligibility", return_value={"allowed": True}))
        for action in (budget.reserve, budget.consume, budget.release):
            with check.assertRaisesRegex(budget.BudgetBlockedError, "budget_unattributed_reservation"):
                action("mock", "legacy", reservation_id="unproven")
        audit.record_pending_attempt("legacy-p1", "legacy", "mock", 1, 1)
        with check.assertRaisesRegex(budget.BudgetBlockedError, "budget_unattributed_reservation"):
            budget.reconcile_run("legacy", "mock", "legacy")
        check.assertEqual(len(audit.pending_attempts("legacy")), 1)
        legacy = budget.get_budget_rows("mock", "legacy")[0]
        check.assertEqual((legacy["reserved_requests"], legacy["consumed_requests"], legacy["attempt_states"]),
                          (1, 2, None))
        race("quota", ["one", "two"])
        race("duplicate", ["same", "same"])
        before = budget.get_budget_rows("mock")
        check.assertFalse(migrate(spark, table))
        check.assertEqual(budget.get_budget_rows("mock"), before)
        print("migration and legacy quarantine PASS", flush=True)
        flow(spark)


if __name__ == "__main__":
    if sys.argv[1:] != ["--run-isolated"]:
        raise SystemExit("requires --run-isolated")
    require_checkout(ROOT)
    from databricks.connect import DatabricksSession
    started = monotonic()
    session = DatabricksSession.builder.profile("DEFAULT").serverless().create()
    try:
        campaign(session)
    finally:
        session.stop()
    print("budget campaign PASS, elapsed seconds", round(monotonic() - started))
