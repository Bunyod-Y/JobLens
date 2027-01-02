"""Offline budget regressions. Execute the MERGE eligibility query in SQLite."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import sqlite3
from threading import Barrier, Lock
import unittest
from unittest.mock import Mock, patch

from data_platform.ingestion import ingestion_service as service, request_audit as audit
from data_platform.ingestion import request_budget as budget
from data_platform.setup.budget_migration import migrate
from tests.runtime_campaign import budget as probe


class BudgetTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("element_at", 2, lambda m, k: json.loads(m).get(k))
        self.db.execute("""CREATE TABLE budgets AS SELECT 's' source_id, 'b' budget_identity,
            'day' budget_id, 'day' budget_window, 1 is_enabled, 3 request_limit,
            0 reserved_requests, 0 consumed_requests, '{}' attempt_states""")
        self.lock = Lock()
        self.enterContext(patch.object(budget, "_budget_table", return_value="budgets"))
        self.spark = self.enterContext(patch.object(budget, "_spark")).return_value
        self.spark.sql.side_effect = self.merge
        self.read = self.enterContext(patch.object(budget, "get_budget_rows", side_effect=self.rows))
        self.result = None

    def rows(self, *_):
        with self.lock:
            return [dict(r) | {"attempt_states": json.loads(r["attempt_states"] or "null")}
                    for r in self.db.execute("SELECT * FROM budgets ORDER BY budget_id")]

    def merge(self, sql, args):
        query = sql.split("USING (")[1].split(") AS ready")[0].replace("count_if(", "sum(")
        with self.lock:
            winner = self.db.execute(query, args).fetchone()
            if winner:
                self.db.execute("""UPDATE budgets SET
                    reserved_requests = reserved_requests + :reserved_delta,
                    consumed_requests = consumed_requests + :consumed_delta,
                    attempt_states = json_patch(attempt_states, json_object(:key, :state))""", args)
            result = Mock()
            result.collect.return_value = ([{"num_affected_rows": winner[0] if winner else 0}]
                                           if self.result is None else self.result)
            return result

    def race(self, calls):
        barrier = Barrier(len(calls))
        initial = self.rows()

        def run(call):
            try:
                call()
                return True
            except budget.BudgetBlockedError:
                return False

        def stale_read(*args):
            rows = self.rows()
            if rows == initial:
                barrier.wait(timeout=5)
            return rows

        self.read.side_effect = stale_read
        with ThreadPoolExecutor(len(calls)) as pool:
            return sum(pool.map(run, calls))

    def test_missing_schema_duplicate_windows_and_unknown_limit_block(self):
        row = self.rows()[0]
        for rows in ([{k: v for k, v in row.items() if k != "attempt_states"}],
                     [row, row], [row | {"request_limit": None}], [row | {"is_enabled": False}]):
            self.read.side_effect = [rows]
            with self.assertRaises(budget.BudgetBlockedError):
                budget.reserve("s", "b", reservation_id="a")
        self.spark.sql.assert_not_called()

    def test_eight_writers_only_three_confirmed(self):
        wins = self.race([lambda i=i: budget.reserve("s", "b", reservation_id=str(i))
                          for i in range(8)])
        self.assertEqual((wins, self.rows()[0]["reserved_requests"]), (3, 3))

    def test_same_attempt_only_one_winner_even_with_matching_readback(self):
        wins = self.race([lambda: budget.reserve("s", "b", reservation_id="a")] * 2)
        self.assertEqual((wins, self.rows()[0]["reserved_requests"]), (1, 1))

    def test_consume_and_release_cannot_both_win(self):
        budget.reserve("s", "b", reservation_id="a")
        winners = self.race([lambda: budget.consume("s", "b", reservation_id="a"),
                             lambda: budget.release("s", "b", reservation_id="a")])
        row = self.rows()[0]
        self.assertEqual((winners, row["reserved_requests"]), (1, 0))
        self.assertEqual(row["consumed_requests"], int(row["attempt_states"]["a"] == "consumed:1"))

    def test_verification_failure_never_replays_write(self):
        self.read.side_effect = [self.rows(), TimeoutError("ConcurrentWrite")]
        with self.assertRaisesRegex(budget.BudgetBlockedError, "unknown"):
            budget.reserve("s", "b", reservation_id="a")
        self.spark.sql.assert_called_once()
        self.assertEqual(self.rows()[0]["reserved_requests"], 1)

    def test_terminal_transitions_require_owner_and_exact_count(self):
        budget.reserve("s", "b", 2, reservation_id="a")
        for action, key in [(budget.consume, "a"), (budget.release, "other")]:
            with self.assertRaises(budget.BudgetBlockedError):
                action("s", "b", reservation_id=key)
        budget.consume("s", "b", 2, reservation_id="a")
        for action in (budget.consume, budget.release, budget.reserve):
            with self.assertRaises(budget.BudgetBlockedError):
                action("s", "b", 2, reservation_id="a")
        self.assertEqual(self.rows()[0]["consumed_requests"], 2)

    def test_lost_acknowledgement_never_retried(self):
        def lost(sql, args):
            self.merge(sql, args)
            raise TimeoutError("DELTA_CONCURRENT")

        self.spark.sql.side_effect = lost
        for _ in range(2):
            with self.assertRaises(budget.BudgetBlockedError):
                budget.reserve("s", "b", reservation_id="a")
        self.spark.sql.assert_called_once()
        self.assertEqual(self.rows()[0]["reserved_requests"], 1)

    def test_unknown_metrics_never_authorize(self):
        for i, result in enumerate([[], [{}], [{"num_affected_rows": 2}]]):
            self.result = result
            with self.assertRaisesRegex(budget.BudgetBlockedError, "unknown"):
                budget.reserve("s", "b", reservation_id=str(i))
        self.assertEqual(self.spark.sql.call_count, 3)

    def test_peer_counter_movement_is_not_evidence(self):
        before = self.rows()
        peer = before[0] | {"reserved_requests": 1, "attempt_states": {"peer": "reserved:1"}}
        self.read.side_effect = [before, [peer]]
        with self.assertRaisesRegex(budget.BudgetBlockedError, "unknown"):
            budget.reserve("s", "b", reservation_id="a")
        self.spark.sql.assert_called_once()

    def test_one_window_fills_after_read(self):
        self.db.execute("INSERT INTO budgets VALUES ('s','b','month','month',1,3,0,0,'{}')")
        self.read.return_value = self.rows()
        self.read.side_effect = None
        self.db.execute("UPDATE budgets SET consumed_requests=3 WHERE budget_id='month'")
        with self.assertRaises(budget.BudgetBlockedError):
            budget.reserve("s", "b", reservation_id="a")
        self.assertEqual([r["reserved_requests"] for r in self.rows()], [0, 0])

    def test_recovery_only_releases_own_uncharged_hold(self):
        keys = [budget.attempt_key(run, "p", i) for run, i in [("r", 1), ("r", 2), ("other", 1)]]
        for key in keys:
            budget.reserve("s", "b", reservation_id=key)
        budget.consume("s", "b", reservation_id=keys[0])
        pending = [dict(request_id="p", attempt_number=i) for i in (1, 2)]
        with (patch.object(audit, "pending_attempts", return_value=pending),
              patch.object(audit, "skip_pending_attempts", return_value=2)):
            report = budget.reconcile_run("r", "s", "b")
        self.assertEqual(report["released"], 1)
        self.assertEqual(self.rows()[0]["attempt_states"],
                         dict(zip(keys, ["consumed:1", "released:1", "reserved:1"])))

    def ingest(self, adapter):
        adapter.plan_pages.return_value = Mock(pages=1)
        self.enterContext(patch.object(service, "rm")).initialize_run.return_value = {
            "status": "CREATED", "run_id": "r"}
        self.enterContext(patch.object(service, "check_mock_eligibility", return_value={"allowed": True}))
        self.enterContext(patch.object(service, "_next_attempt_number", return_value=1))
        self.enterContext(patch.object(service.md, "get_pipeline_run",
                                       return_value={"started_at": datetime(2026, 1, 1)}))
        self.enterContext(patch.object(audit, "latest_attempt_status", return_value=None))
        self.enterContext(patch.object(audit.md, "record_query_attempt"))
        service.run_ingestion(adapter, dict(pipeline_name="p", country_code="GB", role_id="r",
            role_alias="data", budget_identity="b", page_size=10, lookback_days=1))

    def test_unconfirmed_pending_blocks_fetch(self):
        adapter = Mock(external=False, source_id="s")
        with patch.object(audit, "attempt_status", return_value=None), self.assertRaises(audit.AuditWriteError):
            self.ingest(adapter)
        adapter.fetch_page.assert_not_called()

    def test_unknown_charge_blocks_fetch(self):
        adapter = Mock(external=False, source_id="s")
        def pending(*args):
            self.result = []
            return {"request_status": "PENDING", "source_id": "s"}
        with patch.object(audit, "attempt_status", side_effect=pending), self.assertRaises(budget.BudgetBlockedError):
            self.ingest(adapter)
        adapter.fetch_page.assert_not_called()
        self.assertEqual(self.rows()[0]["consumed_requests"], 1)

    def test_fetch_crash_already_charged(self):
        adapter = Mock(external=False, source_id="s")
        adapter.fetch_page.side_effect = TimeoutError
        with patch.object(audit, "attempt_status", return_value={"request_status": "PENDING", "source_id": "s"}):
            with self.assertRaises(TimeoutError):
                self.ingest(adapter)
        self.assertEqual(self.rows()[0]["consumed_requests"], 1)


    def test_legacy_hold_never_adopted_or_refunded(self):
        self.db.execute("UPDATE budgets SET reserved_requests=1, consumed_requests=1, attempt_states=NULL")
        for action in (budget.reserve, budget.consume, budget.release):
            with self.assertRaisesRegex(budget.BudgetBlockedError, "unattributed"):
                action("s", "b", reservation_id="a")
        with (patch.object(audit, "pending_attempts", return_value=[dict(request_id="p", attempt_number=1)]),
              patch.object(audit, "skip_pending_attempts") as skip,
              self.assertRaisesRegex(budget.BudgetBlockedError, "unattributed")):
            budget.reconcile_run("run", "s", "b")
        skip.assert_not_called()
        self.spark.sql.assert_not_called()

    def test_partial_legacy_evidence_freezes_identity(self):
        budget.reserve("s", "b", reservation_id="owned")
        self.db.execute("UPDATE budgets SET reserved_requests=2")
        with self.assertRaisesRegex(budget.BudgetBlockedError, "unattributed"):
            budget.release("s", "b", reservation_id="owned")
        self.spark.sql.assert_called_once()

    def test_campaign_mock_adapter_flow(self):
        # Use the campaign's real fault boundaries, audit SQL and MockAdapter.
        self.db.execute("UPDATE budgets SET source_id='mock', budget_identity='flow', request_limit=10")
        self.db.execute("""CREATE TABLE attempts (run_id, request_id, source_id, request_sequence, attempt_number,
            request_status, request_completed_at, http_status, records_received, duration_ms,
            error_code, retry_after_seconds)""")
        self.db.create_function("timestamp", 1, str)

        def pending(**kw):
            self.db.execute("""INSERT INTO attempts (run_id, request_id, source_id, request_sequence, attempt_number,
                request_status) VALUES (:run_id,:request_id,:source_id,:request_sequence,:attempt_number,:request_status)""", kw)

        def sql(statement):
            result = Mock()
            result.collect.return_value = list(self.db.execute(statement))
            return result

        session = Mock()
        session.sql.side_effect = sql
        for module in (audit, service):
            self.enterContext(patch.object(module, "_spark", return_value=session))
        self.enterContext(patch.object(service.md, "table", return_value="attempts"))
        self.enterContext(patch.object(service.md, "record_query_attempt", side_effect=pending))
        self.enterContext(patch.object(service.md, "get_pipeline_run",
                                       return_value={"started_at": datetime(2026, 1, 1)}))
        self.enterContext(patch.object(service, "check_mock_eligibility", return_value={"allowed": True}))
        probe.flow(self.spark)


class MigrationTests(unittest.TestCase):
    def test_repeat_no_change_and_type_mismatch(self):
        spark = Mock()
        table = "joblens.test.metadata_api_request_budget"
        fields = spark.table.return_value.schema.fields = []
        field = Mock(nullable=True)
        field.name = "attempt_states"
        field.dataType.simpleString.return_value = "map<string,string>"
        spark.sql.return_value.collect.side_effect = lambda: fields.append(field)
        self.assertTrue(migrate(spark, table))
        self.assertFalse(migrate(spark, table))
        field.dataType.simpleString.return_value = "string"
        with self.assertRaisesRegex(RuntimeError, "incompatible"):
            migrate(spark, table)
        spark.sql.assert_called_once_with(f"ALTER TABLE {table} ADD COLUMNS (attempt_states MAP<STRING, STRING>)")

    def test_isolation_and_cleanup_after_failure(self):
        spark = Mock()
        with self.assertRaises(ValueError):
            migrate(spark, "joblens.test.metadata_pipeline_runs")
        spark.table.assert_not_called()
        with patch.object(probe, "migrate", side_effect=RuntimeError("stop")), self.assertRaises(RuntimeError):
            probe.campaign(spark)
        statements = [call.args[0] for call in spark.sql.call_args_list]
        self.assertEqual(len(statements), 5)
        self.assertNotIn("attempt_states", statements[0])
        for create, drop in zip(statements[:2], reversed(statements[-2:])):
            target = create.split()[2]
            self.assertRegex(target, r"^joblens\.test\.(budget|manifest)_probe_[a-f0-9]{32}$")
            self.assertEqual(drop, f"DROP TABLE {target}")
