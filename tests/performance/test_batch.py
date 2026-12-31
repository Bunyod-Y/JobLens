"""Run the actual checks against synthetic reads, evaluating their literal SQL rows."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
from datetime import datetime
import re
import sqlite3
from threading import Event
import unittest
from unittest.mock import MagicMock, Mock, patch

from pyspark.sql import Row
from data_platform.ingestion import ingestion_service as service
from data_platform.quality import bronze_checks as bronze, silver_checks as silver


class Session:
    """Evaluate the projection, then apply the actual matched-column list by key."""
    def __init__(self):
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("concat", -1, lambda *parts: "".join(parts))
        for name in ("timestamp", "timestamp_micros"):
            self.db.create_function(name, 1, lambda value: value)
        self.rows = {}
        self.views = []
        self.active = {}
        self.drops = []
        self.catalog = Mock(dropTempView=Mock(side_effect=self.drop))
        self.merges = []
        self.reads = []
        self.bad = 0
        self.fail_write = False

    def drop(self, name):
        self.drops.append(name)
        del self.active[name]

    def sql(self, sql):
        if sql.startswith("SELECT concat("):
            source = [dict(row) for row in self.db.execute(sql)]
            def register(name):
                if name in self.active:
                    raise ValueError("view already exists")
                self.active[name] = source
                self.views.append((name, source))
            return Mock(createTempView=register)
        if sql.startswith("MERGE"):
            self.merges.append(sql)
            if self.fail_write:
                raise IOError("merge refused")
            view = re.search(r"USING (\w+) AS src", sql)[1]
            rows = self.active[view]
            assert f"USING {view} AS src ON tgt.quality_result_id = src.quality_result_id " in sql
            assert sql.endswith("WHEN NOT MATCHED THEN INSERT *")
            updates = re.findall(r"(\w+) = src\.\1\b", sql.split("UPDATE SET")[1])
            for row in rows:
                key = row["quality_result_id"]
                if key in self.rows:
                    self.rows[key].update({k: row[k] for k in updates})
                else:
                    self.rows[key] = row.copy()
            return
        self.reads.append(sql)
        frame = MagicMock()
        frame.observation_order = 0
        frame.first.return_value = Row(n=self.bad, ids=self.bad, received=0, finalized=0, attempts=0)
        frame.collect.return_value = []
        frame.join.return_value.filter.return_value.count.return_value = self.bad
        return frame

    def normalized(self):
        return [{k: v for k, v in row.items() if k not in ("checked_at", "created_at")}
                for row in self.rows.values()]


@contextmanager
def session(module):
    fake = Session()
    with ExitStack() as stack:
        stack.callback(fake.db.close)
        stack.enter_context(patch.object(module, "_spark", return_value=fake))
        stack.enter_context(patch.object(module.md, "table", side_effect=lambda layer, name: name))
        stack.enter_context(patch.object(bronze, "references"))
        stack.enter_context(patch.object(bronze, "expected_status"))
        yield fake


def checks(module, direct=False, skipped=False, run="synthetic"):
    keys = None if skipped else MagicMock()
    if keys is not None:
        keys.isEmpty.return_value = False
    counts = None if skipped else {"current": {"before": 1, "after": 2}}
    if not direct:
        if module is bronze:
            return bronze.run_bronze_checks(run, "mock", 0, 0, 0)
        return silver.run_silver_checks(run, keys, counts)
    # The original one-write-per-check path is still required for direct callers.
    extras = {"br_dq_02": (0,), "br_dq_07": (0, 0), "sl_dq_13": (keys,), "sl_dq_14": (counts,)}
    prefix = "br_dq_" if module is bronze else "sl_dq_"
    results = []
    for i in range(1, len(module.CRITICAL_CHECKS) + 1):
        key = prefix + f"{i:02}"
        name, = [n for n in vars(module) if n.startswith(key + "_")]
        results.append(getattr(module, name)(run, *extras.get(key, ())))
    return results


class BatchTests(unittest.TestCase):
    def test_all_columns_order_and_repeat(self):
        for module, original in ((bronze, 16), (silver, 28)):
            with self.subTest(module=module.__name__), session(module) as old:
                direct = checks(module, direct=True)
                self.assertEqual(len(old.views), original // 2)
                self.assertEqual(len(old.merges), original // 2)
                self.assertEqual(len(old.drops), original // 2)
                self.assertFalse(old.active)
                with session(module) as batch:
                    result = checks(module)
                    self.assertEqual(result["results"], direct)
                    self.assertEqual(batch.reads, old.reads)
                    self.assertEqual(batch.normalized(), old.normalized())
                    self.assertEqual([r["check_id"] for r in batch.rows.values()], list(module.CRITICAL_CHECKS))
                    self.assertEqual((len(batch.views), len(batch.merges)), (1, 1))
                    self.assertEqual(batch.drops, [batch.views[0][0]])
                    self.assertFalse(batch.active)
                    self.assertEqual(len(batch.views[0][1]), len(module.CRITICAL_CHECKS))
                    created = [r["created_at"] for r in batch.rows.values()]
                    # Silver historically concatenates check and table without a second hash.
                    separator = "#" if module is bronze else ""
                    for row in batch.rows.values():
                        self.assertEqual(row["quality_result_id"],
                                         f"synthetic#{row['check_id']}{separator}{row['table_name']}")
                        self.assertEqual(len(row), 14)
                    old.bad = batch.bad = 1
                    result = checks(module)
                    self.assertTrue(result["critical_failures"])
                    self.assertEqual((len(batch.views), len(batch.merges)), (2, 2))
                    self.assertEqual([r["created_at"] for r in batch.rows.values()], created)
                    if module is bronze:
                        self.assertEqual(batch.normalized()[1]["severity"], "CRITICAL")
                    else:
                        self.assertEqual(batch.normalized()[8]["severity"], "INFO")
                self.assertEqual(result["results"], checks(module, direct=True))
                self.assertEqual(batch.normalized(), old.normalized())

    def test_skips_and_direct_check(self):
        with session(silver) as fake:
            checks(silver, skipped=True)
            self.assertEqual([r["result_status"] for r in fake.normalized()[-2:]], ["SKIPPED"] * 2)
            silver.sl_dq_14_replay_idempotency("other")
            self.assertEqual(len(fake.rows), 15)
            self.assertEqual(len(fake.merges), 2)

    def test_interrupted_check_no_partial_write_then_retry(self):
        for module, target in ((bronze, "br_dq_08_no_sensitive_params"),
                               (silver, "sl_dq_14_replay_idempotency")):
            with self.subTest(target=target), session(module) as fake:
                error = RuntimeError("check interrupted")
                with patch.object(module, target, side_effect=error), self.assertRaises(RuntimeError) as caught:
                    checks(module)
                self.assertIs(caught.exception, error)
                self.assertEqual((fake.rows, fake.views, fake.merges), ({}, [], []))
                checks(module)
                self.assertEqual(len(fake.rows), len(module.CRITICAL_CHECKS))
                self.assertEqual(len(fake.merges), 1)

    def test_overlapping_suites_keep_their_own_sources(self):
        for module in (bronze, silver):
            for fail_second in (False, True):
                with self.subTest(layer=module.__name__, fail_second=fail_second), session(module) as fake:
                    waiting, resume = Event(), Event()
                    execute = fake.sql

                    def pause_first(sql):
                        if sql.startswith("MERGE") and not waiting.is_set():
                            waiting.set()
                            if not resume.wait(10):
                                raise TimeoutError("first MERGE never released")
                        return execute(sql)

                    fake.sql = pause_first
                    # Serialize SQLite access while overlapping both view lifetimes.
                    with ThreadPoolExecutor(max_workers=1) as pool:
                        first = pool.submit(checks, module, run="first")
                        try:
                            self.assertTrue(waiting.wait(10))
                            held = fake.views[0][0]
                            fake.fail_write = fail_second
                            if fail_second:
                                with self.assertRaisesRegex(IOError, "merge refused"):
                                    checks(module, run="second")
                                self.assertFalse(fake.rows)
                            else:
                                checks(module, run="second")
                                self.assertEqual({r["run_id"] for r in fake.rows.values()}, {"second"})
                            second = fake.views[1][0]
                            self.assertNotEqual(held, second)
                            self.assertEqual(fake.drops, [second])
                            self.assertEqual(set(fake.active), {held})
                        finally:
                            fake.fail_write = False
                            resume.set()
                        first.result()
                    self.assertEqual(fake.drops, [second, held])
                    self.assertFalse(fake.active)
                    self.assertEqual(len(fake.merges), 2)
                    runs = ["first"] if fail_second else ["second", "first"]
                    self.assertEqual([(r["run_id"], r["check_id"]) for r in fake.rows.values()],
                                     [(run, check) for run in runs for check in module.CRITICAL_CHECKS])

    def test_registration_conflict_leaves_owner_intact(self):
        for module in (bronze, silver):
            with self.subTest(layer=module.__name__), session(module) as fake, \
                    patch("data_platform.quality._merge_source.uuid4") as uuid:
                uuid.return_value.hex = "a" * 32
                prefix = "jl_dq_src" if module is bronze else "jl_sdq_src"
                name = f"{prefix}_{uuid.return_value.hex}"
                fake.active[name] = ["owner"]
                with self.assertRaisesRegex(ValueError, "view already exists"):
                    checks(module)
                self.assertEqual(fake.active, {name: ["owner"]})
                self.assertEqual((fake.drops, fake.merges), ([], []))

    def test_merge_error_propagates_and_retry_uses_fresh_view(self):
        for module in (bronze, silver):
            with session(module) as fake:
                fake.fail_write = True
                with self.assertRaisesRegex(IOError, "merge refused"):
                    checks(module)
                self.assertFalse(fake.rows)
                self.assertFalse(fake.active)
                self.assertEqual(fake.drops, [fake.views[0][0]])
                fake.fail_write = False
                checks(module)
                self.assertEqual(len(fake.rows), len(module.CRITICAL_CHECKS))
                self.assertEqual(len(set(fake.drops)), 2)
                self.assertFalse(fake.active)

    def test_cleanup_failure_preserves_merge_error_or_allows_replay(self):
        for module in (bronze, silver):
            with self.subTest(layer=module.__name__), session(module) as fake:
                cleanup = RuntimeError("drop refused")
                fake.catalog.dropTempView.side_effect = cleanup
                fake.fail_write = True
                with self.assertRaisesRegex(IOError, "merge refused") as caught:
                    checks(module)
                self.assertIs(caught.exception.__cause__, cleanup)
                fake.fail_write = False
                with self.assertRaisesRegex(RuntimeError, "drop refused"):
                    checks(module)
                committed = fake.normalized()
                self.assertEqual(len(committed), len(module.CRITICAL_CHECKS))
                fake.catalog.dropTempView.side_effect = fake.drop
                checks(module)
                self.assertEqual(fake.normalized(), committed)
                self.assertEqual(set(fake.active), {name for name, _ in fake.views[:2]})

    def test_running_ingestion_recovers_before_checkpoint(self):
        # Exercise the service boundary, with a synthetic empty page plan and fake ledger.
        adapter = Mock(external=False, source_id="mock")
        adapter.plan_pages.return_value = Mock(pages=0, total_available=0)
        config = dict(pipeline_name="test", country_code="GB", role_id="data", role_alias="Data",
                      budget_identity="test", lookback_days=1, page_size=20)
        run = dict(run_id="synthetic", status="CREATED", started_at=datetime(2026, 1, 1))
        with session(bronze) as fake, ExitStack() as stack:
            def replace(obj, name, **kwargs):
                return stack.enter_context(patch.object(obj, name, **kwargs))

            replace(service, "_spark", return_value=fake)
            replace(service.rm, "initialize_run", return_value=run)
            replace(service.rm, "update_run_status", side_effect=lambda rid, status: run.update(status=status))
            finalize = replace(service.rm, "finalize_run")
            replace(service.md, "get_pipeline_run", return_value=run)
            replace(service.md, "get_checkpoint", return_value=None)
            replace(service, "check_mock_eligibility", return_value={"allowed": True})
            replace(service.bw, "persist_rejections")
            recover = replace(service.request_budget, "reconcile_run")
            replace(service.request_budget, "budget_state")
            replace(service.cm, "evaluate_coverage", return_value={"coverage": "COMPLETE"})
            replace(service.cm, "can_advance_checkpoint", return_value={"can_advance": True, "blocking_reasons": []})
            advance = replace(service.cm, "advance_checkpoint", side_effect=lambda *a, **kw: len(fake.rows))
            with patch.object(bronze, "br_dq_04_no_duplicate_writes", side_effect=RuntimeError("interrupted")):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    service.run_ingestion(adapter, config, run_id=run["run_id"])
            self.assertEqual(run["status"], "RUNNING")
            self.assertFalse(fake.rows)
            advance.assert_not_called()
            finalize.assert_not_called()
            result = service.run_ingestion(adapter, config, run_id=run["run_id"], run_mode="RECOVERY")
            recover.assert_called_once()
            self.assertEqual(result["checkpoint"], 8)
            self.assertEqual(result["status"], "SUCCESS")
