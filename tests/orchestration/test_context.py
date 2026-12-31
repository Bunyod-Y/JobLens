import unittest
from datetime import date, datetime, timedelta, timezone
from uuid import UUID
from zoneinfo import ZoneInfo

from data_platform.gold.context import BuildSpec, snapshot_id
from data_platform.gold.datasets import coverage_decision
from data_platform.orchestration import context as ctx
from data_platform.publishing.publisher import DEFAULT_TTL
from tests.orchestration.support import COMMIT, SCOPE, micros

GOOD = dict(scope=SCOPE, logical_date="2026-12-31", label="scheduled", generation="0",
            job_run_id="550315892394120", code_commit=COMMIT)


class Identity(unittest.TestCase):
    def test_same_parameters_always_give_the_same_ids(self):
        first, second = ctx.parse_execution(**GOOD), ctx.parse_execution(**{**GOOD, "job_run_id": "7"})
        self.assertEqual(first.execution_id, second.execution_id)  # a new job run is the same night
        # Pinned: a changed derivation would orphan every stored execution.
        self.assertEqual(first.execution_id, "3b79be32-afa3-55e5-93a6-4fc6dcebc1af")
        self.assertEqual(ctx.stage_run_id(first.execution_id, "gold", 0), "06e0ef90-30d2-5f4e-9568-d0b44c567c4c")

    def test_every_identity_part_changes_the_id(self):
        base = ctx.parse_execution(**GOOD).execution_id
        for change in ({"logical_date": "2026-12-30"}, {"label": "rerun-1"}):
            with self.subTest(change):
                self.assertNotEqual(ctx.parse_execution(**{**GOOD, **change}).execution_id, base)
        ids = {ctx.stage_run_id(base, stage, generation) for stage in ctx.STAGES for generation in range(3)}
        self.assertEqual(len(ids), 9)

    def test_ids_are_accepted_by_gold_and_unique_in_the_bronze_request_prefix(self):
        prefixes = set()
        for offset in range(3650):
            execution = ctx.parse_execution(**{
                **GOOD, "logical_date": (date(2026, 1, 1) + timedelta(offset)).isoformat()})
            for stage in ctx.STAGES:
                run_id = ctx.stage_run_id(execution.execution_id, stage, 0)
                self.assertEqual(str(UUID(run_id)), run_id)
                prefixes.add(run_id[:8])  # ingestion_service: request_id = run_id[:8]-p<page>
        self.assertEqual(len(prefixes), 3650 * 3)
        self.assertTrue(snapshot_id(run_id).startswith("gold_"))

    def test_run_mode_follows_the_label(self):
        self.assertEqual(ctx.parse_execution(**GOOD).run_mode, "SCHEDULED")
        self.assertEqual(ctx.parse_execution(**{**GOOD, "label": "rerun-1"}).run_mode, "MANUAL")


class Parameters(unittest.TestCase):
    def test_invalid_parameters_are_refused(self):
        bad = {"scope": ("adzuna:GB:data_engineer", "mocksource:GB:data_engineer", "", None),
               "logical_date": ("2026-12-32", "20261231", "2026-12-31T00:00:00", "", None,
                                "{{(job.trigger.time + 5.hours).iso_date}}"),
               "label": ("", "Scheduled", "a b", "x" * 33, "-x", "x\n", None),
               "generation": ("-1", "01", "100", "1.0", "", 0, None),
               "job_run_id": ("0", "abc", "", "{{job.run_id}}", "1\n", 7),
               "code_commit": ("abc", "A" * 40, "", "${bundle.git.commit}")}
        for name, values in bad.items():
            for value in values:
                with self.subTest(name=name, value=value), self.assertRaises(ctx.InvalidParameters):
                    ctx.parse_execution(**{**GOOD, name: value})

    def test_only_reserved_synthetic_sources_are_configured(self):
        self.assertEqual({scope.source_id for scope in ctx.SCOPES.values()}, {"mock"})
        self.assertEqual(len({(s.source_id, s.country_code) for s in ctx.SCOPES.values()}), len(ctx.SCOPES))

    def test_a_new_night_must_be_today_or_yesterday_in_tashkent(self):
        zone = ZoneInfo("Asia/Tashkent")
        for local, day, accepted in (
                (datetime(2026, 12, 31, 0, 0, tzinfo=zone), "2026-12-31", True),
                (datetime(2026, 12, 30, 23, 59, 59, tzinfo=zone), "2026-12-31", False),
                (datetime(2026, 12, 31, 23, 59, 59, tzinfo=zone), "2026-12-30", True),
                (datetime(2026, 12, 31, 3, 0, tzinfo=zone), "2026-12-29", False)):
            with self.subTest(local=local.isoformat(), day=day):
                execution = ctx.parse_execution(**{**GOOD, "logical_date": day})
                if accepted:
                    ctx.require_current(execution, local)
                else:
                    with self.assertRaises(ctx.InvalidParameters):
                        ctx.require_current(execution, local)


class GoldDates(unittest.TestCase):
    def decision(self, started, lookback=ctx.LOOKBACK_DAYS):
        execution = ctx.parse_execution(**GOOD)
        bronze, silver, gold = (ctx.stage_run_id(execution.execution_id, s, 0) for s in ctx.STAGES)
        spec = BuildSpec(**ctx.gold_dates(micros(started)), bronze_run_id=bronze, silver_run_id=silver,
                         dictionary_version=1, source_id="mock", planned_pages=2,
                         source_reported_total=21, stable_total=True).bind(gold)
        return spec, coverage_decision(spec, dict(
            window_start=started - timedelta(days=lookback), window_end=started, completed_pages=2,
            retrieved_records=21, requests_ok=True, last_complete_at=started + timedelta(minutes=3)))

    def test_the_scheduled_window_covers_seven_whole_days_at_any_start_time(self):
        for hour, minute, second, us in ((22, 0, 0, 0), (22, 7, 12, 345678), (0, 0, 0, 0), (23, 59, 59, 999999)):
            with self.subTest(hour=hour, minute=minute):
                started = datetime(2026, 12, 30, hour, minute, second, us, tzinfo=timezone.utc)
                spec, decision = self.decision(started)
                self.assertEqual(decision, ("COMPLETE", "all_pages_full"))
                self.assertEqual((spec.period_start, spec.period_end), ("2026-12-23", "2026-12-30"))
                self.assertEqual(spec.cutoff, started)

    def test_a_seven_day_lookback_would_leave_a_gap(self):
        started = datetime(2026, 12, 30, 22, 0, tzinfo=timezone.utc)
        self.assertEqual(self.decision(started, lookback=7)[1], ("PARTIAL", "window_gap"))

    def test_expiry_outlives_the_daily_cadence(self):
        self.assertEqual(ctx.SNAPSHOT_TTL, timedelta(hours=30))
        self.assertEqual(DEFAULT_TTL, timedelta(hours=24))  # the publisher keeps its own default

    def test_only_epoch_microseconds_are_accepted(self):
        for value in (None, 1.5, "1", datetime(2026, 1, 1)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                ctx.gold_dates(value)


if __name__ == "__main__":
    unittest.main()
