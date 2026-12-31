"""The Databricks probes, run against the local stand-in so that they fail for real reasons there."""
import sqlite3
import threading
import unittest
from unittest import mock

from data_platform.config import settings
from tests.orchestration.support import FakeSpark
from tests.orchestration_runtime import probes

READY, DESCRIBE = probes.ready, probes.describe  # patched below: they need a real session


class ProbeCase(unittest.TestCase):
    def setUp(self):
        self.spark, self.campaign = FakeSpark(), probes.allocate()
        for name, value in {"ready": lambda spark: None, "describe": lambda spark, campaign: "described",
                            "WAIT_SECONDS": 5, "POLL_SECONDS": 0.01}.items():
            patch = mock.patch.object(probes, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.assertEqual(probes.provision(self.spark, self.campaign), "described")


class Scripts(ProbeCase):
    def test_the_probes_use_the_reviewed_scripts_and_only_campaign_tables(self):
        self.assertEqual(len(probes.reviewed("18_orchestration_test_seed.sql")), 11)
        with mock.patch.dict(probes.REVIEWED, {"17_orchestration_test.sql": "0" * 64}), self.assertRaises(ValueError):
            probes.reviewed("17_orchestration_test.sql")
        created = {name for name in self.spark.tables if name.startswith("orch8_")}
        self.assertEqual(created, {f"orch8_{self.campaign}_{key}" for key in (*probes.OWN, "barrier")})
        with self.assertRaises(ValueError):
            probes.name_of("metadata", "pipeline_executions")

    def test_no_probe_writes_to_a_shared_table(self):
        self.spark.statements.clear()
        probes.compatibility(self.spark, self.campaign, violation=lambda exc: isinstance(exc, sqlite3.IntegrityError))
        probes.shared_reads(self.spark)
        for text in self.spark.writes():
            self.assertRegex(text, rf"joblens\.test\.orch8_{self.campaign}_")
            self.assertNotIn("joblens.test.metadata_", text)

    def test_isolation_and_the_exact_time_zone_are_required(self):
        spark = mock.Mock()
        for zone, isolated, ok in (("UTC", True, True), ("Etc/UTC", True, False), ("UTC", False, False)):
            spark.conf.get.return_value = zone
            with self.subTest(zone=zone, isolated=isolated), mock.patch.object(settings, "ALLOW_PUBLICATION", not isolated):
                if ok:
                    READY(spark)
                else:
                    with self.assertRaises(ValueError):
                        READY(spark)

    def test_describe_checks_isolation_and_constraints(self):
        names = [f"delta.constraints.c{i}" for i in range(5)]
        for level, count, ok in (("Serializable", 5, True), ("WriteSerializable", 5, False), ("Serializable", 4, False)):
            details = [{"format": "delta", "id": "i", "properties": {
                "delta.isolationLevel": level, **dict.fromkeys(names[:n], "x")}} for n in (count, 2)]
            spark = mock.Mock()
            spark.sql.side_effect = [mock.Mock(collect=lambda d=d: [d]) for d in details]
            with self.subTest(level=level, count=count):
                if ok:
                    self.assertEqual(len(DESCRIBE(spark, self.campaign)), 2)
                else:
                    with self.assertRaises(ValueError):
                        DESCRIBE(spark, self.campaign)


class Compatibility(ProbeCase):
    def test_all_checks_pass_and_can_fail(self):
        integrity = lambda exc: isinstance(exc, sqlite3.IntegrityError)
        self.assertEqual(len(probes.compatibility(self.spark, self.campaign, violation=integrity)), 24)
        other = probes.allocate()
        probes.provision(self.spark, other)
        with self.assertRaises(ValueError):  # another error is not a rejected constraint
            probes.compatibility(self.spark, other, violation=lambda exc: False)


class Contention(ProbeCase):
    def race(self, kind):
        armed, outcomes, errors = probes.arm(self.spark, self.campaign, kind), [], []

        def work(worker):
            try:
                outcomes.append(probes.contend(self.spark, armed, worker, f"session-{worker}"))
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=work, args=(worker,)) for worker in "AB"]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(20)
        self.assertEqual(errors, [])
        return armed, outcomes

    def test_every_race_has_one_winner_and_one_effect(self):
        for kind in probes.RACES:
            for _ in range(3):
                with self.subTest(kind=kind):
                    armed, outcomes = self.race(kind)
                    self.assertEqual(sorted(o["won"] for o in outcomes), [False, True])
                    verdict = probes.judge(self.spark, armed, outcomes)
                    self.assertEqual(verdict["loser_reason"], "StateConflict")

    def test_the_judge_rejects_two_winners_and_a_wrong_effect(self):
        armed, outcomes = self.race("save")
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "won": True} for o in outcomes])
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "won": not o["won"]} for o in outcomes])
        with self.assertRaises(ValueError):
            probes.judge(self.spark, armed, [{**o, "execution": "same"} for o in outcomes])

    def test_an_outage_is_not_a_lost_race(self):
        armed = probes.arm(self.spark, self.campaign, "acquire")
        with mock.patch.object(probes, "_barrier", side_effect=TimeoutError("network")), self.assertRaises(TimeoutError):
            probes.contend(self.spark, armed, "A", "session-A")

    def test_a_race_whose_target_was_taken_by_a_later_arm_is_refused(self):
        for kind in ("create", "sequence"):
            with self.subTest(kind=kind):
                armed = probes.arm(self.spark, self.campaign, kind)
                probes.arm(self.spark, self.campaign, "save")  # its row takes the armed sequence
                self.spark.statements.clear()
                for worker in "AB":
                    with self.assertRaisesRegex(ValueError, "pre-armed"):
                        probes.contend(self.spark, armed, worker, f"session-{worker}")
                self.assertEqual(self.spark.writes(), [])  # refused before the barrier and the write

    def test_one_session_alone_never_wins(self):
        armed = probes.arm(self.spark, self.campaign, "acquire")
        with mock.patch.object(probes, "WAIT_SECONDS", 0.05), self.assertRaises(RuntimeError):
            probes.contend(self.spark, armed, "A", "session-A")
        self.assertTrue(probes.ProbeStore(self.spark, self.campaign).guard().free)


if __name__ == "__main__":
    unittest.main()
