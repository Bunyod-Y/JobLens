"""Driver-side tests only. No remote, catalog or Delta access."""
from dataclasses import asdict, replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from tests.gold_runtime import safety, recovery, snapshots
from data_platform.gold import ownership, writer

RID = "a635f47a-bb49-447a-92db-c5f2ab004387"
CLAIM = ownership.Claim("joblens.test.metadata_gold_writer_guard", "table-id", RID, "a"*32, 8)
PROOF = recovery.StopProof("job-1", "ended", "history-1", "operator", "approval", True, 0)


class HarnessSafety(unittest.TestCase):
    def test_only_reviewed_migrations(self):
        statements = safety.verified_sql()
        self.assertEqual(len(statements), 9)
        self.assertTrue(all(s.startswith(f"CREATE TABLE IF NOT EXISTS {n}") and
                            n.startswith("joblens.test.") for n, s in statements.items()))
        self.assertIn("Serializable", list(statements.values())[-1])
        with tempfile.TemporaryDirectory() as tmp:
            for file in safety.FILES:
                (Path(tmp) / file).write_text((safety.ROOT / file).read_text() + "; SELECT 1")
            with self.assertRaisesRegex(ValueError, "Unreviewed"):
                safety.verified_sql(Path(tmp))

    def test_inventory_absence_and_drift(self):
        db = Mock()
        db.sql.return_value.collect.return_value = [
            Mock(table_schema=n.split(".")[1], table_name=n.split(".")[2]) for n in safety.OPERATIONAL]
        db.table.return_value.count.return_value = 0
        with patch.object(safety.svc, "_session", return_value=db), patch.object(
                safety, "stamp", return_value=("id", 7)) as stamp:
            before = safety.production("visibility receipt")
            self.assertEqual(before["targets"]["joblens.gold.job_explorer"], "ABSENT")
            self.assertEqual(stamp.call_count, 12)
            self.assertEqual(db.table.call_count, 12)
            self.assertEqual(before["targets"]["joblens.metadata.pipeline_runs"],
                             dict(identity="id", version=7, rows=0))
            db.table.return_value.count.return_value = 1
            with self.assertRaisesRegex(ValueError, "Nonempty production"):
                safety.production("receipt")
            db.table.return_value.count.return_value = 0
            stamp.return_value = ("id", 8)
            with self.assertRaisesRegex(ValueError, "GL-44"):
                safety.confirm_production(before)
            stamp.return_value = ("id", 7)
            db.sql.return_value.collect.return_value.append(Mock(table_schema="gold", table_name="new"))
            with self.assertRaisesRegex(ValueError, "GL-44"):
                safety.confirm_production(before)
            with self.assertRaisesRegex(ValueError, "attested"):
                safety.production("")

    def test_restore_receipt_and_reject_duplicate_or_changed_data(self):
        from tests.gold_runtime import evidence
        batch = evidence.allocate()
        self.assertEqual(len(set(batch["runs"].values())), 16)
        campaign = batch["campaign"]
        with self.assertRaises(ValueError):
            evidence._file("../gold", campaign, "ticket")
        with tempfile.TemporaryDirectory() as tmp, patch.object(evidence.svc, "_session"):
            path = Path(tmp) / "receipt"
            with patch.object(evidence, "_file", return_value=path):
                args = ("private", campaign, "batch")
                digest = evidence.save(*args, batch)
                self.assertEqual(evidence.load(*args, digest), batch)
                with self.assertRaises(FileExistsError):
                    evidence.save(*args, batch)
                path.write_text("{}")
                with self.assertRaises(ValueError):
                    evidence.load(*args, digest)

    def test_missing_audit_evidence_is_explicit(self):
        db = Mock()
        with patch.object(safety.svc, "_session", return_value=db):
            db.sql.side_effect = PermissionError()
            self.assertEqual(safety.audit(1, 2)["status"], "UNAVAILABLE")
            db.sql.side_effect = None
            db.sql.return_value.collect.return_value = []
            self.assertEqual(safety.audit(1, 2)["status"], "REVIEW_REQUIRED")

    def test_seven_injections_retain_guard(self):
        self.assertEqual(set(recovery.POINTS.values()), set(writer.KEYS))
        db, spec = Mock(), Mock()
        for point, name in recovery.POINTS.items():
            def attempt(run, bound):
                writer.write_snapshot(db, run, name, Mock())
            with (self.subTest(point=point), patch.object(recovery.svc, "_session", return_value=db),
                  patch.object(recovery, "fresh", return_value=spec),
                  patch.object(recovery.svc, "build_gold", side_effect=attempt),
                  patch.object(recovery.svc, "_run", return_value=Mock(status="RUNNING")),
                  patch.object(recovery.svc, "is_gold_ready", return_value=False),
                  patch.object(recovery, "ticket", return_value=asdict(CLAIM)),
                  patch.object(recovery, "digest", return_value="test"),
                  patch.object(writer, "restore_inputs"), patch.object(writer, "write_snapshot") as write,
                  patch.object(ownership.Claim, "release") as release):
                evidence = recovery.interrupt(RID, spec, point, "job-1")
                self.assertEqual(evidence["claim"], asdict(CLAIM))
                write.assert_called_once()
                release.assert_not_called()

    def test_stop_proof_and_exact_fence(self):
        with (patch.object(recovery, "ticket", return_value=asdict(CLAIM)),
              patch.object(ownership.Claim, "release") as release):
            for proof in (replace(PROOF, terminated=False), replace(PROOF, outstanding_statements=1),
                          replace(PROOF, approval=""), replace(PROOF, statement_history=" ")):
                with self.assertRaises(ValueError):
                    recovery._release(Mock(), asdict(CLAIM), [proof])
            for bad in (replace(CLAIM, token="b"*32), replace(CLAIM, generation=7),
                        replace(CLAIM, table_id="other")):
                with self.assertRaises(ValueError):
                    recovery._release(Mock(), asdict(bad), [PROOF])
            release.assert_not_called()

    def test_recovery_context_mismatch_stops_before_release(self):
        with (patch.object(recovery.svc, "_session"),
              patch.object(recovery.svc, "_run", return_value=Mock(status="RUNNING")),
              patch.object(writer, "restore_inputs", return_value=(Mock(), {})),
              patch.object(recovery, "digest", return_value="changed"),
              patch.object(recovery, "_release") as release):
            with self.assertRaisesRegex(ValueError, "context"):
                recovery.resume(dict(point="G-F01", execution="job-1", claim=asdict(CLAIM), inventory="original"), PROOF)
            release.assert_not_called()

    def test_race_requires_independent_workers_and_one_winner(self):
        outcomes = [dict(worker=w, execution=f"job-{i}", won=True, claim=asdict(CLAIM))
                    for i, w in enumerate(("A", "B"), 1)]
        race = dict(rid=RID, generation=7, table_id=CLAIM.table_id)
        proofs = [PROOF, replace(PROOF, execution="job-2")]
        with (patch.object(recovery.svc, "_session"),
              patch.object(recovery, "ticket", return_value=asdict(CLAIM)),
              patch.object(recovery, "_release") as release):
            with self.assertRaises(ValueError):
                recovery.finish_race(race, outcomes, proofs)
            outcomes[1]["won"] = False
            with self.assertRaises(ValueError):
                recovery.finish_race(race, outcomes, [PROOF, PROOF])
            release.assert_not_called()
            self.assertEqual(recovery.finish_race(race, outcomes, proofs), 8)
            release.assert_called_once()

    def test_replay_detects_metadata_only_commit(self):
        with (patch.object(snapshots, "saved", return_value=(Mock(), Mock(), None, None)),
              patch.object(snapshots, "test_versions", side_effect=[{"runs": 1}, {"runs": 1}, {"runs": 2}]),
              patch.object(snapshots, "output"),
              patch.object(writer, "write_snapshot", side_effect=ValueError("Immutable or unowned build")),
              patch.object(snapshots.svc, "build_gold", return_value=dict(ready=True, recovery=True))):
            with self.assertRaisesRegex(ValueError, "GL-43"):
                snapshots.terminal(RID)
