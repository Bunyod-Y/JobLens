"""Driver-side tests only. No remote, catalog or Delta access."""
from dataclasses import asdict, replace
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from tests.gold_runtime import safety, recovery, snapshots
from data_platform.gold import gold_service as svc, ownership, writer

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


class ContentionClassificationTests(unittest.TestCase):
    """Regression tests for contend() conflict condition classification (GL-H45).

    Covers GL-H45-001 (ROW_LEVEL_CHANGES), GL-H45-002 (non-callable getCondition),
    GL-H45-003 (raising getCondition), and D2 (unhashable condition).
    """

    RID = "a635f47a-bb49-447a-92db-c5f2ab004387"
    TABLE_ID = "joblens.test.metadata_gold_writer_guard"
    GENERATION = 7
    BARRIER = "joblens.test.gold6h_00000000000000000000000000000001"
    BARRIER_ID = "barrier-id-1"

    def _make_spark(self):
        spark = Mock()
        spark.table.return_value.limit.return_value.collect.return_value = [
            Mock(worker="A"), Mock(worker="B")
        ]
        spark.sql.return_value.collect.return_value = []
        return spark

    def _run_contend(self, exc, worker="B", execution="exec-b", call_read=True):
        """Run contend() with acquire raising `exc`.

        When call_read is True, fake_acquire triggers _read (now gated) so
        armed becomes True before the exception propagates.
        """
        spark = self._make_spark()

        def fake_acquire(spark, run_id):
            if call_read:
                ownership._read(spark, self.TABLE_ID)
            raise exc

        race = dict(
            rid=self.RID,
            generation=self.GENERATION,
            table_id=self.TABLE_ID,
            barrier=self.BARRIER,
            barrier_id=self.BARRIER_ID,
        )
        claim_dict = {"run_id": self.RID, "table_id": self.TABLE_ID,
                      "generation": self.GENERATION + 1}

        with (patch.object(svc, "_session", return_value=spark),
              patch.object(recovery, "stamp", return_value=(self.BARRIER_ID, 1)),
              patch.object(ownership, "_target",
                           return_value=(self.TABLE_ID, self.TABLE_ID)),
              patch.object(ownership, "_read",
                           return_value=Mock(owner=None, generation=self.GENERATION)),
              patch.object(ownership, "acquire", side_effect=fake_acquire),
              patch.object(recovery, "ticket", return_value=claim_dict)):
            return recovery.contend(race, worker, execution)

    # --- GL-H45-001: observed legitimate condition --------------------------

    def test_row_level_changes_is_confirmed_loss(self):
        """DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES yields won=False."""

        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES"

        result = self._run_contend(Exc())
        self.assertEqual(result["won"], False)
        self.assertEqual(result["worker"], "B")
        self.assertEqual(result["execution"], "exec-b")
        self.assertEqual(result["reason"], "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES")
        self.assertEqual(result["claim"]["run_id"], self.RID)
        self.assertEqual(result["claim"]["table_id"], self.TABLE_ID)

    # --- Previously supported conditions still accepted ---------------------

    def test_plain_append_is_confirmed_loss(self):
        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_APPEND"

        result = self._run_contend(Exc())
        self.assertEqual(result["won"], False)

    def test_write_conflict_is_confirmed_loss(self):
        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_WRITE"

        result = self._run_contend(Exc())
        self.assertEqual(result["won"], False)

    def test_delete_read_conflict_is_confirmed_loss(self):
        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_DELETE_READ"

        result = self._run_contend(Exc())
        self.assertEqual(result["won"], False)

    def test_delete_delete_conflict_is_confirmed_loss(self):
        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_DELETE_DELETE"

        result = self._run_contend(Exc())
        self.assertEqual(result["won"], False)

    # --- Fail-closed: unknown / missing / malformed conditions --------------

    def test_unknown_condition_is_re_raised(self):
        """Unknown string condition -> original exception re-raised (fail closed)."""

        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_UNKNOWN"

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_missing_getCondition_is_re_raised(self):
        """No getCondition attribute -> original exception re-raised."""

        class Exc(Exception):
            pass

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_non_callable_getCondition_is_re_raised(self):  # GL-H45-002
        """Non-callable getCondition -> original exception re-raised, not TypeError."""

        class Exc(Exception):
            getCondition = "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES"

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_raising_getCondition_is_re_raised(self):  # GL-H45-003
        """getCondition() that raises -> original exception re-raised, not the inner error."""

        class Exc(Exception):
            def getCondition(self):
                raise RuntimeError("condition lookup failed")

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_raising_getCondition_property_is_re_raised(self):  # GL-H45-004
        """Raising getCondition property -> original exception re-raised."""

        class Exc(Exception):
            @property
            def getCondition(self):
                raise RuntimeError("property lookup failed")

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_raising_getattr_is_re_raised(self):  # GL-H45-004
        """Raising __getattr__ accessor for getCondition -> original exception re-raised."""

        class Exc(Exception):
            def __getattr__(self, name):
                if name == "getCondition":
                    raise RuntimeError("__getattr__ failed")
                raise AttributeError(name)

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_str_subclass_condition_is_re_raised(self):  # GL-H45-004
        """Custom str subclass with overridden equality -> not accepted as supported."""

        class StrSub(str):
            def __eq__(self, other):
                return True

        class Exc(Exception):
            def getCondition(self):
                return StrSub("DELTA_CONCURRENT_APPEND")

        # type(condition) is str rejects str subclasses, so original exception re-raised
        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_unhashable_condition_is_re_raised(self):  # D2 regression guard
        """Unhashable condition (list) -> original exception re-raised, no crash.

        Preserved as a regression guard; D2 is not classified as an original
        implementation defect (the tuple-based membership never raised TypeError
        for a list - that artifact appeared only in a set-based reproduction).
        """

        class Exc(Exception):
            def getCondition(self):
                return ["DELTA_CONCURRENT_APPEND"]

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_non_string_condition_is_re_raised(self):
        """Non-string condition (int) -> original exception re-raised."""

        class Exc(Exception):
            def getCondition(self):
                return 12345

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    def test_similar_unapproved_suffix_is_re_raised(self):
        """Similar but unapproved suffix -> original exception re-raised."""

        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES.EXTRA"

        with self.assertRaises(Exc):
            self._run_contend(Exc())

    # --- Armed-state checks preserved --------------------------------------

    def test_supported_condition_but_not_armed_is_re_raised(self):
        """A supported condition loses when armed is False (armed check kept)."""

        class Exc(Exception):
            def getCondition(self):
                return "DELTA_CONCURRENT_APPEND"

        # call_read=False -> _read never invoked -> armed stays False
        with self.assertRaises(Exc):
            self._run_contend(Exc(), call_read=False)

    # --- Winner behavior unchanged -----------------------------------------

    def test_winner_behavior_unchanged(self):
        """When acquire succeeds, contend returns won=True and calls check."""
        spark = self._make_spark()
        claim = ownership.Claim(
            self.TABLE_ID, self.TABLE_ID, self.RID, "a" * 32, 8)

        race = dict(
            rid=self.RID,
            generation=self.GENERATION,
            table_id=self.TABLE_ID,
            barrier=self.BARRIER,
            barrier_id=self.BARRIER_ID,
        )

        with (patch.object(svc, "_session", return_value=spark),
              patch.object(recovery, "stamp", return_value=(self.BARRIER_ID, 1)),
              patch.object(ownership, "_target",
                           return_value=(self.TABLE_ID, self.TABLE_ID)),
              patch.object(ownership, "_read",
                           return_value=Mock(owner=None, generation=self.GENERATION)),
              patch.object(ownership, "acquire", return_value=claim),
              patch.object(ownership.Claim, "check") as mock_check,
              patch.object(recovery, "ticket", return_value={"run_id": self.RID})):
            result = recovery.contend(race, "A", "exec-a")

        self.assertEqual(result["won"], True)
        self.assertEqual(result["worker"], "A")
        self.assertEqual(result["execution"], "exec-a")
        mock_check.assert_called_once_with(spark)

