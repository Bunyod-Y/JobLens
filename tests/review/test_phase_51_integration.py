"""Local Spark checks for the Phase 5.1 integration corrections."""

import re
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from reproduce_phase5_inputs import LocalSparkCase

from data_platform.bronze import bronze_writer
from data_platform.quality import bronze_checks, silver_checks
from data_platform.quarantine import rejection_handler
from data_platform.silver import scd_type2, silver_service


MIGRATION = (Path(__file__).resolve().parents[2] / "data_platform" /
             "setup" / "11_observation_order_migration.sql")


class IntegrationCorrections(LocalSparkCase):
    def test_int01_quarantine_ids_and_duplicate_validation(self):
        self.view("mixed_quarantine", """
            SELECT concat('r#', repeat('a', 64), suffix) rejection_id,
                   'r' run_id, repeat('a', 64) bronze_payload_hash,
                   ref bronze_reference, key posting_key,
                   'MISSING_SOURCE_ID' rejection_reason, 1 transformation_version,
                   'UNRESOLVED' resolution_status, cast(NULL AS timestamp) resolved_at
            FROM VALUES
              ('#0', NULL, 'legacy:GB:a'),
              ('#1', NULL, NULL),
              ('', 'bronze:r:hash', 'mock:GB:silver')
            AS q(suffix, ref, key)
        """)
        self.view("rejected_postings", "SELECT * FROM mixed_quarantine")
        self.view("job_postings", "SELECT CAST(NULL AS STRING) posting_key WHERE false")
        self.view("rejection_ids", """
            SELECT rejection_id FROM mixed_quarantine WHERE bronze_reference IS NOT NULL
        """)
        with (patch.object(silver_checks, "_spark", return_value=self.local),
              patch.object(rejection_handler, "_spark", return_value=self.local)):
            linked = rejection_handler.bronze_linked_rejections()
            persisted = linked.join(self.spark.table("rejection_ids"), "rejection_id", "left_semi")
            self.assertEqual(persisted.count(), 1)
            self.assertEqual(linked.count(), 1)
            self.assertEqual(silver_checks.sl_dq_12_quarantine_consistency("s")["status"], "PASS")
            for key, status in (("mock:GB:silver", "PASS"), ("legacy:GB:a", "FAIL")):
                affected = self.spark.sql(f"SELECT '{key}' posting_key")
                self.assertEqual(
                    silver_checks.sl_dq_13_bronze_silver_reconciliation("s", affected)["status"],
                    status)
            # A real linked version must be matched by its stored ID, even if
            # other records share its run and hash.
            self.view("rejected_postings", """
                SELECT * FROM mixed_quarantine WHERE bronze_reference IS NULL
                UNION ALL SELECT * FROM mixed_quarantine WHERE bronze_reference IS NULL
            """)
            self.assertEqual(rejection_handler.bronze_linked_rejections()
                             .join(self.spark.table("rejection_ids"), "rejection_id", "left_semi")
                             .count(), 0)
            result = silver_checks.sl_dq_12_quarantine_consistency("s")
            self.assertEqual((result["status"], result["failed_record_count"]), ("FAIL", 2))

    def test_int02_migration_backfill_candidates(self):
        migration = MIGRATION.read_text(encoding="utf-8")
        blocks = re.findall(r"^BEGIN\n.*?^END;", migration, flags=re.M | re.S)
        self.assertEqual(len(blocks), 2)
        sql_parser = self.spark._jsparkSession.sessionState().sqlParser()
        for block in blocks:
            sql_parser.parsePlan(block)
        test_block = blocks[0]
        self.assertIn("FROM joblens.test.bronze_adzuna_jobs", test_block)
        self.assertNotIn("joblens.metadata.posting_observations", test_block)
        self.assertIn("FROM joblens.bronze.adzuna_jobs", blocks[1])
        self.assertNotIn("joblens.test.", blocks[1])
        self.assertIn("IF NOT EXISTS", test_block)
        self.assertIn("WHEN MATCHED AND o.observation_order IS NULL", test_block)
        self.versions()
        self.view("old_bronze", """
            SELECT * FROM adzuna_jobs
            UNION ALL SELECT 'b', source, ingested_at, request_context, payload, 'other'
            FROM adzuna_jobs WHERE run_id = 'b'
            UNION ALL
            SELECT id, 'mock', timestamp('2026-01-04'),
                   parse_json(concat('{"country_code":"GB","observation_order":', token, '}')),
                   parse_json('{"id":"007"}'), id
            FROM VALUES ('fraction','1.5'), ('bool','true'), ('text','"1"'),
                        ('overflow','2147483648'), ('negative','-1') AS bad(id,token)
        """)
        self.view("old_observations", """
            SELECT run_id, ts AS observed_at, hash AS observed_payload_hash,
                   'mock' source_id, 'mock:GB:007' posting_key, ord observation_order
            FROM VALUES
              ('a', timestamp('2026-01-01'), 'A', NULL),
              ('a', timestamp('2026-01-01'), 'A', 7),
              ('a', timestamp('2026-01-01'), 'wrong', NULL),
              ('a', timestamp('2026-01-03'), 'A', NULL),
              ('b', timestamp('2026-01-02'), 'B', NULL),
              ('legacy', timestamp('2026-01-03'), 'B', NULL)
            AS o(run_id, ts, hash, ord)
            UNION ALL
            SELECT id, timestamp('2026-01-04'), id, 'mock', 'mock:GB:007', NULL
            FROM VALUES ('fraction'), ('bool'), ('text'), ('overflow'), ('negative') AS bad(id)
        """)
        source, predicate = test_block.split("  USING (", 1)[1].split(") AS b\n  ON ", 1)
        predicate = predicate.split("  WHEN MATCHED", 1)[0]
        source = source.replace("joblens.test.bronze_adzuna_jobs", "old_bronze")
        candidates = self.spark.sql(f"""
            SELECT o.run_id, b.observation_order
            FROM old_observations o JOIN ({source}) AS b ON {predicate}
            WHERE o.observation_order IS NULL
        """).collect()
        self.assertEqual([(r.run_id, r.observation_order) for r in candidates], [("a", 0)])

    def test_int02_observation_writes_keep_authoritative_order(self):
        self.versions("2026-01-01", 2)
        incoming = self.spark.sql("""
            SELECT 'mock:GB:007' posting_key, 'A' payload_hash, 1 observation_order, 'req' request_id
        """)
        stamp = datetime(2026, 1, 1)
        bronze_writer.record_observations(incoming, "middle", "mock", stamp)
        stored = self.spark.table("jl_obs_src").first()
        self.assertEqual((stored.observation_status, stored.observation_order), ("UNCHANGED", 1))
        merge = self.merges[-1]
        self.spark._jsparkSession.sessionState().sqlParser().parsePlan(merge)
        self.assertIn("observation_order = src.observation_order", merge)
        self.assertIn("created_at, observation_order) VALUES", merge)
        self.view("posting_observations", """
            SELECT run_id, posting_key, payload_hash observed_payload_hash,
                   timestamp('2026-01-01') observed_at, observation_order, observation_status
            FROM jl_obs_src
        """)
        self.assertEqual(bronze_checks.br_dq_06_observations_reference_durable("middle")["status"], "PASS")
        bronze_writer.verify_replay_observations(incoming, "middle")
        for candidate in (incoming.selectExpr("* EXCEPT (observation_order)", "3 AS observation_order"),
                          incoming.selectExpr("* EXCEPT (payload_hash)", "'B' AS payload_hash")):
            with self.assertRaisesRegex(ValueError, "disagrees"):
                bronze_writer.verify_replay_observations(candidate, "middle")
        self.view("unresolved_observation", """
            SELECT * EXCEPT (observation_order), CAST(NULL AS INT) observation_order
            FROM posting_observations
        """)
        self.spark.table("unresolved_observation").createOrReplaceTempView("posting_observations")
        self.assertEqual(bronze_checks.br_dq_06_observations_reference_durable("middle")["status"], "FAIL")

    def test_int03_late_ties_replay_and_rebuild_equivalence(self):
        extra = set(scd_type2.TRACKED_ATTRIBUTES) | {
            "salary_midpoint", "salary_is_valid", "original_url", "published_at"
        }
        self.view("silver_events", """
            SELECT concat('mock:GB:', id) posting_key, id AS source_job_id, 'mock' source,
                   'GB' country_code, timestamp(ts) ingested_at, run_id, obs observation_order,
                   digest business_hash, concat(digest,run_id) payload_hash, late,
                   CAST(array() AS ARRAY<STRING>) quality_flags,
        """ + ", ".join(f"NULL AS {col}" for col in sorted(extra)) + """
            FROM VALUES
              ('a','2026-01-01','a0',0,'A',false),
              ('a','2026-01-02','a1',1,'B',false),
              ('a','2026-01-02','a4',0,'X',true),
              ('a','2026-01-02','a2',3,'X',true),
              ('a','2026-01-02','a3',3,'A',true),
              ('b','2026-01-01','b0',0,'Z',false)
            AS e(id,ts,run_id,obs,digest,late)
        """)
        events = self.spark.table("silver_events")
        initial = events.where("NOT late")
        process_at = datetime(2026, 1, 4)

        def build(batch):
            return scd_type2.build_versions(batch, 1, 1, process_at)

        self.assertEqual([r.business_hash for r in build(initial).where("posting_key = 'mock:GB:a'")
                          .orderBy("version_number").collect()], ["A", "B"])
        # The three late events share the existing maximum timestamp. Only a
        # closed lower boundary selects them with a zero-overlap checkpoint.
        watermark = self.spark.sql("SELECT unix_micros(timestamp('2026-01-02')) AS us").first().us
        selected = events.where(silver_service._bronze_window_predicate(watermark, 0))
        self.assertEqual(selected.where("late").count(), 3)
        affected = selected.select("posting_key").distinct()
        rebuilt_keys = build(events.join(affected, "posting_key", "left_semi"))
        unaffected = build(initial.join(affected, "posting_key", "left_anti"))
        incremental = rebuilt_keys.unionByName(unaffected)
        full = build(events)
        replay = build(events.orderBy("run_id", ascending=False))

        def ordered(history):
            return history.orderBy("posting_key", "version_number").collect()

        reference = ordered(full)
        self.assertEqual(ordered(incremental), reference)
        self.assertEqual(ordered(replay), reference)
        # The tied winner matches the preceding business state. Its
        # intermediate losing states must not create validity windows.
        self.assertEqual([(r.posting_key, r.business_hash, r.valid_to) for r in reference],
                         [("mock:GB:a", "A", None), ("mock:GB:b", "Z", None)])
        current = scd_type2.build_current(full, events, 1, 1, process_at)
        self.assertEqual(current.where("posting_key = 'mock:GB:a'").first().latest_source_run_id, "a3")
        # Replay without a3: position takes precedence over run ID, and the
        # known state change must close the prior interval at a later time.
        history = build(events.where("run_id <> 'a3'"))
        a_rows = ordered(history.where("posting_key = 'mock:GB:a'"))
        self.assertEqual([r.effective_source_run_id for r in a_rows], ["a0", "a2"])
        self.assertEqual(a_rows[0].valid_to, a_rows[1].valid_from)
        self.assertGreater(a_rows[0].valid_to, a_rows[0].valid_from)
        self.assertEqual(events.count(), 6)

        # An older arrival within the configured overlap splits the previous
        # interval and the per-key rebuild agrees with a full rebuild.
        older = events.where("run_id = 'a1'").selectExpr(
            "* EXCEPT (ingested_at, run_id, payload_hash, business_hash)",
            "timestamp('2026-01-01 12:00:00') AS ingested_at",
            "'a-old' AS run_id", "'old-hash' AS payload_hash", "'C' AS business_hash")
        with_older = events.unionByName(older)
        window = silver_service._bronze_window_predicate(watermark, 43200)
        overlap_rows = with_older.where(window)
        self.assertEqual(overlap_rows.where("run_id = 'a-old'").count(), 1)
        overlap_keys = overlap_rows.select("posting_key").distinct()
        rebuilt = build(with_older.join(overlap_keys, "posting_key", "left_semi"))
        stable = build(events.join(overlap_keys, "posting_key", "left_anti"))
        reference = ordered(build(with_older))
        self.assertEqual(ordered(rebuilt.unionByName(stable)), reference)
        a_rows = [r for r in reference if r.posting_key == "mock:GB:a"]
        self.assertEqual([r.business_hash for r in a_rows], ["A", "C", "A"])
        for left, right in zip(a_rows, a_rows[1:]):
            self.assertEqual(left.valid_to, right.valid_from)
            self.assertGreater(left.valid_to, left.valid_from)
