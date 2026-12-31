"""Complete nights with the real publisher and the real health check over one database."""
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta
import io
import json
import threading
import unittest
from unittest import mock

from data_platform.monitoring import health as health_module
from data_platform.orchestration import context, stages, state as st, termination as tm
from data_platform.orchestration.stages import ExecutionIncomplete, HealthNotRecorded, Refused
from data_platform.publishing.delta_adapters import open_delta_control
from data_platform.publishing.errors import PublicationError, PublisherBusy, UnsettledWrite
from data_platform.publishing.guard import TERMINATION_CONFIRMED
from tests.orchestration.durable_support import OBJECTS, DurableWorld, Killed
from tests.orchestration.support import NOW
from tests.publishing.delta_support import DeltaError

STAGES = ("ingest_bronze", "transform_silver", "build_gold", "rehearse_publication")
LAST = ("rehearse_publication",)


class NightCase(unittest.TestCase):
    def world(self, nights=1, **options):
        """`nights` complete nights. Later calls continue on the following day."""
        world = DurableWorld(self, **options)
        for number in range(nights):
            self.assertEqual(world.night(**self.day(world, number)), {})
        return world

    def day(self, world, number):
        """Parameters of night `number`, with its own job run."""
        world.now = NOW + timedelta(days=number)
        return dict(day=(date(2026, 12, 31) + timedelta(days=number)).isoformat(), job=str(number + 1))

    def free_publisher(self, world):
        """What an operator does after proving that the old publisher ended."""
        guard = open_delta_control(world.spark).guard
        state = guard.inspect()
        guard.force_release(generation=state["generation"], token=state["owner"]["token"],
                            holder=state["owner"]["holder"], confirmation=TERMINATION_CONFIRMED)

    def assert_settled(self, world):
        self.assertTrue(world.store.guard().free)
        self.assertIsNone(world.publisher()["owner"])


class Success(NightCase):
    def test_a_night_publishes_durably_and_the_next_one_replaces_it(self):
        world = self.world()
        first, row = world.sid(), world.row()
        self.assertEqual((row.status, row.publication["durable"], row.publication["status"]),
                         (st.COMPLETE, True, "PUBLISHED"))
        self.assertEqual((world.live_id(), len(world.live_files())), (first, 4))
        pointer = json.loads(world.pointer())
        self.assertEqual((row.publication["published_at"], row.publication["expires_at"]),
                         (pointer["published_at"], pointer["expires_at"]))
        lifetime = [datetime.fromisoformat(pointer[name]) for name in ("published_at", "expires_at")]
        self.assertEqual(lifetime[1] - lifetime[0], timedelta(hours=30))
        old = world.live_files()
        second = self.day(world, 1)
        self.assertEqual(world.night(**second), {})
        self.assertEqual(world.statuses(), {first: "SUPERSEDED", world.sid(**second): "PUBLISHED"})
        self.assertEqual(world.live_id(), world.sid(**second))
        kept = {row[0]: bytes(row[1]) for row in world.spark.run(f"SELECT object_key, content FROM {OBJECTS}")}
        self.assertEqual({key: kept[key] for key in old if key != "data/current.json"},
                         {key: data for key, data in old.items() if key != "data/current.json"})
        self.assert_settled(world)

    def test_the_health_of_a_good_night_is_ok_and_belongs_to_it(self):
        world = self.world()
        report = world.health()
        self.assertEqual(report["status"], "OK", [item for item in report["checks"] if item["status"] != "OK"])
        self.assertEqual((report["execution_id"], report["job_run_id"]), (world.row().execution_id, "1"))
        self.assertEqual(world.health_rows(), [report])
        self.assertEqual(len(list(world.folder.iterdir())), 2)  # the archive copy and latest.json

    def test_repeating_the_publication_or_the_closing_task_changes_nothing(self):
        world = DurableWorld(self)
        for name in ("open_execution", *STAGES):
            world.task(name)
        files, count = world.live_files(), len(world.statuses())
        world.task("rehearse_publication")
        self.assertEqual((world.live_files(), len(world.statuses())), (files, count))
        world.task("close_execution")
        world.task("close_execution")
        self.assertEqual((world.live_files(), world.row().status), (files, st.COMPLETE))
        self.assertEqual(len(world.health_rows()), 2)  # a new observation each time


class FailedPublication(NightCase):
    def failed_night(self, world, night, prepare):
        before = world.live_files(), world.statuses()
        prepare(night)
        errors = world.night(**night)
        self.assertIsInstance(errors["close_execution"], ExecutionIncomplete)
        self.assertEqual(world.live_files(), before[0])
        self.assertEqual({key: status for key, status in world.statuses().items() if key in before[1]}, before[1])
        self.assertEqual(world.row(**night).status, st.FAILED)
        self.assert_settled(world)
        self.assertEqual(world.health()["status"], "CRITICAL")
        return errors

    def conflict(self, world):
        """Another object already has the name of a file of the coming snapshot."""
        def prepare(night):
            execution = world.execution(**night)
            run = context.stage_run_id(execution.execution_id, "gold", 0)
            open_delta_control(world.spark).storage.create(
                f"data/v/{stages.snapshot_id(run)}/jobs.json", b"{}", cache_control="x")
        return prepare

    def test_a_conflicting_file_leaves_the_previous_snapshot_live(self):
        world = self.world()
        night = self.day(world, 1)
        self.failed_night(world, night, self.conflict(world))
        self.assertEqual(world.row(**night).error_code, "publication_not_rehearsed")
        self.assertEqual(world.statuses()[world.sid(**night)], "FAILED")
        # A failed snapshot is never published. The same evening can be built again under a new label.
        self.assertIn("rehearse_publication", world.night(tasks=LAST, **night))
        again = {**night, "label": "again", "job": "9"}
        self.assertEqual(world.night(**again), {})
        self.assertEqual(world.live_id(), world.sid(**again))

    def test_a_failure_before_the_publication_leaves_it_live_too(self):
        for stage in ("bronze", "silver", "gold"):
            with self.subTest(stage=stage):
                world = self.world()
                self.failed_night(world, self.day(world, 1), lambda night: world.script.update({stage: ["FAILED"]}))

    def test_an_unverifiable_right_never_publishes_and_a_repair_completes_the_night(self):
        world = self.world()
        night = self.day(world, 1)
        world.gold.ready = {}
        real = world.gold.load
        world.gold.load = mock.Mock(side_effect=RuntimeError("Gold cannot be read"))
        self.failed_night(world, night, lambda _: None)
        world.gold.load = real
        self.assertEqual(world.night(tasks=LAST, **night), {})
        self.assertEqual((world.row(**night).status, world.live_id()), (st.COMPLETE, world.sid(**night)))

    def after_activation(self, world, change):
        """Calls ``change`` as soon as the pointer of the next night was written."""
        real = world.spark.sql

        def sql(text, args=None):
            result = real(text, args)
            if text.startswith("UPDATE") and OBJECTS in text and (args or {}).get("key") == "data/current.json":
                change()
            return result
        return mock.patch.object(world.spark, "sql", sql)

    def test_a_short_outage_of_the_permission_table_does_not_take_the_snapshot_offline(self):
        world = self.world()
        night, answers = self.day(world, 1), []
        real = world.authority.evaluate

        def evaluate(*request):
            if answers:
                raise answers.pop()
            return real(*request)
        with self.after_activation(world, lambda: answers.extend([TimeoutError()] * 3)), \
                mock.patch.object(world.authority, "evaluate", evaluate):
            self.assertEqual(world.night(**night), {})
        self.assertEqual((answers, world.pauses), ([], [10, 10, 10]))
        self.assertEqual((world.row(**night).status, world.live_id()), (st.COMPLETE, world.sid(**night)))

    def test_a_long_outage_right_after_the_activation_withdraws_the_snapshot(self):
        """Documented and intended: without a proven right nothing stays public."""
        world = self.world()
        night = self.day(world, 1)
        with self.after_activation(world, lambda: setattr(world.authority, "fail", TimeoutError())):
            self.assertIn("rehearse_publication", world.night(**night))
        self.assertEqual(world.pauses, [10, 10, 10])  # bounded for the whole publication
        self.assertEqual((world.live_id(), world.row(**night).status), (None, st.FAILED))
        self.assertEqual(world.statuses()[world.sid(**night)], "SUPERSEDED")
        self.assert_settled(world)
        world.authority.fail = None
        self.assertIn("rehearse_publication", world.night(tasks=LAST, **night))  # never published again
        again = {**night, "label": "again", "job": "9"}
        self.assertEqual((world.night(**again), world.live_id()), ({}, world.sid(**again)))

    def test_a_denied_right_is_not_asked_again(self):
        world = self.world()
        night = self.day(world, 1)
        world.authority.revoke("mock", "PUBLICATION") if ("mock", "PUBLICATION") in world.authority.rows else \
            world.authority.revoke(*next(iter(world.authority.rows)))
        self.assertIn("rehearse_publication", world.night(**night))
        self.assertEqual((world.pauses, world.live_id(), world.row(**night).status), ([], None, st.FAILED))

    def test_an_expired_snapshot_does_not_complete_a_night(self):
        world = DurableWorld(self)
        for name in ("open_execution", *STAGES):
            world.task(name)
        world.now += timedelta(hours=30)
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution")
        self.assertEqual((world.row().status, world.row().error_code), (st.FAILED, "publication_not_live"))

    def test_a_pointer_that_cannot_be_read_neither_completes_nor_fails_a_publication(self):
        world = self.world()
        run_id = world.row().gold_run_id
        self.assertIs(stages._published(run_id, world.now), True)
        self.assertIs(stages._published(context.stage_run_id(world.row().execution_id, "gold", 5), world.now), False)
        for content in (b"{}", b"\xff", b"[]"):
            with mock.patch("data_platform.publishing.delta_adapters.DeltaSnapshotStorage.read",
                            return_value=mock.Mock(data=content)):
                self.assertIsNone(stages._published(run_id, world.now))

    def test_a_night_is_not_complete_when_its_snapshot_is_no_longer_live(self):
        world = DurableWorld(self)
        for name in ("open_execution", *STAGES):
            world.task(name)
        world.spark.run(f"DELETE FROM {OBJECTS} WHERE object_key = 'data/current.json'")
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution")
        self.assertEqual((world.row().status, world.row().error_code), (st.FAILED, "publication_not_live"))

    def test_without_the_tables_a_night_does_no_work_and_blocks_nothing(self):
        world = DurableWorld(self, publication=False)
        errors = world.night()
        self.assertIsInstance(errors["open_execution"], Refused)
        self.assertIn("setup script 19", str(errors["open_execution"]))
        self.assertEqual((world.calls, world.row()), ([], None))
        self.assertTrue(world.store.guard().free)


class InterruptedPublication(NightCase):
    """The second night is interrupted at every write of its publication."""

    def ready(self):
        world = self.world()
        night = self.day(world, 1)
        for name in ("open_execution", *STAGES[:-1]):
            world.task(name, **night)
        world.spark.count, world.old = 0, world.live_files()
        return world, night

    def total(self):
        world, night = self.ready()
        world.task("rehearse_publication", **night)
        return world.spark.count, world.live_files()

    def assert_whole(self, world, new):
        """A reader sees the old or the new snapshot, never a mixture and never nothing."""
        self.assertIn(world.live_files(), (world.old, new))

    def test_a_kill_at_every_write_never_loses_the_old_snapshot_and_a_repair_completes(self):
        total, new = self.total()
        self.assertGreater(total, 10)
        held = 0
        for number in range(1, total + 1):
            for fault in ("kill", "kill after"):
                with self.subTest(write=number, fault=fault):
                    world, night = self.ready()
                    world.spark.fault = {number: fault}
                    with self.assertRaises(Killed):
                        world.task("rehearse_publication", **night)
                    world.spark.fault, world.spark.dead = {}, False  # a new process
                    self.assert_whole(world, new)
                    owned = world.publisher()["owner"] is not None
                    held += owned
                    if owned:
                        count = world.spark.count
                        with self.assertRaises(PublisherBusy):  # the retry of the task writes nothing
                            world.task("rehearse_publication", **night)
                        self.assertEqual(world.spark.count, count)
                    with self.assertRaises(ExecutionIncomplete):
                        world.task("close_execution", **night)
                    row = world.row(**night)
                    self.assertEqual((row.status, row.error_code), (
                        st.INTERRUPTED, "publication_ownership_unsettled" if owned else "publication_unsettled"))
                    self.assertFalse(world.store.guard().free)
                    if owned:
                        self.free_publisher(world)
                    self.assertEqual(world.night(tasks=LAST, **night), {})
                    self.assertEqual((world.row(**night).status, world.live_files()), (st.COMPLETE, new))
                    self.assert_settled(world)
        self.assertGreater(held, total)

    def test_an_unknown_answer_at_every_write_is_never_repeated_blindly(self):
        total, new = self.total()
        for number in range(1, total + 1):
            for fault in ("before", "after"):
                with self.subTest(write=number, fault=fault):
                    world, night = self.ready()
                    world.spark.fault = {number: fault}
                    try:
                        world.task("rehearse_publication", **night)
                    except PublicationError as failure:
                        # A lost statement keeps the guard. The first write is the acquisition itself.
                        self.assertEqual(world.publisher()["owner"] is not None, fault == "before" and number > 1)
                        self.assertEqual(isinstance(failure, UnsettledWrite), fault == "before")
                    else:
                        self.assertEqual(world.live_files(), new)
                        continue
                    self.assert_whole(world, new)
                    world.spark.fault = {}
                    owned = world.publisher()["owner"] is not None
                    with self.assertRaises(ExecutionIncomplete):
                        world.task("close_execution", **night)
                    self.assertEqual(world.row(**night).status, st.INTERRUPTED)
                    self.assertFalse(world.store.guard().free)
                    if owned:
                        self.free_publisher(world)
                    self.assertEqual(world.night(tasks=LAST, **night), {})
                    self.assertEqual(world.live_files(), new)

    def test_a_lost_write_keeps_admission_and_the_publisher_until_an_operator_acted(self):
        """Every write: also of the registry, and the acquisition of the guard itself, after which
        the guard is still free and only the night remembers the open write."""
        total, _ = self.total()
        lost = []
        for number in range(1, total + 1):
            world, night = self.ready()
            world.spark.fault = {number: "before"}
            try:
                world.task("rehearse_publication", **night)
            except PublicationError:
                pass
            else:
                continue
            lost.append(number)
            with self.subTest(write=number):
                self.assertEqual(world.publisher()["owner"] is not None, number > 1)
                with self.assertRaises(ExecutionIncomplete):
                    world.task("close_execution", **night)
                self.assertEqual(world.row(**night).error_code,
                                 "publication_ownership_unsettled" if number > 1 else "publication_unsettled")
                later, calls = self.day(world, 2), len(world.calls)
                self.assertIsInstance(world.night(**later)["open_execution"], Refused)  # no proof
                self.assertEqual(len(world.calls), calls)
                # The proof covers every statement, so the lost one landed before it or never.
                world.land()
                world.ended = {"2"}
                if number == total:  # the release of the guard landed: nothing is left to free
                    self.assertIsNone(world.publisher()["owner"])
                else:
                    errors = world.night(**later)
                    self.assertIn("publisher guard is held", str(errors["open_execution"]))
                    self.assertEqual(len(world.calls), calls)
                    self.free_publisher(world)
                errors = world.night(**later)
                self.assertEqual((errors, world.live_id()), ({}, world.sid(**later)))
                self.assert_settled(world)
        self.assertEqual((lost[0], lost[-1]), (1, total))
        self.assertGreater(len(lost), 8)

    def test_an_interruption_that_the_process_survives_keeps_ownership(self):
        total, new = self.total()
        for number in range(1, total + 1):
            with self.subTest(write=number):
                world, night = self.ready()
                world.spark.fault = {number: "interrupt"}
                with self.assertRaises(KeyboardInterrupt):
                    world.task("rehearse_publication", **night)
                self.assertEqual(world.publisher()["owner"] is not None, number > 1)
                world.spark.fault = {}
                with self.assertRaises(ExecutionIncomplete):
                    world.task("close_execution", **night)
                self.assertEqual(world.row(**night).status, st.INTERRUPTED)
                self.assertFalse(world.store.guard().free)
                world.land()
                self.assert_whole(world, new)
                self.free_publisher(world) if world.publisher()["owner"] is not None else None
                self.assertEqual(world.night(tasks=LAST, **night), {})
                self.assertEqual(world.live_files(), new)

    def refused(self, fault):
        """A publication that must fail because a file has other content, with one more fault."""
        world, night = self.ready()
        FailedPublication.conflict(self, world)(night)
        world.spark.count, world.spark.fault = 0, fault
        with self.assertRaises(PublicationError):
            world.task("rehearse_publication", **night)
        count, world.spark.fault = world.spark.count, {}
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution", **night)
        return world, world.row(**night), count

    def test_a_refused_publication_is_only_failed_when_none_of_its_writes_was_lost(self):
        world, row, total = self.refused({})
        self.assertEqual((row.status, row.error_code), (st.FAILED, "publication_not_rehearsed"))
        self.assert_settled(world)
        self.assertGreater(total, 3)
        for number in range(1, total + 1):
            with self.subTest(write=number):
                world, row, _ = self.refused({number: "before"})
                self.assertEqual(row.status, st.INTERRUPTED)
                self.assertEqual(world.live_files(), world.old)

    def test_a_later_refusal_does_not_settle_an_earlier_unknown_write(self):
        world, night = self.ready()
        world.spark.fault = {1: "before"}
        with self.assertRaises(PublicationError):
            world.task("rehearse_publication", **night)
        world.spark.fault = {}
        with mock.patch.object(world.gold, "load", side_effect=RuntimeError("Gold cannot be read")), \
                self.assertRaises(Exception):
            world.task("rehearse_publication", **night)
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution", **night)
        self.assertEqual(world.row(**night).error_code, "publication_unsettled")

    def failing_read(self, world, number):
        """Only this read of the publication tables fails, or none with number 0."""
        real, count = world.spark.sql, []

        def sql(text, args=None):
            if text.lstrip().startswith("SELECT") and "metadata_publi" in text:
                count.append(text)
                if len(count) == number:
                    raise DeltaError()
            return real(text, args)
        return mock.patch.object(world.spark, "sql", sql), count

    def test_a_live_snapshot_is_never_reported_as_a_failed_publication(self):
        """Every read of the publication fails once, also those after the pointer was written."""
        world, night = self.ready()
        patch, count = self.failing_read(world, 0)
        with patch:
            world.task("rehearse_publication", **night)
        new, seen = world.live_files(), set()
        self.assertGreater(len(count), 25)
        for number in range(1, len(count) + 1):
            with self.subTest(read=number):
                world, night = self.ready()
                patch, _ = self.failing_read(world, number)
                try:
                    with patch:
                        world.task("rehearse_publication", **night)
                except PublicationError:
                    with self.assertRaises(ExecutionIncomplete):
                        world.task("close_execution", **night)
                    status, live = world.row(**night).status, world.live_files() == new
                    seen.add((status, live))
                    self.assertFalse(status == st.FAILED and live)
                    self.free_publisher(world) if world.publisher()["owner"] is not None else None
                    self.assertEqual(world.night(tasks=LAST, **night), {})
                self.assertEqual(world.live_files(), new)
        self.assertLessEqual({(st.FAILED, False), (st.INTERRUPTED, True)}, seen)

    def test_a_conflict_at_every_write_is_repeated_and_harmless(self):
        total, new = self.total()
        for number in range(1, total + 1):
            with self.subTest(write=number):
                world, night = self.ready()
                world.spark.fault = {number: "conflict"}
                try:
                    world.task("rehearse_publication", **night)
                except PublisherBusy:  # the guard never waits
                    self.assertEqual(number, 1)
                    continue
                self.assertEqual(world.live_files(), new)

    def interrupted(self):
        """A night whose pointer write has no known outcome."""
        world, night = self.ready()
        world.spark.fault = {number: "before" for number in range(1, 99)}
        real, seen = world.spark.sql, []

        def sql(text, args=None):
            if OBJECTS in text and text.startswith("UPDATE"):
                seen.append(text)
                raise DeltaError()
            world.spark.fault = {}
            return real(text, args)
        with mock.patch.object(world.spark, "sql", sql), self.assertRaises(UnsettledWrite):
            world.task("rehearse_publication", **night)
        self.assertEqual(len(seen), 1)
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution", **night)
        return world, night

    def test_an_unsettled_publication_is_never_taken_over(self):
        world, night = self.interrupted()
        self.assertEqual(world.row(**night).status, st.INTERRUPTED)
        guard, publisher = world.store.guard(), tuple(world.publisher())
        world.ended = {"2"}  # even with complete proof about the job run
        later = self.day(world, 2)
        calls = len(world.calls)
        errors = world.night(**later)
        self.assertIsInstance(errors["open_execution"], Refused)
        self.assertIn("publisher guard is held", str(errors["open_execution"]))
        self.assertEqual((len(world.calls), tuple(world.publisher())), (calls, publisher))
        after = world.store.guard()
        self.assertEqual((after.execution_id, after.job_run_id), (guard.execution_id, guard.job_run_id))
        self.assertEqual(world.live_files(), world.old)

    def test_a_late_pointer_after_the_release_does_not_corrupt_the_next_night(self):
        world, night = self.interrupted()
        self.free_publisher(world)
        control = open_delta_control(world.spark)
        record = control.registry.get(world.sid(**night))
        # The lost statement lands now: its condition, the old version, still holds.
        from data_platform.publishing.exporter import JsonSnapshotExporter
        from data_platform.publishing.canonical import utc_micros
        pointer = JsonSnapshotExporter().pointer_bytes(record.snapshot_id, utc_micros(record.published_at),
                                                       utc_micros(record.expires_at))
        control.storage.replace("data/current.json", pointer, cache_control="no-store",
                                expected_version=control.storage.read("data/current.json").version)
        world.ended = {"2"}
        later = self.day(world, 2)
        self.assertEqual(world.night(**later), {})
        self.assertEqual(world.live_id(), world.sid(**later))
        self.assertEqual(world.statuses()[world.sid(**night)], "SUPERSEDED")
        self.assert_settled(world)


class Health(NightCase):
    def record_failing(self, part):
        """`record` stops at the table, the archive file or latest.json."""
        real_open, opened = open, []

        def broken_open(path, mode="r", **options):
            if "x" in mode or "w" in mode:
                opened.append(path)
                if len(opened) == {"archive": 1, "latest": 2}.get(part):
                    raise OSError("the volume does not answer")
            return real_open(path, mode, **options)
        return mock.patch.object(health_module, "open", broken_open, create=True)

    def fail_table(self, world, number=1):
        world.spark.count, world.spark.fault = 0, {}
        real = world.spark.sql

        def sql(text, args=None):
            if text.startswith("INSERT") and "operational_health" in text:
                raise DeltaError()
            return real(text, args)
        return mock.patch.object(world.spark, "sql", sql)

    def test_a_partly_recorded_health_fails_the_task_and_says_what_exists(self):
        for part, found in (("table", "nothing"), ("archive", "table"), ("latest", "table")):
            with self.subTest(part=part):
                world = DurableWorld(self)
                for name in ("open_execution", *STAGES):
                    world.task(name)
                with self.fail_table(world) if part == "table" else self.record_failing(part), \
                        self.assertRaises(HealthNotRecorded) as caught:
                    world.task("close_execution")
                self.assertIn(f"found: {found}", str(caught.exception))
                # The night itself is settled and stays complete. A repair records its health.
                self.assertEqual(world.row().status, st.COMPLETE)
                self.assert_settled(world)
                world.task("close_execution")
                self.assertEqual(world.health()["status"], "OK")

    def test_a_file_that_was_cut_off_is_noticed(self):
        world = DurableWorld(self)
        for name in ("open_execution", *STAGES):
            world.task(name)
        real = health_module.record

        def cut(spark, report):
            real(spark, report)
            world.latest.write_text(world.latest.read_text()[:-9])
        with mock.patch.object(health_module, "record", cut), self.assertRaises(HealthNotRecorded) as caught:
            world.task("close_execution")
        self.assertIn("found: table", str(caught.exception))

    def test_the_failure_of_the_night_is_never_replaced(self):
        for failure in ("evaluate", "record"):
            with self.subTest(monitoring=failure):
                world = self.world()
                night = self.day(world, 1)
                world.script["silver"] = ["FAILED"]
                with mock.patch.object(health_module, failure, side_effect=RuntimeError("no monitoring")):
                    errors = world.night(**night)
                self.assertIsInstance(errors["close_execution"], ExecutionIncomplete)
                self.assertIn("silver_failed", str(errors["close_execution"]))
                self.assertIn("health of the night was not recorded", errors["close_execution"].__notes__[0])
                self.assertEqual(world.row(**night).status, st.FAILED)

    def test_a_failure_to_close_is_reported_although_the_health_is_recorded(self):
        world = DurableWorld(self)
        for name in ("open_execution", *STAGES):
            world.task(name)
        with mock.patch.object(world.store, "release", side_effect=st.StateConflict("not confirmed")), \
                self.assertRaises(st.StateConflict):
            world.task("close_execution")
        self.assertEqual(len(world.health_rows()), 1)

    def test_a_replay_by_another_job_run_writes_nothing_at_all(self):
        world = self.world()
        report, rows, files = world.health(), world.health_rows(), sorted(world.folder.iterdir())
        world.spark.statements.clear()
        self.assertEqual(world.night(job="7"), {})
        self.assertEqual((world.health(), world.health_rows(), sorted(world.folder.iterdir())), (report, rows, files))
        self.assertFalse([text for text in world.spark.statements if "operational_health" in text])

    def test_a_refused_start_keeps_the_known_outcome_of_the_night(self):
        world, night = InterruptedPublication.interrupted(self)
        self.free_publisher(world)
        self.assertIsInstance(world.night(**{**night, "job": "7"})["open_execution"], Refused)
        report = world.health()
        self.assertEqual((report["job_run_id"], report["checks"][0]["status"]), ("2", "CRITICAL"))
        self.assertEqual(report["checks"][0]["observed"]["outcome"], st.INTERRUPTED)

    def failed(self):
        world = DurableWorld(self)
        world.script["silver"] = ["FAILED"]
        for name in ("open_execution", "ingest_bronze", "transform_silver"):
            try:
                world.task(name)
            except stages.StageFailed:
                pass
        return world

    def test_monitoring_that_hangs_neither_hides_nor_delays_the_failure(self):
        for failed in (True, False):
            with self.subTest(night_failed=failed):
                world, release = self.failed() if failed else DurableWorld(self), threading.Event()
                self.addCleanup(release.set)
                for name in () if failed else ("open_execution", *STAGES):
                    world.task(name)
                with mock.patch.object(stages, "HEALTH_SECONDS", 0.05), \
                        mock.patch.object(health_module, "evaluate", lambda *_, **__: release.wait(20)), \
                        redirect_stdout(io.StringIO()) as output, \
                        self.assertRaises(ExecutionIncomplete if failed else HealthNotRecorded) as caught:
                    world.task("close_execution")
                if failed:
                    self.assertIn("within 0.05 seconds", caught.exception.__notes__[0])
                    self.assertIn("closing the night failed: ExecutionIncomplete: the execution is FAILED (silver_failed)",
                                  output.getvalue())

    def test_an_interruption_of_monitoring_names_the_failure_of_the_night(self):
        world = self.failed()
        for stop in (KeyboardInterrupt, SystemExit):
            with mock.patch.object(health_module, "evaluate", side_effect=stop), self.assertRaises(stop) as caught:
                world.task("close_execution")
            self.assertIsInstance(caught.exception.__cause__, ExecutionIncomplete)

    def test_a_cancelled_task_is_not_delayed_by_monitoring(self):
        world = DurableWorld(self)
        with mock.patch.object(stages, "close_execution", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            stages.close_night(world.store, world.services, world.execution())
        self.assertEqual(world.health_rows(), [])

    def test_monitoring_reads_after_closure_and_changes_no_ownership(self):
        world, night = InterruptedPublication.interrupted(self)
        guard, publisher, row = world.store.guard(), tuple(world.publisher()), world.row(**night)
        world.spark.statements.clear()
        with self.assertRaises(ExecutionIncomplete):
            world.task("close_execution", **night)
        writes = [text for text in world.spark.statements if not text.lstrip().startswith("SELECT")]
        self.assertEqual([("operational_health" in text, text.split()[0]) for text in writes], [(True, "INSERT")])
        self.assertEqual((world.store.guard(), tuple(world.publisher()), world.row(**night)), (guard, publisher, row))
        checks = {item["id"]: item for item in world.health()["checks"]}
        self.assertEqual((checks["H01"]["status"], checks["H01"]["observed"]["failure_class"]),
                         ("CRITICAL", "INTERRUPTED"))
        # H09 only describes the guard. It is no input of any decision about ownership.
        self.assertEqual(checks["H09"]["status"], "CRITICAL")

    ready = InterruptedPublication.ready

    def test_no_decision_uses_the_health_report(self):
        world = self.world()
        world.latest.write_text("{}")
        world.spark.run("DELETE FROM metadata_operational_health")
        self.assertEqual(world.night(**self.day(world, 1)), {})
        self.assertEqual(world.health()["status"], "OK")


class Takeover(NightCase):
    def test_another_job_run_finishes_the_data_and_publishes_its_own_snapshot(self):
        for crashed in ("bronze", "silver"):
            with self.subTest(crashed=crashed):
                world = self.world()
                old, night = world.live_files(), self.day(world, 1)
                world.script[crashed] = ["CRASH"]
                world.night(**night)
                before = world.row(**night)
                self.assertEqual((before.status, world.live_files()), (st.INTERRUPTED, old))
                later = self.day(world, 2)
                self.assertIsInstance(world.night(**later)["open_execution"], Refused)  # no proof yet
                world.evidence = {"2": tm.Evidence(tm.TERMINATED, tm.SETTLED, "proven", 1)}
                self.assertEqual(world.night(**later), {})
                after = world.row(**night)
                self.assertEqual(after.status, st.RECOVERED_DATA_ONLY)
                for name in ("execution_id", "bronze_run_id", "silver_run_id", "gold_run_id", "generations", "plan",
                             "config_sha256", "logical_date", "label", "admission_sequence", "job_run_id"):
                    self.assertEqual(getattr(after, name), getattr(before, name), name)
                self.assertEqual({call[1] for call in world.called(crashed)},
                                 {world.row(**self.at(number)).run_id(crashed) for number in range(3)})
                self.assertEqual(world.live_id(), world.sid(**later))
                self.assertEqual(set(world.checkers), {later["job"]})  # the asking run identifies itself
                self.assert_settled(world)

    def at(self, number):
        return dict(day=("2026-12-31", "2027-01-01", "2027-01-02")[number])

    def test_an_earlier_gold_build_is_never_taken_over(self):
        for held in (True, False):
            with self.subTest(guard_held=held):
                world = self.world()
                old, night = world.live_files(), self.day(world, 1)
                world.script["gold"] = ["CRASH"]
                world.night(**night)
                if held:
                    world.hold_gold(world.row(**night).gold_run_id)
                world.ended = {"2"}
                self.assertIsInstance(world.night(**self.day(world, 2))["open_execution"], Refused)
                self.assertEqual((len(world.called("gold")), world.live_files()), (2, old))


if __name__ == "__main__":
    unittest.main()
