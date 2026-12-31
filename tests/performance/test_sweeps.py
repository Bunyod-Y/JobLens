"""Synchronize the fake reads with events, never elapsed-time assumptions."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from data_platform.gold import inputs


class DescribeSession:
    def __init__(self):
        self.tables = list(inputs.dependencies().values())
        self.lock = Lock()
        self.active = self.peak = 0
        self.started = []
        self.finished = []
        self.completed_before_sweep = []
        self.entered = Event()
        self.peer = Event()
        self.release = Event()
        self.drift = None
        self.failure = None

    def table(self, name):
        return name

    def sql(self, sql):
        kind, name = sql.split()[1:3]
        index = self.tables.index(name)
        return SimpleNamespace(first=lambda: self.read(kind, index))

    def read(self, kind, index):
        with self.lock:
            number = len(self.started)
            if number % len(self.tables) == 0:
                self.completed_before_sweep.append(len(self.finished))
            self.started.append((kind, index))
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            if number == 0:
                self.entered.set()
                if not self.release.wait(10):
                    raise TimeoutError("blocked first read")
            elif number == 1:
                self.peer.set()
                if self.failure:
                    raise self.failure
            value = index + int(number >= 26 and self.drift == kind and index == 3)
            return SimpleNamespace(version=value, id=str(value))
        finally:
            with self.lock:
                self.active -= 1
                self.finished.append((kind, index))


def capture(session):
    with ExitStack() as stack:
        for name in ("live_grants", "upstream", "read_pins", "authorize"):
            stack.enter_context(patch.object(inputs, name, return_value={}))
        return inputs.capture(session, SimpleNamespace(cutoff=None))


class Sweeps(unittest.TestCase):
    def test_capture_waits_for_every_read_and_keeps_order(self):
        session = DescribeSession()
        with ThreadPoolExecutor(1) as driver:
            result = driver.submit(capture, session)
            try:
                self.assertTrue(session.entered.wait(5))
                self.assertTrue(session.peer.wait(5))
                self.assertFalse(result.done())
                self.assertTrue(all(k == "DETAIL" for k, _ in session.started))
            finally:
                session.release.set()
            report = result.result(timeout=10)
        self.assertLessEqual(session.peak, 8)
        self.assertGreater(session.peak, 1)
        self.assertEqual(session.active, 0)
        for field, cast in (("pins", int), ("identities", str)):
            self.assertEqual(list(report[field].items()),
                             [(key, cast(i)) for i, key in enumerate(inputs.dependencies())])
        self.assertEqual(len(session.started), 52)
        self.assertEqual(session.completed_before_sweep, [0, 13, 26, 39])
        for i, kind in enumerate(("DETAIL", "HISTORY", "HISTORY", "DETAIL")):
            self.assertCountEqual(session.finished[i*13:(i+1)*13], [(kind, j) for j in range(13)])

    def test_first_failure_waits_for_inflight_peer(self):
        for sweep in (inputs.identities, inputs.versions):
            session = DescribeSession()
            session.failure = RuntimeError("describe failed")
            with ThreadPoolExecutor(1) as driver:
                result = driver.submit(sweep, session)
                try:
                    self.assertTrue(session.entered.wait(5))
                    self.assertTrue(session.peer.wait(5))
                    self.assertFalse(result.done())
                finally:
                    session.release.set()
                with self.assertRaises(RuntimeError) as caught:
                    result.result(timeout=10)
                self.assertIs(caught.exception, session.failure)
            self.assertCountEqual(session.started, session.finished)
            self.assertEqual(session.active, 0)

    def test_change_in_either_sweep_still_blocks_capture(self):
        for kind in ("DETAIL", "HISTORY"):
            session = DescribeSession()
            session.release.set()
            session.drift = kind
            with self.assertRaisesRegex(ValueError, "Concurrent input write"):
                capture(session)

    def test_ten_sweeps_always_read_all_thirteen_tables(self):
        session = DescribeSession()
        session.release.set()
        for _ in range(5):
            inputs.versions(session)
            inputs.identities(session)
        self.assertEqual(len(session.finished), 130)
        self.assertEqual(len(set(session.finished)), 26)
