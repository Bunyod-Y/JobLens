"""The accepted publisher scenarios and adapter contracts, run again over the Delta adapters.

Every test of the four publisher modules runs with its local stores replaced, including the
failure of every storage and registry call. A test is left out only when it is about local
files or local processes as such. Of the local adapter tests, those of the shared contract run.
"""
import unittest
from unittest import mock

from data_platform.publishing.delta_adapters import DeltaPublicationRegistry, DeltaPublisherGuard
from data_platform.publishing.guard import LocalPublisherGuard
from data_platform.publishing.canonical import canonical_bytes
from tests.publishing import (support, test_publisher, test_publisher_hardening, test_publisher_recovery,
                              test_publisher_withdrawal, test_storage_guard_registry as local)
from tests.publishing.delta_support import DeltaHarness, FakeDelta, RecordPath, SettledStorage

MODULES = (test_publisher, test_publisher_withdrawal, test_publisher_hardening, test_publisher_recovery)
LOCAL_ONLY = {
    "test_registry_or_guard_inside_the_storage_root_is_refused",  # directories inside directories
    # A child process over local folders. test_delta_adapters.py kills at every statement instead.
    "test_SNAP_08_process_killed_right_after_the_pointer_swap_is_finalized_by_reconcile",
    "test_SNAP_08_process_killed_during_upload_leaves_the_previous_snapshot_live",
    "test_process_killed_right_after_the_pointer_removal_is_completed_by_reconcile"}


def _guard(control, clock=None):
    return DeltaPublisherGuard(control.spark, clock)


def _provision(folder, clock=None):
    """Script 19 provisions the guard row. One test bypasses it with a second, local guard."""
    return _guard(folder, clock) if hasattr(folder, "spark") else LocalPublisherGuard.provision(folder, clock)


_guard.provision = _provision


def _clone(test, origin):
    h = test_publisher_recovery.world(test)
    origin.spark.db.backup(h.spark.db)
    h.clock.at = origin.clock.at
    return h


def _over_delta(case):
    def setUp(self):
        stores = dict(clone=_clone, LocalPublisherGuard=_guard,
                      LocalSnapshotStorage=lambda site: SettledStorage(site.spark),
                      LocalPublicationRegistry=lambda control: DeltaPublicationRegistry(control.spark))
        for patch in (mock.patch.object(support, "Harness", DeltaHarness),
                      mock.patch.multiple(test_publisher_recovery, **stores)):
            patch.start()
            self.addCleanup(patch.stop)
        case.setUp(self)
    return type(f"Delta{case.__name__}", (case,), {"setUp": setUp, "__module__": __name__})


class GuardState:
    """The guard row where the local tests read the guard file."""

    def __init__(self, guard):
        self.guard = guard

    def read_bytes(self):
        return canonical_bytes(self.guard.inspect())


class DeltaStorageContract(local.LocalStorage):
    def setUp(self):
        self.storage = SettledStorage(FakeDelta())


class DeltaGuardContract(local.LocalGuard):
    def setUp(self):
        self.directory = RecordPath(FakeDelta())
        self.clock = support.FixedClock()
        self.guard = DeltaPublisherGuard(self.directory.spark, self.clock)
        self.state = GuardState(self.guard)
        patch = mock.patch.object(local, "LocalPublisherGuard", _guard)
        patch.start()
        self.addCleanup(patch.stop)


class DeltaRegistryContract(local.LocalRegistry):
    def setUp(self):
        self.directory = RecordPath(FakeDelta())
        self.registry = DeltaPublicationRegistry(self.directory.spark)
        patch = mock.patch.object(local, "files", lambda folder: [
            f"{path.stem}.json" for path in folder.glob("*.json")])
        patch.start()
        self.addCleanup(patch.stop)


CONTRACT = {
    DeltaStorageContract: (  # the others look into folders; test_delta_adapters.py has their counterparts
        "test_read_returns_the_object_and_a_missing_object_is_ObjectNotFound",
        "test_SNAP_08_replace_is_refused_for_a_case_variant_of_the_version_prefix",
        "test_delete_removes_only_the_expected_version", "test_compare_and_swap_race_has_exactly_one_winner"),
    DeltaGuardContract: (
        "test_acquire_returns_the_claim_it_recorded",
        "test_second_acquire_is_PublisherBusy_naming_the_holder_but_not_the_token",
        "test_ownership_is_never_stolen_however_much_time_passes",
        "test_check_passes_only_for_the_exact_current_owner",
        "test_release_is_refused_for_anything_but_the_current_claim",
        "test_generation_strictly_increases_and_is_never_reset",
        "test_force_release_requires_the_exact_owner_and_confirmation",
        "test_thread_race_has_exactly_one_owner"),
    DeltaRegistryContract: tuple(name for name in unittest.defaultTestLoader.getTestCaseNames(
        local.LocalRegistry) if name not in (
            # Bytes in files, or files beside the registry. Counterparts: test_delta_adapters.py
            "test_corrupt_record_files_are_RegistryConflict", "test_lifecycle_constants_are_the_documented_ones",
            "test_get_returns_None_for_unknown_and_invalid_ids_are_refused",
            "test_list_orders_by_snapshot_id_for_ids_of_any_shape"))}


def load_tests(loader, tests, pattern):
    suite, left_out = unittest.TestSuite(), set()
    for case, names in CONTRACT.items():
        suite.addTests(case(name) for name in names)
    for module in MODULES:
        for case in vars(module).values():
            if isinstance(case, type) and issubclass(case, unittest.TestCase) and case.__module__ == module.__name__:
                variant = _over_delta(case)
                for name in loader.getTestCaseNames(case):
                    if name in LOCAL_ONLY:
                        left_out.add(name)
                    else:
                        suite.addTest(variant(name))
    assert left_out == LOCAL_ONLY, "a listed test no longer exists"
    return suite


if __name__ == "__main__":
    unittest.main()
