"""Spark adapters over fake sessions and patched Gold modules. No JVM, no SparkSession, no Databricks."""
from dataclasses import asdict, replace
import json
from pathlib import Path
import re
import subprocess
import sys
import unittest
from unittest import mock

from data_platform.gold.context import BuildSpec, snapshot_id
from data_platform.publishing import gold_source
from data_platform.publishing.authorization import (
    PUBLICATION_RIGHTS, SYNTHETIC_SOURCE_POLICY, authorize)
from data_platform.publishing.canonical import epoch_micros
from data_platform.publishing.errors import LineageConflict, PublicationBlocked
from data_platform.publishing.model import UNPUBLISHED_GOLD_DATASETS, Grant
from data_platform.publishing.spark_adapters import SparkGoldSnapshotSource, SparkPermissionAuthority
from tests.publishing import support

try:
    import pyspark  # noqa: F401
except ImportError:
    pyspark = None
if pyspark is not None:
    from pyspark.sql import Row
    from data_platform.gold import gold_service, inputs, writer
    from data_platform.shared import permissions

ROOT = Path(__file__).resolve().parents[2]
SOURCE, RIGHT = "test_publisher", "PUBLIC_LISTINGS"
ENTRY = SYNTHETIC_SOURCE_POLICY[SOURCE]
NOW_US = epoch_micros(support.NOW)
START_US = NOW_US - 86_400_000_000
EVIDENCE = "synthetic-fixture-evidence-do-not-publish"
WRITES = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|TRUNCATE|OPTIMIZE|VACUUM)\b",
                    re.IGNORECASE)


def setUpModule():
    if pyspark is None:
        raise unittest.SkipTest("pyspark is not importable")


class Session:
    """Stands in for a Spark session: records statements, answers by table name, nothing else."""

    def __init__(self, events, answers):
        self.events, self.answers, self.calls = events, answers, []
        self.fail = None

    def sql(self, text, *positional, **options):
        self.calls.append((text, positional, options))
        self.events.append("sql")
        if self.fail is not None:
            raise self.fail
        matches = [rows for table, rows in self.answers.items() if table in text]
        if len(matches) != 1:
            raise AssertionError("statement does not read exactly one known table")
        return mock.Mock(spec=["collect"], collect=mock.Mock(return_value=list(matches[0])))


class Patched(unittest.TestCase):
    """Every Gold and permission entry point is replaced, so no test can reach Spark."""

    def patch(self, target, name, **options):
        patcher = mock.patch.object(target, name, **options)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def setUp(self):
        self.events = []
        self.no_session = self.patch(permissions, "_spark",
                                     side_effect=AssertionError("a Spark session was requested"))

    def tearDown(self):
        self.no_session.assert_not_called()


class GoldSource(Patched):
    def setUp(self):
        super().setUp()
        self.expected = support.make_gold()
        lineage = self.expected.lineage
        body = json.loads(lineage.context_json)
        self.spec = BuildSpec(**body["spec"])
        self.context = {key: body[key] for key in ("pins", "grants", "barrier", "identities")}
        self.inventory_rows = [
            (self.spec.snapshot_id, support.RUN_A, key, "DELTA", f"joblens.test.silver_{key}",
             version, lineage.context_json, lineage.inventory_sha256)
            for key, version in sorted(self.context["pins"].items())]
        self.jobs = [Row(**{**asdict(card), "skill_ids": list(card.skill_ids)})
                     for card in self.expected.jobs]
        self.facets = [Row(facet=option.facet, value=option.value, label=option.label,
                           sort_order=option.sort_order, row_ids=list(option.row_ids))
                       for option in self.expected.facets]
        self.session = Session(self.events, {"joblens.test.gold_job_explorer": self.jobs,
                                             "joblens.test.gold_filter_options": self.facets})
        self.readiness = []  # answers of successive is_gold_ready calls; True when exhausted

        def ready(run_id):
            self.events.append("ready")
            answer = self.readiness.pop(0) if self.readiness else True
            if isinstance(answer, Exception):
                raise answer
            return answer

        def event(name, value):
            def call(*args, **kwargs):
                self.events.append(name)
                return value() if callable(value) else value
            return call

        self.is_ready = self.patch(gold_service, "is_gold_ready", side_effect=ready)
        self.get_session = self.patch(gold_service, "_session",
                                      side_effect=event("session", self.session))
        self.restore = self.patch(writer, "restore_inputs",
                                  side_effect=event("restore", (self.spec, self.context)))
        self.inventory = self.patch(writer, "inventory",
                                    side_effect=event("inventory", lambda: self.inventory_rows))
        self.table = self.patch(inputs, "table",
                                side_effect=lambda layer, key: f"joblens.test.{layer}_{key}")

    def load(self, run_id=support.RUN_A):
        return SparkGoldSnapshotSource().load(run_id)

    def refused(self, run_id=support.RUN_A):
        with self.assertRaises(PublicationBlocked) as caught:
            self.load(run_id)
        return caught.exception

    def test_load_builds_the_pinned_snapshot_from_the_two_approved_tables(self):
        loaded = self.load()
        self.assertEqual(loaded, self.expected)
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, loaded))
        self.assertEqual(gold_source.projection_sha256(loaded),
                         gold_source.projection_sha256(self.expected))
        self.assertTrue(all(type(card.skill_ids) is tuple for card in loaded.jobs))
        self.assertTrue(all(type(option.row_ids) is tuple for option in loaded.facets))
        self.assertTrue(all(type(card.published_at_us) is int for card in loaded.jobs))
        self.assertIn(None, {card.location for card in loaded.jobs})
        self.assertIn(None, {card.mode for card in loaded.jobs})
        self.no_session.assert_not_called()

    def test_load_reads_exactly_two_parameterised_statements(self):
        self.load()
        self.assertEqual(len(self.session.calls), 2)
        self.assertEqual(sorted(self.table.call_args_list),
                         sorted([mock.call("gold", "job_explorer"),
                                 mock.call("gold", "filter_options")]))
        sid = snapshot_id(support.RUN_A)
        tables = []
        for text, positional, options in self.session.calls:
            with self.subTest(statement=text[:40]):
                self.assertEqual((positional, set(options)), ((), {"args"}))
                self.assertEqual(list(options["args"].values()), [sid])
                self.assertTrue(all(f":{name}" in text for name in options["args"]))
                self.assertRegex(text, r"(?i)\bWHERE\s+snapshot_id\s*=\s*:\w+")
                self.assertRegex(text, r"(?i)\bORDER BY\b")
                self.assertRegex(text, r"(?i)\ASELECT\b")
                self.assertNotRegex(text, WRITES)
                self.assertNotIn(sid, text)
                self.assertNotIn(support.RUN_A, text)
                self.assertNotIn("*", text)
                self.assertNotIn(";", text)
                for name in UNPUBLISHED_GOLD_DATASETS:
                    self.assertNotIn(name, text)
                tables += re.findall(r"(?i)\b(?:FROM|JOIN)\s+([\w.]+)", text)
        self.assertEqual(sorted(tables),
                         ["joblens.test.gold_filter_options", "joblens.test.gold_job_explorer"])
        self.assertEqual(len(UNPUBLISHED_GOLD_DATASETS), 5)

    def test_load_projects_instants_as_epoch_micros_and_orders_rows(self):
        self.load()
        jobs = next(text for text, _, _ in self.session.calls if "gold_job_explorer" in text)
        facets = next(text for text, _, _ in self.session.calls if "gold_filter_options" in text)
        self.assertRegex(jobs, r"(?i)unix_micros\(\s*published_at\s*\)\s+AS\s+published_at_us\b")
        self.assertNotRegex(jobs, r"(?i),\s*published_at\s*,")
        self.assertRegex(jobs, r"(?i)ORDER BY\s+row_id\s*\Z")
        self.assertRegex(facets, r"(?i)ORDER BY\s+facet\s*,\s*sort_order\s*\Z")
        for column in ("description", "salary", "seniority", "business_hash", "run_id"):
            self.assertNotIn(column, jobs + facets)

    def test_load_takes_lineage_from_the_gold_inventory_and_spec(self):
        loaded = self.load().lineage
        self.restore.assert_called_once_with(self.session, support.RUN_A)
        self.inventory.assert_called_once_with(support.RUN_A, self.spec, self.context)
        first = self.inventory_rows[0]
        self.assertEqual((loaded.context_json, loaded.inventory_sha256), (first[6], first[7]))
        self.assertEqual(loaded.cutoff_us, epoch_micros(self.spec.cutoff))
        self.assertEqual(loaded.cutoff_us, epoch_micros(support.CUTOFF))
        self.assertEqual((loaded.run_id, loaded.snapshot_id, loaded.source_id, loaded.country_code,
                          loaded.role_id),
                         (support.RUN_A, snapshot_id(support.RUN_A), self.spec.source_id,
                          self.spec.country_code, self.spec.role_id))

    def test_load_checks_readiness_before_and_after_the_read(self):
        self.load()
        self.assertEqual(self.is_ready.call_args_list, [mock.call(support.RUN_A)] * 2)
        self.assertEqual((self.events[0], self.events[-1]), ("ready", "ready"))
        self.assertEqual(self.events.count("ready"), 2)
        self.assertEqual(self.events.count("sql"), 2)
        self.assertNotIn("ready", self.events[1:-1])

    def test_load_refuses_a_snapshot_that_is_not_ready(self):
        for answer in (False, None, 0, 1, "True", [True], RuntimeError("SECRET-READINESS-TEXT"),
                       ValueError("An active UTC test Spark session is required")):
            with self.subTest(answer=answer):
                self.events.clear()
                self.session.calls.clear()
                self.readiness[:] = [answer]
                blocked = self.refused()
                self.assertNotIn("SECRET", str(blocked) + " ".join(blocked.reasons))
                self.assertEqual(self.events, ["ready"])
                self.assertEqual(self.session.calls, [])
        self.readiness.clear()
        self.assertEqual(self.load(), self.expected)

    def test_load_refuses_when_readiness_changes_during_the_read(self):
        for answer in (False, None, 1, RuntimeError("lost readiness evidence")):
            with self.subTest(answer=answer):
                self.events.clear()
                self.readiness[:] = [True, answer]
                self.refused()
                self.assertEqual(self.events.count("sql"), 2)
                self.assertEqual(self.events[-1], "ready")
        self.readiness.clear()
        self.assertEqual(self.load(), self.expected)

    def test_load_reports_a_missing_or_broken_inventory_as_a_block(self):
        cases = {
            "no inventory": (self.restore, dict(side_effect=None, return_value=None)),
            "corrupt inventory": (self.restore, dict(side_effect=ValueError(
                "Incomplete, corrupt or conflicting Gold build inputs"))),
            "inventory incomplete": (self.inventory, dict(side_effect=ValueError(
                "Incomplete Delta inventory"))),
            "inventory empty": (self.inventory, dict(side_effect=None, return_value=[])),
            "no session": (self.get_session, dict(side_effect=ValueError(
                "An active UTC test Spark session is required"))),
            "table outside test": (self.table, dict(side_effect=ValueError("Cross-environment target"))),
        }
        for name, (patched, change) in cases.items():
            with self.subTest(name):
                saved = (patched.side_effect, patched.return_value)
                patched.configure_mock(**change)
                try:
                    self.refused()
                finally:
                    patched.side_effect, patched.return_value = saved
        self.assertEqual(self.load(), self.expected)

    def test_load_reports_unreadable_rows_as_a_block(self):
        self.session.fail = RuntimeError("TABLE_OR_VIEW_NOT_FOUND")
        self.refused()
        self.session.fail = None
        good = list(self.jobs)
        damaged = {
            "skills are null": Row(**{**good[0].asDict(), "skill_ids": None}),
            "column missing": Row(**{key: value for key, value in good[0].asDict().items()
                                     if key != "source_url"}),
            "instant not projected": Row(**{("published_at" if key == "published_at_us" else key): value
                                            for key, value in good[0].asDict().items()}),
        }
        for name, row in damaged.items():
            with self.subTest(name):
                self.jobs[0] = row
                try:
                    self.refused()
                finally:
                    self.jobs[0] = good[0]
        self.facets[0] = Row(facet="role", value="data_engineer", label="Data Engineer",
                             sort_order=0, row_ids=None)
        self.refused()

    def test_load_never_repairs_rows(self):
        card, row = self.expected.jobs[0], self.jobs[0]
        self.assertEqual(card.published_at_us, self.expected.lineage.cutoff_us)
        for name, change in {"null instant": dict(published_at_us=None),
                             "instant after the cutoff": dict(published_at_us=card.published_at_us + 1),
                             "row of another source": dict(source="mock"),
                             "row of another country": dict(country="NL")}.items():
            with self.subTest(name):
                self.jobs[0] = Row(**{**row.asDict(), **change})
                try:
                    loaded = self.load()
                except PublicationBlocked:
                    continue
                self.assertEqual(loaded.jobs[0], replace(card, **change))
                with self.assertRaises(LineageConflict):
                    gold_source.check_snapshot(support.RUN_A, loaded)
        self.jobs[0] = row
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, self.load()))

    def test_inventory_of_another_run_never_passes_as_this_run(self):
        other = support.make_gold(support.RUN_B)
        body = json.loads(other.lineage.context_json)
        self.restore.side_effect = None
        self.restore.return_value = (BuildSpec(**body["spec"]),
                                     {key: body[key] for key in self.context})
        self.inventory_rows = [(other.lineage.snapshot_id, support.RUN_B, "job_postings", "DELTA",
                                "joblens.test.silver_job_postings", 7, other.lineage.context_json,
                                other.lineage.inventory_sha256)]
        try:
            loaded = self.load()
        except PublicationBlocked:
            return
        with self.assertRaises(LineageConflict):
            gold_source.check_snapshot(support.RUN_A, loaded)


class Authority(Patched):
    def setUp(self):
        super().setUp()
        self.rows = [self.row()]
        self.session = Session(self.events, {"joblens.test.metadata_source_permissions": self.rows})
        self.get_session = self.patch(gold_service, "_session", return_value=self.session)
        self.resolver = self.patch(permissions, "evaluate_source_permission",
                                   return_value=self.verdict())
        self.table = self.patch(permissions, "_table",
                                side_effect=lambda name: f"joblens.test.metadata_{name}")

    def row(self, **changes):
        return Row(**{**dict(
            permission_id="perm-listings", permission_version=3, permission_status="APPROVED",
            evidence_reference=EVIDENCE, attribution_required=True, attribution_text=ENTRY.label,
            attribution_url=ENTRY.site_url, effective_from_us=START_US, effective_to_us=None),
            **changes})

    def verdict(self, **changes):
        return {**dict(
            source_id=SOURCE, permission_type=RIGHT, evaluated_at_us=NOW_US, decision="GRANTED",
            reason="active APPROVED with evidence", permission_id="perm-listings",
            permission_version=3, permission_status="APPROVED", effective_from_us=START_US,
            effective_to_us=None, active_records=[dict(
                permission_id="perm-listings", permission_version=3, permission_status="APPROVED")]),
            **changes}

    def evaluate(self, source=SOURCE, right=RIGHT, at=support.NOW):
        return SparkPermissionAuthority().evaluate(source, right, at)

    def authorized(self):
        return authorize(SparkPermissionAuthority(), {SOURCE: ENTRY}, support.NOW, phase="intent")

    def blocked(self):
        with self.assertRaises(PublicationBlocked) as caught:
            self.authorized()
        return caught.exception

    def use_resolver_echo(self):
        self.resolver.return_value = None
        self.resolver.side_effect = lambda source, right, at=None: self.verdict(
            source_id=source, permission_type=right, evaluated_at_us=epoch_micros(at))

    def test_granted_verdict_with_one_matching_row_carries_evidence_and_attribution(self):
        self.rows[0] = self.row(effective_to_us=NOW_US + 5)
        self.resolver.return_value = self.verdict(effective_to_us=NOW_US + 5)
        grant = self.evaluate()
        self.assertEqual(grant, Grant(
            source_id=SOURCE, permission_type=RIGHT, decision="GRANTED",
            reason="active APPROVED with evidence", evaluated_at_us=NOW_US,
            permission_id="perm-listings", permission_version=3, permission_status="APPROVED",
            effective_from_us=START_US, effective_to_us=NOW_US + 5, evidence_reference=EVIDENCE,
            attribution_required=True, attribution_text=ENTRY.label, attribution_url=ENTRY.site_url))
        self.assertIs(type(grant), Grant)
        self.assertEqual(len(self.resolver.call_args_list), 1)
        call = self.resolver.call_args
        self.assertEqual((*call.args, *call.kwargs.values()), (SOURCE, RIGHT, support.NOW))
        self.assertLessEqual(set(call.kwargs), {"source_id", "permission_type", "at"})
        self.assertEqual(len(self.session.calls), 1)
        self.table.assert_called_once_with("source_permissions")
        self.no_session.assert_not_called()

    def test_statement_uses_named_parameters_only(self):
        hostile_source, hostile_right = "x' OR '1'='1", "PUBLIC_LISTINGS'; DROP TABLE t --"
        self.resolver.return_value = self.verdict(source_id=hostile_source,
                                                  permission_type=hostile_right)
        grant = self.evaluate(hostile_source, hostile_right)
        self.assertEqual((grant.source_id, grant.permission_type), (hostile_source, hostile_right))
        (text, positional, options), = self.session.calls
        self.assertEqual((positional, set(options)), ((), {"args"}))
        self.assertEqual(sorted(options["args"].values()), sorted([hostile_source, hostile_right]))
        self.assertTrue(all(f":{name}" in text for name in options["args"]))
        self.assertNotIn("'", text)
        self.assertNotIn(";", text)
        for fragment in (hostile_source, hostile_right, "DROP", "x'", SOURCE, RIGHT):
            self.assertNotIn(fragment, text)
        self.assertRegex(text, r"(?i)\ASELECT\b")
        self.assertNotRegex(text, WRITES)
        self.assertEqual(re.findall(r"(?i)\b(?:FROM|JOIN)\s+([\w.]+)", text),
                         ["joblens.test.metadata_source_permissions"])
        self.assertRegex(text, r"(?i)unix_micros\(\s*effective_from\s*\)\s+AS\s+effective_from_us\b")
        self.assertRegex(text, r"(?i)unix_micros\(\s*effective_to\s*\)\s+AS\s+effective_to_us\b")

    def test_denied_verdict_passes_through_without_reading_the_table(self):
        denials = [("no permission record (missing = denied)", None),
                   ("active REVOKED record", "REVOKED"),
                   ("conflicting active permission records", None),
                   ("approval expired", None),
                   ("no active permission (possibly future)", None),
                   ("active permission is not APPROVED", "PENDING"),
                   ("APPROVED without evidence_reference", "APPROVED"),
                   ("unknown permission type or missing source", None)]
        for reason, status in denials:
            with self.subTest(reason=reason):
                self.resolver.return_value = self.verdict(
                    decision="DENIED", reason=reason, permission_status=status, permission_id=None,
                    permission_version=None, effective_from_us=None, effective_to_us=None)
                grant = self.evaluate()
                self.assertEqual(grant, Grant(
                    source_id=SOURCE, permission_type=RIGHT, decision="DENIED", reason=reason,
                    evaluated_at_us=NOW_US, permission_status=status))
                self.assertEqual(self.session.calls, [])
                self.table.assert_not_called()
        # Several active rows and none of them REVOKED: the resolver refuses to guess (for
        # example a renewal inserted before the old row was closed). That is an open
        # question, so the adapter raises and authorize() classifies it as unverified.
        active = [dict(permission_id=f"{SOURCE}#{RIGHT}#v{n}", permission_version=n,
                       permission_status="APPROVED") for n in (1, 2)]
        self.resolver.return_value = self.verdict(
            decision="DENIED", reason="conflicting active permission records",
            permission_status=None, permission_id=None, permission_version=None,
            effective_from_us=None, effective_to_us=None, active_records=active)
        with self.assertRaises(PublicationBlocked):
            self.evaluate()
        self.resolver.return_value = self.verdict(
            decision="DENIED", reason="active REVOKED record", permission_status="REVOKED",
            permission_id=None, permission_version=None, effective_from_us=None,
            effective_to_us=None, active_records=active + [dict(
                permission_id=f"{SOURCE}#{RIGHT}#v3", permission_version=3,
                permission_status="REVOKED")])
        self.assertEqual(self.evaluate().decision, "DENIED")  # a revocation is a proven denial
        for decision in ("granted", "ALLOWED", None, True, ""):
            with self.subTest(decision=decision):
                self.resolver.return_value = self.verdict(decision=decision)
                try:
                    self.assertNotEqual(self.evaluate().decision, "GRANTED")
                except Exception:
                    pass  # an unanswerable verdict may also raise; it must never grant
        self.resolver.return_value = self.verdict()
        self.assertEqual(self.evaluate().decision, "GRANTED")

    def test_denied_verdict_is_a_proven_denial_for_authorize(self):
        self.use_resolver_echo()
        self.assertEqual(len(self.authorized().grants), 3)
        self.resolver.side_effect = lambda source, right, at=None: self.verdict(
            source_id=source, permission_type=right, evaluated_at_us=epoch_micros(at),
            decision="DENIED" if right == "CDN_DISTRIBUTION" else "GRANTED",
            reason="active REVOKED record", permission_status="REVOKED")
        blocked = self.blocked()
        self.assertEqual((blocked.denied, blocked.unverified), ({SOURCE}, frozenset()))
        self.assertEqual([call.args[1] for call in self.resolver.call_args_list[-3:]],
                         list(PUBLICATION_RIGHTS))
        self.assertNotIn(EVIDENCE, str(blocked) + " ".join(blocked.reasons))

    def test_resolver_and_table_disagreement_raises(self):
        other = self.row(permission_id="perm-other", permission_version=1)
        cases = {
            "no rows": [],
            "two active rows": [self.row(), other],
            "two identical active rows": [self.row(), self.row()],
            "identity differs": [self.row(permission_id="perm-other")],
            "version differs": [self.row(permission_version=4)],
            "only an expired row": [self.row(effective_to_us=NOW_US - 1)],
            "row expires exactly now": [self.row(effective_to_us=NOW_US)],
            "only a future row": [self.row(effective_from_us=NOW_US + 1)],
            "row without a start": [self.row(effective_from_us=None)],
            "second row active from exactly now": [self.row(), replace_row(other, effective_from_us=NOW_US)],
            "second row active until just after now": [
                self.row(), replace_row(other, effective_to_us=NOW_US + 1)],
        }
        for name, rows in cases.items():
            with self.subTest(name):
                self.rows[:] = rows
                with self.assertRaises(PublicationBlocked):
                    self.evaluate()
        self.rows[:] = [self.row()]
        self.assertEqual(self.evaluate().decision, "GRANTED")

    def test_disagreement_is_unverified_for_authorize(self):
        self.use_resolver_echo()
        for name, rows in {"no rows": [], "two active rows": [self.row(), self.row(permission_id="b")],
                           "version differs": [self.row(permission_version=9)]}.items():
            with self.subTest(name):
                self.rows[:] = rows
                blocked = self.blocked()
                self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), {SOURCE}))
                self.assertEqual(len(blocked.reasons), 3)
        self.rows[:] = [self.row()]
        self.assertEqual(len(self.authorized().grants), 3)

    def test_expired_and_future_rows_are_not_active(self):
        other = self.row(permission_id="perm-other", permission_version=1,
                         evidence_reference="other-evidence")
        cases = {
            "expired row": replace_row(other, effective_to_us=NOW_US - 1),
            "row that expires exactly now": replace_row(other, effective_to_us=NOW_US),
            "future row": replace_row(other, effective_from_us=NOW_US + 1),
            "expired revoked row": replace_row(other, permission_status="REVOKED",
                                               effective_to_us=NOW_US - 1),
        }
        for name, extra in cases.items():
            for rows in ([extra, self.row()], [self.row(), extra]):
                with self.subTest(name, first=rows[0]["permission_id"]):
                    self.rows[:] = rows
                    grant = self.evaluate()
                    self.assertEqual((grant.decision, grant.permission_id, grant.evidence_reference),
                                     ("GRANTED", "perm-listings", EVIDENCE))
        for name, row in {"active from exactly now": self.row(effective_from_us=NOW_US),
                          "active until just after now": self.row(effective_to_us=NOW_US + 1)}.items():
            with self.subTest(control=name):
                self.rows[:] = [row]
                self.assertEqual(self.evaluate().decision, "GRANTED")

    def test_failures_of_the_session_resolver_or_query_raise(self):
        cases = {
            "no session": (self.get_session, ValueError("An active UTC test Spark session is required")),
            "resolver fails": (self.resolver, RuntimeError("TABLE_OR_VIEW_NOT_FOUND")),
        }
        self.use_resolver_echo()
        echo = self.resolver.side_effect
        for name, (patched, error) in cases.items():
            with self.subTest(name):
                saved = patched.side_effect
                patched.side_effect = error
                try:
                    with self.assertRaises(Exception):
                        self.evaluate()
                    blocked = self.blocked()
                finally:
                    patched.side_effect = saved
                self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), {SOURCE}))
                self.assertNotIn(str(error), str(blocked) + " ".join(blocked.reasons))
        self.resolver.side_effect = echo
        self.session.fail = RuntimeError("query failed")
        with self.assertRaises(Exception):
            self.evaluate()
        blocked = self.blocked()
        self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), {SOURCE}))
        self.session.fail = None
        self.assertEqual(len(self.authorized().grants), 3)

    def test_row_that_no_longer_grants_never_authorizes(self):
        self.use_resolver_echo()
        cases = {
            "revoked in place": dict(permission_status="REVOKED"),
            "evidence removed": dict(evidence_reference=None),
            "evidence blank": dict(evidence_reference="  "),
            "attribution requirement unknown": dict(attribution_required=None),
            "attribution text missing": dict(attribution_text=None),
            "attribution link unsafe": dict(attribution_url="http://publisher.example"),
            "attribution differs from the published entry": dict(attribution_text="Another Publisher"),
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.rows[:] = [self.row(**change)]
                blocked = self.blocked()
                self.assertEqual(blocked.denied | blocked.unverified, {SOURCE})
                self.assertNotIn(EVIDENCE, str(blocked) + " ".join(blocked.reasons))
        self.rows[:] = [self.row()]
        lineage = self.authorized()
        self.assertEqual({grant.evidence_reference for grant in lineage.grants}, {EVIDENCE})
        self.assertEqual({grant.attribution_text for grant in lineage.grants}, {ENTRY.label})


def replace_row(row, **changes):
    return Row(**{**row.asDict(), **changes})


class LazyImports(unittest.TestCase):
    def test_publishing_package_imports_without_pyspark(self):
        modules = ("spark_adapters", "authorization", "gold_source", "publisher", "exporter",
                   "storage", "registry", "guard")
        code = ("import sys\n"
                + "".join(f"import data_platform.publishing.{name}\n" for name in modules)
                + "print(sorted(name for name in sys.modules if name.split('.')[0] == 'pyspark'))\n")
        done = subprocess.run([sys.executable, "-B", "-c", code], cwd=ROOT, capture_output=True,
                              text=True, timeout=120)
        self.assertEqual((done.returncode, done.stdout.strip()), (0, "[]"), done.stderr)


if __name__ == "__main__":
    unittest.main()
