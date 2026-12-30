"""Publication gates, source rights and Gold lineage checks. In-memory fakes only: no Spark, no network."""
from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import inspect
import itertools
import json
from pathlib import Path
import re
import tempfile
import traceback
from types import MappingProxyType
import unittest

from data_platform.publishing import gold_source
from data_platform.publishing.authorization import (
    APPROVED_PUBLIC_SOURCES, PUBLICATION_RIGHTS, SYNTHETIC_SOURCE_POLICY, SYNTHETIC_SOURCES,
    Channel, authorize, environment_problems, lineage_digest)
from data_platform.publishing.canonical import canonical_bytes, epoch_micros
from data_platform.publishing.errors import LineageConflict, PublicationBlocked
from data_platform.publishing.model import (
    APPROVED_PROJECTIONS, UNPUBLISHED_GOLD_DATASETS, FacetOption, Grant, JobCard,
    PermissionLineage, SourceEntry)
from data_platform.publishing.storage import LocalSnapshotStorage, StorageCapabilities
from data_platform.publishing.urls import is_bare_origin, parse_https_url, private_parameter_keys
from tests.publishing import support

ROOT = Path(__file__).resolve().parents[2]
SOURCE = "test_publisher"
ENTRY = SYNTHETIC_SOURCE_POLICY[SOURCE]
ENTRIES = {SOURCE: ENTRY}
NOW_US = epoch_micros(support.NOW)
EVIDENCE = "synthetic-fixture-evidence-do-not-publish"
METRICS_RIGHTS = ("PUBLIC_AGGREGATES", "PUBLIC_SALARY_DATA", "PUBLIC_SKILL_ANALYTICS")
FLAGS = ("ALLOW_EXTERNAL_CALLS", "ALLOW_PUBLICATION", "ALLOW_PUBLIC_METRICS")
REAL = frozenset({"real_source"})
BLOCKED_NAMES = ("adzuna", "Adzuna", "ADZUNA", "aDzUnA", "remotive", "Remotive", "REMOTIVE")


def caps(**changes):
    return replace(StorageCapabilities(
        visibility="test", conditional_create=True, conditional_replace=True,
        conditional_delete=True, strong_readback=True, settled_writes=True,
        cache_control=False, purge=False), **changes)


TEST_CAPS = caps()
PUBLIC_CAPS = caps(visibility="public", cache_control=True, purge=True)


def production(**overrides):
    return support.settings(**{"ENVIRONMENT": "production", "ALLOW_PUBLICATION": True, **overrides})


def rehearsal_gate(settings=None, capabilities=TEST_CAPS, sources=(SOURCE,)):
    return environment_problems(settings or support.settings(), Channel.TEST, capabilities, sources)


def public_gate(settings=None, capabilities=PUBLIC_CAPS, sources=("real_source",), allowed=REAL):
    return environment_problems(settings or production(), Channel.PUBLIC, capabilities, sources,
                                public_sources=allowed)


class Scripted(support.FakeAuthority):
    """FakeAuthority whose answer for chosen (source, right) pairs is rewritten or replaced."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.script = {}

    def forge(self, right, source=SOURCE, **changes):
        self.script[source, right] = lambda grant: replace(grant, **changes)

    def answer(self, right, value, source=SOURCE):
        self.script[source, right] = lambda grant: value

    def throw(self, right, error, source=SOURCE):
        def fail(grant):
            raise error
        self.script[source, right] = fail

    def evaluate(self, source_id, permission_type, at):
        grant = super().evaluate(source_id, permission_type, at)
        rewrite = self.script.get((source_id, permission_type))
        return rewrite(grant) if rewrite else grant


class EnvironmentGate(unittest.TestCase):
    def test_GL_31_public_channel_requirements_are_each_independent(self):
        self.assertEqual(public_gate(), [])
        cases = {
            "ALLOW_PUBLICATION off": dict(settings=production(ALLOW_PUBLICATION=False)),
            "ENVIRONMENT test": dict(settings=production(ENVIRONMENT="test")),
            "ENVIRONMENT unknown": dict(settings=production(ENVIRONMENT="staging")),
            "test storage": dict(capabilities=replace(PUBLIC_CAPS, visibility="test")),
            "no cache headers": dict(capabilities=replace(PUBLIC_CAPS, cache_control=False)),
            "no purge": dict(capabilities=replace(PUBLIC_CAPS, purge=False)),
            "source not approved": dict(sources=("other_source",)),
            "one of two sources not approved": dict(sources=("real_source", "other_source")),
            "empty approved list": dict(allowed=frozenset()),
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertTrue(public_gate(**change))
        self.assertEqual(public_gate(sources=("real_source", "other_source"),
                                     allowed=frozenset({"real_source", "other_source"})), [])

    def test_GL_31_allow_publication_alone_opens_nothing(self):
        flag_only = support.settings(ALLOW_PUBLICATION=True)
        for channel, capabilities, sources in itertools.product(
                Channel, (TEST_CAPS, PUBLIC_CAPS), ((SOURCE,), ("real_source",))):
            with self.subTest(channel=channel, visibility=capabilities.visibility, sources=sources):
                self.assertTrue(environment_problems(
                    flag_only, channel, capabilities, sources, public_sources=REAL))
        self.assertEqual(rehearsal_gate(), [])

    def test_public_channel_never_passes_with_the_default_approved_sources(self):
        self.assertEqual(APPROVED_PUBLIC_SOURCES, frozenset())
        default = inspect.signature(environment_problems).parameters["public_sources"].default
        self.assertEqual(default, frozenset())
        for sources in (("real_source",), (SOURCE,), ("mocksource",), ("mock",), ("adzuna",),
                        ("real_source", "other_source")):
            with self.subTest(sources=sources):
                self.assertTrue(environment_problems(
                    production(), Channel.PUBLIC, PUBLIC_CAPS, sources))
        self.assertEqual(public_gate(), [])

    def test_GL_32_public_metrics_flag_is_refused_on_both_channels(self):
        self.assertEqual(rehearsal_gate(), [])
        self.assertEqual(public_gate(), [])
        self.assertTrue(rehearsal_gate(support.settings(ALLOW_PUBLIC_METRICS=True)))
        self.assertTrue(public_gate(production(ALLOW_PUBLIC_METRICS=True)))

    def test_test_channel_requirements_are_each_independent(self):
        for source in sorted(SYNTHETIC_SOURCES):
            with self.subTest(control=source):
                self.assertEqual(rehearsal_gate(sources=(source,)), [])
        self.assertEqual(rehearsal_gate(sources=tuple(sorted(SYNTHETIC_SOURCES))), [])
        cases = {
            "ENVIRONMENT production": dict(settings=support.settings(ENVIRONMENT="production")),
            "ENVIRONMENT unknown": dict(settings=support.settings(ENVIRONMENT="staging")),
            "ALLOW_PUBLICATION on": dict(settings=support.settings(ALLOW_PUBLICATION=True)),
            "ALLOW_EXTERNAL_CALLS on": dict(settings=support.settings(ALLOW_EXTERNAL_CALLS=True)),
            "one approved test call": dict(
                settings=support.settings(APPROVED_TEST_CALLS_REMAINING=1)),
            "negative test calls": dict(
                settings=support.settings(APPROVED_TEST_CALLS_REMAINING=-1)),
            "unknown test calls": dict(
                settings=support.settings(APPROVED_TEST_CALLS_REMAINING=None)),
            "public storage": dict(capabilities=replace(TEST_CAPS, visibility="public")),
            "public-capable storage": dict(capabilities=PUBLIC_CAPS),
            "unknown visibility": dict(capabilities=replace(TEST_CAPS, visibility="")),
            "real-looking source": dict(sources=("real_source",)),
            "synthetic and real source": dict(sources=(SOURCE, "real_source")),
            "case variant of a synthetic source": dict(sources=("Test_Publisher",)),
            "empty source id": dict(sources=("",)),
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertTrue(rehearsal_gate(**change))

    def test_allow_publication_disables_the_test_channel_and_does_not_make_it_public(self):
        flagged = support.settings(ALLOW_PUBLICATION=True)
        self.assertEqual(rehearsal_gate(), [])
        self.assertTrue(rehearsal_gate(flagged))
        self.assertTrue(rehearsal_gate(flagged, capabilities=PUBLIC_CAPS))
        self.assertTrue(rehearsal_gate(production(), capabilities=PUBLIC_CAPS, sources=("real_source",)))
        self.assertTrue(public_gate(flagged))
        self.assertTrue(public_gate(flagged, sources=(SOURCE,), allowed=frozenset({SOURCE})))

    def test_no_environment_passes_both_channels(self):
        variants = itertools.product(
            ("test", "production", "staging"), (False, True), (False, True), (False, True),
            (0, 1), ("test", "public"), (False, True), (False, True))
        passed = {Channel.TEST: 0, Channel.PUBLIC: 0}
        for environment, external, publication, metrics, calls, visibility, cache, purge in variants:
            settings = support.settings(
                ENVIRONMENT=environment, ALLOW_EXTERNAL_CALLS=external,
                ALLOW_PUBLICATION=publication, ALLOW_PUBLIC_METRICS=metrics,
                APPROVED_TEST_CALLS_REMAINING=calls)
            capabilities = caps(visibility=visibility, cache_control=cache, purge=purge)
            expected = {
                Channel.TEST: (environment == "test" and visibility == "test" and calls == 0
                               and not (external or publication or metrics)),
                Channel.PUBLIC: (environment == "production" and publication and not metrics
                                 and visibility == "public" and cache and purge)}
            self.assertFalse(expected[Channel.TEST] and expected[Channel.PUBLIC])
            for channel, source in ((Channel.TEST, SOURCE), (Channel.PUBLIC, "real_source")):
                with self.subTest(channel=channel, environment=environment, external=external,
                                  publication=publication, metrics=metrics, calls=calls,
                                  visibility=visibility, cache=cache, purge=purge):
                    problems = environment_problems(
                        settings, channel, capabilities, (source,), public_sources=REAL)
                    self.assertEqual(problems == [], expected[channel])
                    passed[channel] += problems == []
            for source in (SOURCE, "real_source"):
                both = [environment_problems(settings, channel, capabilities, (source,),
                                             public_sources=REAL) == [] for channel in Channel]
                self.assertNotEqual(both, [True, True])
        self.assertEqual(passed, {Channel.TEST: 4, Channel.PUBLIC: 4})

    def test_SNAP_02_contract_blocked_sources_are_refused_on_both_channels(self):
        self.assertEqual(rehearsal_gate(), [])
        self.assertEqual(public_gate(), [])
        for name in BLOCKED_NAMES:
            with self.subTest(name):
                self.assertTrue(rehearsal_gate(sources=(name,)))
                self.assertTrue(rehearsal_gate(sources=(SOURCE, name)))
                self.assertTrue(public_gate(sources=(name,), allowed=frozenset({name})))
                self.assertTrue(public_gate(sources=("real_source", name),
                                            allowed=frozenset({"real_source", name})))

    def test_synthetic_sources_are_refused_on_the_public_channel(self):
        for name in sorted(SYNTHETIC_SOURCES):
            with self.subTest(name):
                self.assertTrue(public_gate(sources=(name,), allowed=frozenset({name})))
                self.assertTrue(public_gate(sources=("real_source", name),
                                            allowed=frozenset({"real_source", name})))
        self.assertEqual(public_gate(), [])

    def test_non_boolean_flags_are_refused(self):
        for flag, value in itertools.product(FLAGS, (0, 1, None, "False", "", "true", [], 0.0)):
            with self.subTest(flag=flag, value=value):
                self.assertTrue(rehearsal_gate(support.settings(**{flag: value})))
                self.assertTrue(public_gate(production(**{flag: value})))
        self.assertEqual(rehearsal_gate(), [])
        self.assertEqual(public_gate(), [])

    def test_settings_that_fail_validation_are_refused_without_their_message(self):
        marker = "SECRET-SETTINGS-TEXT"
        for error in (RuntimeError(marker), ValueError(marker), KeyError(marker), Exception(marker)):
            def fail(error=error):
                raise error
            with self.subTest(error=type(error).__name__):
                for problems in (rehearsal_gate(support.settings(validate_settings=fail)),
                                 public_gate(production(validate_settings=fail))):
                    self.assertTrue(problems)
                    self.assertNotIn(marker, " ".join(problems))
        self.assertEqual(rehearsal_gate(), [])

    def test_settings_missing_an_attribute_are_refused(self):
        for name in (*FLAGS, "ENVIRONMENT", "APPROVED_TEST_CALLS_REMAINING", "validate_settings"):
            with self.subTest(name):
                for build, gate in ((support.settings, rehearsal_gate), (production, public_gate)):
                    settings = build()
                    delattr(settings, name)
                    self.assertTrue(gate(settings))

    def test_storage_must_offer_conditional_writes_and_strong_readback(self):
        self.assertEqual(rehearsal_gate(), [])
        self.assertEqual(public_gate(), [])
        for name in ("conditional_create", "conditional_replace", "conditional_delete",
                     "strong_readback"):
            with self.subTest(name):
                self.assertTrue(rehearsal_gate(capabilities=replace(TEST_CAPS, **{name: False})))
                self.assertTrue(public_gate(capabilities=replace(PUBLIC_CAPS, **{name: False})))

    def test_unknown_channel_is_refused(self):
        for channel in (None, "staging", 0, object()):
            with self.subTest(channel=channel):
                self.assertTrue(environment_problems(
                    support.settings(), channel, TEST_CAPS, (SOURCE,)))
                self.assertTrue(environment_problems(
                    production(), channel, PUBLIC_CAPS, ("real_source",), public_sources=REAL))

    def test_repository_settings_pass_the_test_gate_and_fail_the_public_gate(self):
        from data_platform.config import settings as repository
        self.assertEqual((repository.ENVIRONMENT, repository.ALLOW_EXTERNAL_CALLS,
                          repository.ALLOW_PUBLICATION, repository.ALLOW_PUBLIC_METRICS,
                          repository.APPROVED_TEST_CALLS_REMAINING), ("test", False, False, False, 0))
        temp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(temp.cleanup)
        local = LocalSnapshotStorage(Path(temp.name) / "site").capabilities
        self.assertEqual(local.visibility, "test")
        for capabilities in (TEST_CAPS, local):
            self.assertEqual(rehearsal_gate(repository, capabilities), [])
        for capabilities in (PUBLIC_CAPS, TEST_CAPS, local):
            with self.subTest(visibility=capabilities.visibility):
                self.assertTrue(public_gate(repository, capabilities))
                self.assertTrue(public_gate(repository, capabilities, sources=(SOURCE,),
                                            allowed=frozenset({SOURCE})))
        self.assertTrue(rehearsal_gate(repository, PUBLIC_CAPS))


class SourceRights(unittest.TestCase):
    def blocked(self, authority, entries=ENTRIES, at=support.NOW, phase="intent"):
        with self.assertRaises(PublicationBlocked) as caught:
            authorize(authority, entries, at, phase=phase)
        return caught.exception

    def test_GL_31_all_three_rights_grant(self):
        authority = support.FakeAuthority()
        lineage = authorize(authority, ENTRIES, support.NOW, phase="intent")
        self.assertIsInstance(lineage, PermissionLineage)
        self.assertEqual(authority.calls, [(SOURCE, right, support.NOW) for right in PUBLICATION_RIGHTS])
        self.assertEqual({grant.permission_type for grant in lineage.grants}, set(PUBLICATION_RIGHTS))
        self.assertEqual({grant.decision for grant in lineage.grants}, {"GRANTED"})
        self.assertEqual((lineage.phase, lineage.evaluated_at_us), ("intent", NOW_US))
        self.assertRegex(lineage.digest, r"\A[a-f0-9]{64}\Z")

    def test_GL_31_each_right_is_independently_required(self):
        self.assertEqual(set(PUBLICATION_RIGHTS),
                         {"PUBLIC_LISTINGS", "PUBLIC_JSON_REDISTRIBUTION", "CDN_DISTRIBUTION"})
        self.assertEqual(len(PUBLICATION_RIGHTS), 3)
        for right, withdraw in itertools.product(PUBLICATION_RIGHTS, ("remove", "revoke")):
            with self.subTest(right=right, withdraw=withdraw):
                authority = support.FakeAuthority()
                getattr(authority, withdraw)(SOURCE, right)
                blocked = self.blocked(authority)
                self.assertEqual(len(blocked.reasons), 1)
                self.assertTrue(blocked.reasons[0].startswith(f"{SOURCE}/{right}:"))
                self.assertEqual([call[:2] for call in authority.calls],
                                 [(SOURCE, name) for name in PUBLICATION_RIGHTS])
                self.assertEqual((blocked.denied, blocked.unverified), ({SOURCE}, frozenset()))

    def test_GL_31_every_right_is_evaluated_after_earlier_denials(self):
        authority = support.FakeAuthority((SOURCE, "mocksource"))
        entries = {name: SYNTHETIC_SOURCE_POLICY[name] for name in (SOURCE, "mocksource")}
        for right in PUBLICATION_RIGHTS:
            authority.revoke("mocksource", right)
        blocked = self.blocked(authority, entries)
        self.assertEqual(sorted(call[:2] for call in authority.calls),
                         sorted(itertools.product(entries, PUBLICATION_RIGHTS)))
        self.assertEqual(len(blocked.reasons), 3)
        self.assertEqual(blocked.denied, {"mocksource"})
        self.assertEqual(len(blocked.lineage.grants), 6)

    def test_GL_32_public_metrics_rights_are_never_requested(self):
        self.assertFalse(set(METRICS_RIGHTS) & set(PUBLICATION_RIGHTS))
        authority = support.FakeAuthority()
        for right in METRICS_RIGHTS:
            authority.rows[SOURCE, right] = dict(authority.rows[SOURCE, "PUBLIC_LISTINGS"])
        authorize(authority, ENTRIES, support.NOW, phase="intent")
        authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        self.blocked(authority)
        self.assertEqual({call[1] for call in authority.calls}, set(PUBLICATION_RIGHTS))
        self.assertEqual(len(authority.calls), 6)

    def test_answered_denials_are_proven(self):
        micro = timedelta(microseconds=1)
        cases = {
            "revoked": dict(permission_status="REVOKED"),
            "pending": dict(permission_status="PENDING"),
            "expired exactly at effective_to": dict(effective_to_us=NOW_US),
            "expired earlier": dict(effective_to_us=NOW_US - 1),
            "not yet effective": dict(effective_from_us=NOW_US + 1),
        }
        for right, (name, change) in itertools.product(PUBLICATION_RIGHTS, cases.items()):
            with self.subTest(name, right=right):
                authority = support.FakeAuthority()
                authority.set(SOURCE, right, **change)
                blocked = self.blocked(authority)
                self.assertEqual((blocked.denied, blocked.unverified), ({SOURCE}, frozenset()))
                self.assertEqual(len(blocked.reasons), 1)
        for right in PUBLICATION_RIGHTS:
            with self.subTest("missing record", right=right):
                authority = support.FakeAuthority()
                authority.remove(SOURCE, right)
                blocked = self.blocked(authority)
                self.assertEqual((blocked.denied, blocked.unverified), ({SOURCE}, frozenset()))
        for name, authority in {
                "last instant before effective_to": support.FakeAuthority(
                    effective_to=support.NOW + micro),
                "first instant of effective_from": support.FakeAuthority(
                    effective_from=support.NOW)}.items():
            with self.subTest(control=name):
                self.assertEqual(len(authorize(authority, ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_granted_answer_that_does_not_satisfy_the_grant_rules_is_denied(self):
        cases = [
            ("decision", "DENIED"), ("decision", "granted"), ("decision", None), ("decision", True),
            ("permission_status", "REVOKED"), ("permission_status", "PENDING"),
            ("permission_status", None), ("permission_status", "approved"),
            ("effective_to_us", NOW_US), ("effective_to_us", NOW_US - 1), ("effective_to_us", "never"),
            ("effective_from_us", NOW_US + 1), ("effective_from_us", None),
            ("evidence_reference", None), ("evidence_reference", ""), ("evidence_reference", "  "),
            ("evidence_reference", "\t\n"), ("evidence_reference", 7),
            ("permission_id", None), ("permission_id", ""), ("permission_id", "  "), ("permission_id", 7),
            ("permission_version", 0), ("permission_version", -1), ("permission_version", None),
            ("permission_version", True), ("permission_version", "1"),
            ("attribution_required", None), ("attribution_required", "no"),
            ("attribution_required", 0), ("attribution_required", 1),
        ]
        # A well-formed answer that fails a rule is a PROVEN denial. An answer whose decision
        # or field types are malformed is no answer: UNVERIFIED, so it can never cause an
        # irreversible takedown.
        malformed = {("decision", "granted"), ("decision", None), ("decision", True),
                     ("permission_status", None), ("effective_to_us", "never"),
                     ("effective_from_us", None), ("evidence_reference", 7),
                     ("permission_id", None), ("permission_id", 7),
                     ("permission_version", None), ("permission_version", True),
                     ("permission_version", "1"), ("attribution_required", None),
                     ("attribution_required", "no"), ("attribution_required", 0),
                     ("attribution_required", 1)}
        for right, (field, value) in itertools.product(PUBLICATION_RIGHTS, cases):
            with self.subTest(right=right, field=field, value=value):
                authority = Scripted()
                authority.forge(right, **{field: value})
                blocked = self.blocked(authority)
                expected = ((frozenset(), {SOURCE}) if (field, value) in malformed
                            else ({SOURCE}, frozenset()))
                self.assertEqual((blocked.denied, blocked.unverified), expected)
                self.assertEqual(len(blocked.reasons), 1)
                self.assertTrue(blocked.reasons[0].startswith(f"{SOURCE}/{right}:"))
                self.assertEqual(len(authority.calls), 3)
        controls = [{}, dict(effective_to_us=NOW_US + 1), dict(effective_from_us=NOW_US),
                    dict(permission_version=7), dict(evidence_reference="another-reference")]
        for change in controls:
            with self.subTest(control=change):
                authority = Scripted()
                authority.forge("PUBLIC_LISTINGS", **change)
                self.assertEqual(len(authorize(authority, ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_grant_valid_until_a_far_future_instant_is_authorized(self):
        year_2200 = datetime(2200, 1, 1, tzinfo=timezone.utc)
        control = authorize(support.FakeAuthority(effective_to=year_2200), ENTRIES, support.NOW,
                            phase="intent")
        self.assertEqual({grant.effective_to_us for grant in control.grants}, {epoch_micros(year_2200)})
        for end in (datetime(2300, 1, 1, tzinfo=timezone.utc),
                    datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone.utc)):
            with self.subTest(end=end.isoformat()):
                lineage = authorize(support.FakeAuthority(effective_to=end), ENTRIES, support.NOW,
                                    phase="intent")
                self.assertEqual({grant.effective_to_us for grant in lineage.grants},
                                 {epoch_micros(end)})
                self.assertEqual(lineage.digest, lineage_digest(lineage.grants))

    def test_answer_that_cannot_be_recorded_is_still_a_publication_block(self):
        cases = [("permission_version", 1.5), ("permission_version", 2.0),
                 ("effective_from_us", float(NOW_US - 1)), ("effective_to_us", float(NOW_US + 1)),
                 ("effective_to_us", 2 ** 63 - 1.0), ("evidence_reference", b"reference"),
                 ("permission_id", b"identity"), ("permission_id", ("identity", 1.5))]
        for right, (field, value) in itertools.product(PUBLICATION_RIGHTS, cases):
            with self.subTest(right=right, field=field, value=value):
                authority = Scripted()
                authority.forge(right, **{field: value})
                blocked = self.blocked(authority)
                self.assertEqual(blocked.denied | blocked.unverified, {SOURCE})
                self.assertEqual(len(authority.calls), 3)
        self.assertEqual(len(authorize(Scripted(), ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_required_attribution_must_be_complete_safe_and_published(self):
        good = dict(attribution_required=True, attribution_text=ENTRY.label,
                    attribution_url=ENTRY.site_url)
        cases = {
            "text missing": dict(attribution_text=None),
            "text empty": dict(attribution_text=""),
            "text blank": dict(attribution_text="   "),
            "text not text": dict(attribution_text=7),
            "text differs": dict(attribution_text="Another Publisher"),
            "text differs in case": dict(attribution_text=ENTRY.label.lower()),
            "url missing": dict(attribution_url=None),
            "url empty": dict(attribution_url=""),
            "url not text": dict(attribution_url=7),
            "url http": dict(attribution_url="http://publisher.example"),
            "url userinfo": dict(attribution_url="https://user@publisher.example"),
            "url script": dict(attribution_url="javascript:alert(1)"),
            "url with whitespace": dict(attribution_url="https://publisher.example/a b"),
            "url ip literal": dict(attribution_url="https://127.0.0.1"),
            "url differs": dict(attribution_url="https://publisher.example/about"),
            "url of another site": dict(attribution_url="https://example.invalid"),
        }
        for right, (name, change) in itertools.product(PUBLICATION_RIGHTS, cases.items()):
            with self.subTest(name, right=right):
                authority = Scripted()
                authority.forge(right, **{**good, **change})
                blocked = self.blocked(authority)
                # A wrongly typed field is a malformed answer (unverified), not a proven denial.
                expected = ((frozenset(), {SOURCE}) if name.endswith("not text")
                            else ({SOURCE}, frozenset()))
                self.assertEqual((blocked.denied, blocked.unverified), expected)
                self.assertEqual(len(blocked.reasons), 1)
        authority = Scripted()
        for right in PUBLICATION_RIGHTS:
            authority.forge(right, **good)
        lineage = authorize(authority, ENTRIES, support.NOW, phase="intent")
        self.assertEqual({(grant.attribution_required, grant.attribution_text, grant.attribution_url)
                          for grant in lineage.grants}, {(True, ENTRY.label, ENTRY.site_url)})
        other = SourceEntry(SOURCE, "Another Publisher", "https://publisher.example/about",
                            ENTRY.link_origins)
        self.blocked(authority, {SOURCE: other})
        optional = Scripted()
        optional.forge("PUBLIC_LISTINGS", attribution_required=False,
                       attribution_text="Another Publisher", attribution_url=None)
        self.assertEqual(len(authorize(optional, ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_unanswerable_authority_is_unverified_not_denied(self):
        granted = support.FakeAuthority().evaluate(SOURCE, "PUBLIC_LISTINGS", support.NOW)
        answers = {
            "none": None, "dict": granted.to_dict(), "tuple": tuple(granted.to_dict().values()),
            "text": "GRANTED", "true": True,
        }
        echoes = {
            "another source": dict(source_id="mocksource"),
            "another right": dict(permission_type="PUBLIC_AGGREGATES"),
            "earlier instant": dict(evaluated_at_us=NOW_US - 1),
            "later instant": dict(evaluated_at_us=NOW_US + 1),
            "no instant": dict(evaluated_at_us=None),
            "denied for another source": dict(source_id="mocksource", decision="DENIED"),
        }
        errors = (RuntimeError("down"), KeyError("row"), ValueError("bad"), TimeoutError(),
                  PublicationBlocked("resolver and source_permissions disagree"), Exception())
        for right in PUBLICATION_RIGHTS:
            scripts = []
            for name, value in answers.items():
                scripts.append((name, lambda a, value=value: a.answer(right, value)))
            for name, change in echoes.items():
                scripts.append((name, lambda a, change=change: a.forge(right, **change)))
            for error in errors:
                scripts.append((type(error).__name__, lambda a, error=error: a.throw(right, error)))
            for name, prepare in scripts:
                with self.subTest(name, right=right):
                    authority = Scripted()
                    prepare(authority)
                    blocked = self.blocked(authority)
                    self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), {SOURCE}))
                    self.assertEqual(len(blocked.reasons), 1)
                    self.assertTrue(blocked.reasons[0].startswith(f"{SOURCE}/{right}:"))
                    self.assertEqual(len(authority.calls), 3)
        self.assertEqual(len(authorize(Scripted(), ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_authority_that_always_fails_is_unverified_for_every_right(self):
        authority = support.FakeAuthority()
        authority.fail = RuntimeError("down")
        blocked = self.blocked(authority)
        self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), {SOURCE}))
        self.assertEqual((len(blocked.reasons), len(authority.calls)), (3, 3))
        self.assertEqual(blocked.lineage.grants, ())

    def test_proven_and_unverified_failure_of_one_source_counts_as_denied(self):
        for proven, unknown in itertools.permutations(PUBLICATION_RIGHTS, 2):
            with self.subTest(proven=proven, unknown=unknown):
                authority = Scripted()
                authority.revoke(SOURCE, proven)
                authority.throw(unknown, RuntimeError("down"))
                blocked = self.blocked(authority)
                self.assertEqual((blocked.denied, blocked.unverified), ({SOURCE}, frozenset()))
                self.assertEqual(len(blocked.reasons), 2)
        authority = Scripted((SOURCE, "mocksource"))
        authority.revoke("mocksource", "CDN_DISTRIBUTION")
        authority.answer("PUBLIC_LISTINGS", None)
        entries = {name: SYNTHETIC_SOURCE_POLICY[name] for name in (SOURCE, "mocksource")}
        blocked = self.blocked(authority, entries)
        self.assertEqual((blocked.denied, blocked.unverified), ({"mocksource"}, {SOURCE}))

    def test_blocked_lineage_holds_every_grant_the_authority_returned(self):
        authority = Scripted()
        authority.revoke(SOURCE, "PUBLIC_LISTINGS")
        blocked = self.blocked(authority, phase="activation")
        lineage = blocked.lineage
        self.assertEqual((lineage.phase, lineage.evaluated_at_us), ("activation", NOW_US))
        self.assertEqual({grant.permission_type: (grant.decision, grant.permission_status)
                          for grant in lineage.grants},
                         {"PUBLIC_LISTINGS": ("DENIED", "REVOKED"),
                          "PUBLIC_JSON_REDISTRIBUTION": ("GRANTED", "APPROVED"),
                          "CDN_DISTRIBUTION": ("GRANTED", "APPROVED")})
        self.assertEqual(lineage.digest, lineage_digest(lineage.grants))
        authority.throw("CDN_DISTRIBUTION", RuntimeError("down"))
        self.assertEqual([grant.permission_type for grant in self.blocked(authority).lineage.grants],
                         ["PUBLIC_JSON_REDISTRIBUTION", "PUBLIC_LISTINGS"])

    def test_messages_never_carry_evidence_or_authority_exception_text(self):
        secret, free_text = "SECRET-AUTHORITY-TEXT", "SECRET-REASON-TEXT"
        scenarios = {
            "authority raises": lambda a: a.throw("PUBLIC_LISTINGS", RuntimeError(secret)),
            "revoked": lambda a: a.revoke(SOURCE, "PUBLIC_LISTINGS"),
            "expired": lambda a: a.forge("PUBLIC_LISTINGS", effective_to_us=NOW_US, reason=free_text),
            "no identity": lambda a: a.forge("PUBLIC_LISTINGS", permission_id="", reason=free_text),
            "echo mismatch": lambda a: a.forge("PUBLIC_LISTINGS", source_id="mock", reason=free_text),
            "attribution differs": lambda a: a.forge(
                "PUBLIC_LISTINGS", attribution_required=True, attribution_text=free_text,
                attribution_url=ENTRY.site_url),
            "evidence in every field it should not be": lambda a: a.forge(
                "PUBLIC_LISTINGS", decision="DENIED", reason=EVIDENCE),
        }
        for name, prepare in scenarios.items():
            with self.subTest(name):
                authority = Scripted()
                prepare(authority)
                blocked = self.blocked(authority)
                shown = "\n".join([str(blocked), repr(blocked), *blocked.reasons,
                                   *traceback.format_exception(blocked)])
                for text in (EVIDENCE, secret, free_text):
                    self.assertNotIn(text, shown)
                self.assertTrue(all(grant.evidence_reference in (None, EVIDENCE)
                                    for grant in blocked.lineage.grants))

    def test_empty_source_mapping_is_refused(self):
        authority = support.FakeAuthority()
        for entries in ({}, MappingProxyType({})):
            with self.subTest(entries=entries):
                blocked = self.blocked(authority, entries)
                self.assertTrue(blocked.reasons)
                self.assertEqual((blocked.denied, blocked.unverified), (frozenset(), frozenset()))
                self.assertEqual(blocked.lineage.grants, ())
        self.assertEqual(authority.calls, [])
        self.assertEqual(len(authorize(authority, ENTRIES, support.NOW, phase="intent").grants), 3)

    def test_lineage_grants_are_sorted_by_source_and_right(self):
        names = ("test_publisher", "mocksource", "mock")
        entries = {name: SYNTHETIC_SOURCE_POLICY[name] for name in names}
        lineage = authorize(support.FakeAuthority(names), entries, support.NOW, phase="intent")
        keys = [(grant.source_id, grant.permission_type) for grant in lineage.grants]
        self.assertEqual(keys, sorted(itertools.product(names, PUBLICATION_RIGHTS)))
        self.assertEqual(len(set(keys)), 9)
        self.assertIsInstance(lineage.grants, tuple)

    def test_lineage_digest_is_stable_across_instants(self):
        authority = support.FakeAuthority()
        first = authorize(authority, ENTRIES, support.NOW, phase="intent")
        second = authorize(authority, ENTRIES, support.NOW + timedelta(hours=7), phase="activation")
        self.assertNotEqual(first.evaluated_at_us, second.evaluated_at_us)
        self.assertNotEqual(first.grants, second.grants)
        self.assertEqual(first.digest, second.digest)
        identities = [{key: value for key, value in grant.to_dict().items()
                       if key not in ("evaluated_at_us", "reason")} for grant in first.grants]
        expected = sha256(json.dumps(identities, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode("utf-8")).hexdigest()
        self.assertEqual(first.digest, expected)
        self.assertEqual(first.digest, lineage_digest(first.grants))

    def test_lineage_digest_changes_with_every_identity_field(self):
        base = authorize(support.FakeAuthority(), ENTRIES, support.NOW, phase="intent")
        changes = dict(
            source_id="mocksource", permission_type="PUBLIC_AGGREGATES", decision="DENIED",
            permission_id="another-id", permission_version=2, permission_status="REVOKED",
            effective_from_us=base.grants[0].effective_from_us + 1, effective_to_us=NOW_US + 1,
            evidence_reference="another-reference", attribution_required=True,
            attribution_text="Fixture Publisher", attribution_url="https://publisher.example")
        self.assertEqual(set(changes) | {"evaluated_at_us", "reason"},
                         {field.name for field in fields(Grant)})
        for position, (field, value) in itertools.product(range(3), changes.items()):
            with self.subTest(position=position, field=field):
                grants = list(base.grants)
                grants[position] = replace(grants[position], **{field: value})
                self.assertNotEqual(lineage_digest(grants), base.digest)
        for field, value in (("evaluated_at_us", NOW_US + 5), ("reason", "another reason")):
            with self.subTest(control=field):
                grants = [replace(grant, **{field: value}) for grant in base.grants]
                self.assertEqual(lineage_digest(grants), base.digest)

    def test_lineage_digest_of_an_authorization_follows_the_grant_table(self):
        base = authorize(support.FakeAuthority(), ENTRIES, support.NOW, phase="intent").digest
        table = dict(
            permission_id="another-id", permission_version=2, effective_from_us=NOW_US - 1,
            effective_to_us=NOW_US + 1, evidence_reference="another-reference",
            attribution_text="Fixture Publisher", attribution_url="https://publisher.example")
        for right, (field, value) in itertools.product(PUBLICATION_RIGHTS, table.items()):
            with self.subTest(right=right, field=field):
                authority = support.FakeAuthority()
                authority.set(SOURCE, right, **{field: value})
                self.assertNotEqual(
                    authorize(authority, ENTRIES, support.NOW, phase="intent").digest, base)
        authority = support.FakeAuthority()
        authority.revoke(SOURCE, "CDN_DISTRIBUTION")
        self.assertNotEqual(self.blocked(authority).lineage.digest, base)

    def test_permission_lineage_to_dict_carries_full_grants(self):
        authority = Scripted()
        authority.forge("CDN_DISTRIBUTION", attribution_required=True, attribution_text=ENTRY.label,
                        attribution_url=ENTRY.site_url, effective_to_us=NOW_US + 10)
        lineage = authorize(authority, ENTRIES, support.NOW, phase="resume")
        body = lineage.to_dict()
        self.assertEqual(set(body), {"phase", "evaluated_at_us", "digest", "grants"})
        self.assertEqual((body["phase"], body["evaluated_at_us"], body["digest"]),
                         ("resume", NOW_US, lineage.digest))
        self.assertEqual(len(body["grants"]), 3)
        for grant, stored in zip(lineage.grants, body["grants"]):
            self.assertEqual(set(stored), {field.name for field in fields(Grant)})
            self.assertEqual(Grant(**stored), grant)
            self.assertEqual(stored["evidence_reference"], EVIDENCE)
            self.assertEqual(stored["permission_id"], f"{SOURCE}#{grant.permission_type}#v1")
            self.assertEqual(stored["permission_version"], 1)
        self.assertEqual(json.loads(canonical_bytes(body)), body)
        self.assertEqual(body["grants"][0]["attribution_text"], ENTRY.label)

    def test_synthetic_source_policy_is_valid_and_matches_gold_link_hosts(self):
        text = (ROOT / "data_platform" / "gold" / "datasets.py").read_text(encoding="utf-8")
        block = re.search(r"^ORIGINS = \{(.*?)^\}", text, re.DOTALL | re.MULTILINE).group(1)
        hosts = dict(re.findall(r'"([^"]+)":\s*"([^"]+)"', block))
        self.assertEqual(set(hosts), set(SYNTHETIC_SOURCES))
        self.assertEqual(set(SYNTHETIC_SOURCE_POLICY), set(SYNTHETIC_SOURCES))
        for name, entry in SYNTHETIC_SOURCE_POLICY.items():
            with self.subTest(name):
                self.assertIs(type(entry), SourceEntry)
                self.assertEqual(entry.source_id, name)
                self.assertTrue(entry.label and entry.label == entry.label.strip())
                site = parse_https_url(entry.site_url)
                self.assertEqual(private_parameter_keys(site), ())
                self.assertIsInstance(entry.link_origins, tuple)
                self.assertEqual(entry.link_origins, ("https://" + hosts[name],))
                self.assertTrue(all(is_bare_origin(origin) for origin in entry.link_origins))
                self.assertEqual(site.origin, "https://" + hosts[name])
                self.assertEqual(rehearsal_gate(sources=(name,)), [])


def recontext(snapshot, edit):
    """Same snapshot with an edited inventory body and the digest of that edited body."""
    body = json.loads(snapshot.lineage.context_json)
    edit(body)
    return retext(snapshot, json.dumps(body, sort_keys=True, separators=(",", ":")))


def retext(snapshot, text):
    return replace(snapshot, lineage=replace(
        snapshot.lineage, context_json=text,
        inventory_sha256=sha256(text.encode("utf-8", "surrogatepass")).hexdigest()))


def relineage(snapshot, **changes):
    return replace(snapshot, lineage=replace(snapshot.lineage, **changes))


class GoldPort(unittest.TestCase):
    def test_approved_dataset_returns_only_the_two_projections(self):
        self.assertEqual(gold_source.approved_dataset("jobs"), "job_explorer")
        self.assertEqual(gold_source.approved_dataset("facets"), "filter_options")
        self.assertEqual(APPROVED_PROJECTIONS, {"jobs": "job_explorer", "facets": "filter_options"})

    def test_five_other_gold_datasets_and_arbitrary_names_are_refused(self):
        unpublished = ("homepage_metrics", "skill_demand", "market_trends", "salary_statistics",
                       "source_coverage")
        writer = (ROOT / "data_platform" / "gold" / "writer.py").read_text(encoding="utf-8")
        keys = re.search(r"^KEYS = \{(.*?)^\}", writer, re.DOTALL | re.MULTILINE).group(1)
        gold = set(re.findall(r'^\s+"(\w+)":', keys, re.MULTILINE))
        self.assertEqual(gold, set(unpublished) | set(APPROVED_PROJECTIONS.values()))
        self.assertEqual(set(UNPUBLISHED_GOLD_DATASETS), set(unpublished))
        arbitrary = ("job_explorer", "filter_options", "", "JOBS", "Jobs", "jobs ", " facets",
                     "metrics", "snapshot_registry", "source_permissions", "jobs, salary_statistics",
                     "*", None, 0)
        for name in (*unpublished, *arbitrary):
            with self.subTest(name=name):
                with self.assertRaises(PublicationBlocked):
                    gold_source.approved_dataset(name)

    def test_snapshot_id_for_requires_a_canonical_uuid(self):
        run = support.RUN_A
        self.assertEqual(gold_source.snapshot_id_for(run), "gold_" + run.replace("-", ""))
        self.assertNotEqual(gold_source.snapshot_id_for(run), gold_source.snapshot_id_for(support.RUN_B))
        mixed = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        self.assertEqual(gold_source.snapshot_id_for(mixed), "gold_" + "a" * 12 + "4aaa8aaa" + "a" * 12)
        refused = (mixed.upper(), "{" + run + "}", run.replace("-", ""), "urn:uuid:" + run,
                   run + " ", " " + run, run + "\n", run[:-1], run + "1", "not-a-uuid", "", None, 7,
                   run.encode(), "gold_" + run.replace("-", ""))
        for value in refused:
            with self.subTest(value=value):
                with self.assertRaises(PublicationBlocked):
                    gold_source.snapshot_id_for(value)

    def test_projection_sha256_is_independent_of_input_order(self):
        snapshot = support.make_gold()
        digest = gold_source.projection_sha256(snapshot)
        self.assertRegex(digest, r"\A[a-f0-9]{64}\Z")
        self.assertEqual(digest, gold_source.projection_sha256(support.make_gold()))
        shuffles = (lambda rows: rows[::-1], lambda rows: rows[5:] + rows[:5],
                    lambda rows: rows[1::2] + rows[::2])
        for index, shuffle in enumerate(shuffles):
            with self.subTest(shuffle=index):
                moved = replace(snapshot, jobs=shuffle(snapshot.jobs), facets=shuffle(snapshot.facets))
                self.assertNotEqual((moved.jobs, moved.facets), (snapshot.jobs, snapshot.facets))
                self.assertEqual(gold_source.projection_sha256(moved), digest)

    def test_projection_sha256_changes_with_any_field(self):
        snapshot = support.make_gold()
        digest = gold_source.projection_sha256(snapshot)
        card, option = snapshot.jobs[3], snapshot.facets[2]
        card_changes = dict(
            row_id=999, posting_key=card.posting_key + "x", title=card.title + "x",
            company=card.company + "x", location="Elsewhere", country="NL", role_id="data_analyst",
            mode="other", published_at_us=card.published_at_us - 1000, skill_ids=("zzz",),
            source="mock", source_url=card.source_url + "&x=1")
        self.assertEqual(set(card_changes), {field.name for field in fields(JobCard)})
        for field, value in card_changes.items():
            with self.subTest(card=field):
                self.assertNotEqual(getattr(card, field), value)
                jobs = tuple(replace(row, **{field: value}) if row is card else row
                             for row in snapshot.jobs)
                self.assertNotEqual(gold_source.projection_sha256(replace(snapshot, jobs=jobs)), digest)
        option_changes = dict(facet="skill" if option.facet != "skill" else "mode",
                              value=option.value + "x", label=option.label + "x",
                              sort_order=option.sort_order + 50, row_ids=option.row_ids + (999,))
        self.assertEqual(set(option_changes), {field.name for field in fields(FacetOption)})
        for field, value in option_changes.items():
            with self.subTest(option=field):
                facets = tuple(replace(row, **{field: value}) if row is option else row
                               for row in snapshot.facets)
                self.assertNotEqual(
                    gold_source.projection_sha256(replace(snapshot, facets=facets)), digest)
        for name, other in {
                "card removed": replace(snapshot, jobs=snapshot.jobs[:-1]),
                "option removed": replace(snapshot, facets=snapshot.facets[:-1]),
                "optional field cleared": support.with_cards(
                    snapshot, [replace(card, location=None) if row is card else row
                               for row in snapshot.jobs], snapshot.facets),
                "skill order": replace(snapshot, jobs=tuple(
                    replace(row, skill_ids=row.skill_ids[::-1]) for row in snapshot.jobs))}.items():
            with self.subTest(name):
                self.assertNotEqual(gold_source.projection_sha256(other), digest)

    def test_projection_sha256_refuses_values_outside_the_contract_types(self):
        snapshot = support.make_gold()
        card = snapshot.jobs[0]
        for name, value in {"float instant": dict(published_at_us=float(card.published_at_us)),
                            "datetime instant": dict(published_at_us=support.CUTOFF),
                            "bytes title": dict(title=b"Fixture"),
                            "set of skills": dict(skill_ids={"sql"}),
                            "text row id": dict(row_id="0")}.items():
            with self.subTest(name):
                jobs = (replace(card, **value), *snapshot.jobs[1:])
                with self.assertRaises(LineageConflict):
                    gold_source.projection_sha256(replace(snapshot, jobs=jobs))
        self.assertTrue(gold_source.projection_sha256(snapshot))

    def test_check_snapshot_accepts_consistent_snapshots(self):
        for source, run in (("test_publisher", support.RUN_A), ("mocksource", support.RUN_B),
                            ("mock", support.RUN_C)):
            with self.subTest(source=source):
                self.assertIsNone(gold_source.check_snapshot(
                    run, support.make_gold(run, source=source)))
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, support.make_gold(count=0)))
        self.assertIsNone(gold_source.check_snapshot(
            support.RUN_A, support.make_gold(country="NL", role="data_analyst")))

    def test_check_snapshot_refuses_lineage_that_is_not_the_pinned_build(self):
        good = support.make_gold(count=0)
        other = support.make_gold(support.RUN_B, count=0)
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, good))
        cutoff = good.lineage.cutoff_us

        def spec(**changes):
            return lambda body: body["spec"].update(changes)

        cases = {
            "lineage of another run": other,
            "run id of another run": relineage(good, run_id=support.RUN_B),
            "snapshot id of another run": relineage(good, snapshot_id=other.lineage.snapshot_id),
            "snapshot id not derived from the run": relineage(good, snapshot_id="gold_" + "0" * 32),
            "tampered context": relineage(good, context_json=good.lineage.context_json.replace(
                '"source_permissions":3', '"source_permissions":4')),
            "context of another run": relineage(good, context_json=other.lineage.context_json),
            "digest of another run": relineage(good, inventory_sha256=other.lineage.inventory_sha256),
            "digest mismatch": relineage(good, inventory_sha256="0" * 64),
            "digest uppercase": relineage(good, inventory_sha256=good.lineage.inventory_sha256.upper()),
            "digest truncated": relineage(good, inventory_sha256=good.lineage.inventory_sha256[:63]),
            "digest missing": relineage(good, inventory_sha256=None),
            "context missing": relineage(good, context_json=None),
            "lineage source differs": relineage(good, source_id="mock"),
            "lineage country differs": relineage(good, country_code="NL"),
            "lineage role differs": relineage(good, role_id="data_analyst"),
            "lineage cutoff later": relineage(good, cutoff_us=cutoff + 1),
            "lineage cutoff earlier": relineage(good, cutoff_us=cutoff - 1),
            "context source differs": recontext(good, spec(source_id="mock")),
            "context country differs": recontext(good, spec(country_code="NL")),
            "context role differs": recontext(good, spec(role_id="data_analyst")),
            "context cutoff differs": recontext(good, spec(as_of_at="2026-03-01T00:00:01Z")),
            "context snapshot differs": recontext(good, spec(snapshot_id=other.lineage.snapshot_id)),
            "context run differs": recontext(good, lambda body: body.update(run=support.RUN_B)),
        }
        for key in ("pins", "identities", "grants", "barrier"):
            cases[f"empty {key}"] = recontext(good, lambda body, key=key: body.update({key: {}}))
            cases[f"null {key}"] = recontext(good, lambda body, key=key: body.update({key: None}))
            cases[f"missing {key}"] = recontext(good, lambda body, key=key: body.pop(key))
        for name, snapshot in cases.items():
            with self.subTest(name):
                with self.assertRaises(LineageConflict):
                    gold_source.check_snapshot(support.RUN_A, snapshot)
        with self.assertRaises(LineageConflict):
            gold_source.check_snapshot(support.RUN_B, good)
        self.assertIsNone(gold_source.check_snapshot(
            support.RUN_A, recontext(good, lambda body: None)))

    def test_check_snapshot_refuses_rows_outside_scope_or_after_the_cutoff(self):
        good = support.make_gold()
        cutoff = good.lineage.cutoff_us
        self.assertEqual(max(card.published_at_us for card in good.jobs), cutoff)
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, good))
        cases = dict(source="mock", country="NL", role_id="data_analyst",
                     published_at_us=cutoff + 1, )
        extra = {"far after the cutoff": dict(published_at_us=cutoff + 86_400_000_000),
                 "instant missing": dict(published_at_us=None),
                 "instant is a flag": dict(published_at_us=True),
                 "instant is text": dict(published_at_us=str(cutoff)),
                 "source differs in case": dict(source="Test_Publisher"),
                 "country differs in case": dict(country="gb")}
        variants = [(field, {field: value}) for field, value in cases.items()] + list(extra.items())
        for position, (name, change) in itertools.product((0, 11, 23), variants):
            with self.subTest(name, position=position):
                cards = list(good.jobs)
                cards[position] = replace(cards[position], **change)
                with self.assertRaises(LineageConflict):
                    gold_source.check_snapshot(support.RUN_A, replace(good, jobs=tuple(cards)))

    def test_check_snapshot_reports_an_unreadable_context_as_a_lineage_conflict(self):
        good = support.make_gold(count=0)
        cases = {
            "not json": retext(good, "{not json"),
            "empty text": retext(good, ""),
            "json list": retext(good, "[]"),
            "json null": retext(good, "null"),
            "json text": retext(good, '"context"'),
            "no spec": recontext(good, lambda body: body.pop("spec")),
            "spec is a list": recontext(good, lambda body: body.update(spec=[])),
            "no run": recontext(good, lambda body: body.pop("run")),
            "no cutoff": recontext(good, lambda body: body["spec"].pop("as_of_at")),
            "cutoff is not a time": recontext(good, lambda body: body["spec"].update(as_of_at="soon")),
            "cutoff is empty": recontext(good, lambda body: body["spec"].update(as_of_at="")),
            "no source": recontext(good, lambda body: body["spec"].pop("source_id")),
        }
        for name, snapshot in cases.items():
            with self.subTest(name):
                with self.assertRaises(LineageConflict):
                    gold_source.check_snapshot(support.RUN_A, snapshot)
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, good))

    def test_check_snapshot_reports_a_cutoff_that_is_not_text_as_a_lineage_conflict(self):
        good = support.make_gold(count=0)
        for value in (None, 20260301, [], {}, True):
            with self.subTest(as_of_at=value):
                snapshot = recontext(good, lambda body: body["spec"].update(as_of_at=value))
                with self.assertRaises(LineageConflict):
                    gold_source.check_snapshot(support.RUN_A, snapshot)
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, good))

    def test_check_snapshot_reports_context_text_that_cannot_be_encoded_as_a_lineage_conflict(self):
        good = support.make_gold(count=0)
        text = good.lineage.context_json.replace("table-b", "table-\ud800")
        self.assertNotEqual(text, good.lineage.context_json)
        with self.assertRaises(LineageConflict):
            gold_source.check_snapshot(support.RUN_A, retext(good, text))
        self.assertIsNone(gold_source.check_snapshot(support.RUN_A, good))


if __name__ == "__main__":
    unittest.main()
