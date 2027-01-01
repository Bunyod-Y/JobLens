# Snapshot Publisher (Phase 7A)

Status: implemented 2026-12-30, local/test storage only. Public storage and CDN deployment are not implemented. No Delta table was created or changed. Package: `data_platform/publishing/`. Tests: `tests/publishing/`.

**This text describes Phase 7A.** The Spark adapters and the Delta stores have since run on Databricks in the `test` environment, see [durable_publication.md](durable_publication.md) and [phase_9_closure.md](phase_9_closure.md). Statements below that they have not, and the matching open points in section 12, are older.

## 1. Purpose and scope

The publisher turns one READY Gold snapshot into the four files of public snapshot contract v1 and activates them by moving one pointer. It is the only code path from Gold to anything a browser can read.

| File | Path | Built from |
| --- | --- | --- |
| `current.json` | `/data/current.json` | pinned snapshot id and times (the only mutable object) |
| `manifest.json` | `/data/v/{snapshot_id}/manifest.json` | source policy, coverage, descriptors of the two data files |
| `jobs.json` | `/data/v/{snapshot_id}/jobs.json` | Gold `job_explorer` |
| `facets.json` | `/data/v/{snapshot_id}/facets.json` | Gold `filter_options` |

`model.APPROVED_PROJECTIONS` names the two Gold datasets that have a public form. The other five (`homepage_metrics`, `skill_demand`, `market_trends`, `salary_statistics`, `source_coverage`) are listed in `model.UNPUBLISHED_GOLD_DATASETS` and cannot be requested through the Gold port: `gold_source.approved_dataset()` refuses every other name.

There is no `metrics.json`, no salary data and no aggregate of any kind. Contract v1 (`contracts/public-snapshot-v1.schema.json`, `contracts/README.md`) is unchanged, and so is the browser reader (`web/src/lib/snapshot.ts`). The package uses the standard library only; `pyspark` is imported lazily inside `spark_adapters.py`.

## 2. Architecture and module map

The publisher is one orchestrating class over six ports. Every store it touches sits behind an abstract class, so the protocol can be tested with local adapters and later run against real ones.

| Module | Responsibility |
| --- | --- |
| `errors.py` | Exception taxonomy. Every failure is a refusal; each class has a safe `code`. |
| `model.py` | Frozen dataclasses of the publication model, `APPROVED_PROJECTIONS`, `FACETS`. |
| `canonical.py` | Deterministic JSON bytes, strict JSON parsing, SHA-256, exact UTC text, JavaScript-compatible length and trim checks. |
| `schema.py` | Strict draft-07 subset validator bound to the repository schema file. |
| `urls.py` | Safe HTTPS URL subset, origin, private-parameter detection. |
| `exporter.py` | `SnapshotExporter` interface and `JsonSnapshotExporter`: export, consumer-equivalent verify, budget, allowlists, forbidden-field scan. |
| `_localfs.py` | Local file primitives: create-only write, atomic replace, OS lock, safe key-to-path mapping. |
| `storage.py` | `StorageCapabilities`, `SnapshotStorage` interface, `LocalSnapshotStorage`. |
| `guard.py` | `PublisherGuard` interface, `LocalPublisherGuard`. |
| `registry.py` | `PublicationRecord`, the state machine, `PublicationRegistry` interface, `LocalPublicationRegistry`. |
| `authorization.py` | Channels, the environment gate, `PermissionAuthority` interface, `authorize()`, synthetic source policy. |
| `gold_source.py` | `GoldSnapshotSource` interface, lineage and scope checks, projection digest. |
| `spark_adapters.py` | `SparkGoldSnapshotSource`, `SparkPermissionAuthority`. Mock-tested only; never run against Databricks. |
| `publisher.py` | `SnapshotPublisher`: publish, reconcile, rollback, revoke, enforce, status. |

### Ports

```python
class GoldSnapshotSource(ABC):
    def load(self, run_id: str) -> GoldSnapshot

class PermissionAuthority(ABC):
    def evaluate(self, source_id: str, permission_type: str, at: datetime) -> Grant

class SnapshotStorage(ABC):
    capabilities -> StorageCapabilities                       # property
    def create(self, key: str, data: bytes, *, cache_control: str) -> str       # ObjectExists
    def read(self, key: str) -> StoredObject                                    # ObjectNotFound
    def replace(self, key: str, data: bytes, *, expected_version: str | None,
                cache_control: str) -> str                                      # PreconditionFailed
    def delete(self, key: str, *, expected_version: str) -> None
    def purge(self, keys) -> None                             # default: UnsupportedCapability
    def unresolved_writes(self) -> tuple                      # raised, and may still take effect

class PublicationRegistry(ABC):
    def get(self, snapshot_id: str) -> PublicationRecord | None
    def create(self, record: PublicationRecord) -> PublicationRecord
    def update(self, record: PublicationRecord, *, expected_revision: int) -> PublicationRecord
    def list(self) -> tuple
    def unresolved_writes(self) -> tuple                      # as in SnapshotStorage

class PublisherGuard(ABC):
    def acquire(self, holder: str) -> GuardClaim              # PublisherBusy
    def check(self, claim: GuardClaim) -> None                # OwnershipLost
    def release(self, claim: GuardClaim) -> None
    def inspect(self) -> dict
    def force_release(self, *, generation: int, token: str, holder: str, confirmation: str) -> None
    def unresolved_writes(self) -> tuple                      # as in SnapshotStorage

class SnapshotExporter(ABC):
    format_id: str; schema_version: int; pointer_path: str
    def export(self, snapshot: PublicSnapshot) -> ExportBundle
    def verify(self, pointer: bytes, fetch, *, expected=None) -> VerifiedSnapshot
    def pointer_bytes(self, snapshot_id: str, published_at_us: int, expires_at_us: int) -> bytes
    def pointer_snapshot_id(self, pointer: bytes) -> str
    def version_paths(self, snapshot_id: str) -> tuple        # manifest last
```

`expected_version=None` on `replace` means "the object must not exist". The exporter is the format boundary: the publisher never looks inside an artifact. JSON (`format_id = "json-v1"`) is the only implementation.

### Constructing a publisher

```python
publisher = SnapshotPublisher(
    gold=SparkGoldSnapshotSource(), authority=SparkPermissionAuthority(),
    storage=LocalSnapshotStorage(rehearsal / "site"),
    registry=LocalPublicationRegistry(rehearsal / "control"),
    guard=LocalPublisherGuard.provision(rehearsal / "control"),
    source_policy=SYNTHETIC_SOURCE_POLICY, channel=Channel.TEST)
result = publisher.publish(run_id)
# also: reconcile(), rollback(target_snapshot_id=None, *, reason),
#       revoke(snapshot_id, *, reason, takedown=True), enforce(), status()
```

Optional arguments: `exporter` (default `JsonSnapshotExporter()`), `settings` (an injected settings object; it can only tighten the gate, see section 5), `clock` (default UTC now), `ttl` (default `DEFAULT_TTL`, 24 hours). The constructor refuses a non-`Channel` channel, a non-positive `ttl`, and a registry or guard directory that lies inside the storage root or contains it. The tests build the same object with in-memory Gold and authority fakes (`tests/publishing/support.py::Harness`).

## 3. Artifact rules

### Deterministic serialization

Equal input produces equal bytes, so `bytes` and `sha256` are reproducible across rebuilds and retries.

| Rule | Detail |
| --- | --- |
| Canonical JSON | `json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`: the repository convention of `bronze/payload_hash.py`. Keys sorted at every depth, no insignificant whitespace, no trailing newline. |
| Encoding | UTF-8 without BOM, characters unescaped. Text that is not valid Unicode (a lone surrogate) is refused. |
| Numbers | Integers only, from `-9007199254740991` to `9007199254740991` in public artifacts. A float anywhere is refused, never coerced. (Private registry records keep the full integer range: a grant may end after the year 2255, which does not fit that range in microseconds.) |
| Timestamps | Always `YYYY-MM-DDTHH:MM:SS.sssZ`, identical to JavaScript `toISOString()`. A value that is not an exact millisecond is refused, never rounded. The whole-second form contract v1 also permits (`...SSZ`) is accepted on verification, as in the browser reader, and compared as an instant; it is never emitted. |
| Optional fields | `location` and `mode` are omitted when absent, never written as `null`. `coverage` is omitted when the model has none. |
| Facets | All four groups (`role`, `country`, `mode`, `skill`) are always present, possibly empty. Options are emitted in Gold `sort_order`, which must be contiguous from zero; `sort_order` itself is never exported. |
| Row ids | Emitted as Gold assigned them. Verification requires `row_id == array index` (contiguous from zero) and rows ordered by `published_at` descending, then `posting_key` ascending in UTF-16 code-unit order. The exporter never renumbers, reorders, drops or repairs a row; a violation blocks the export. |

### Validation layers

`export()` ends by calling `verify()` on its own output, and the publisher calls `verify()` again on the bytes read back from storage. One implementation therefore judges a fresh export, a stored version and a rollback target. `verify()` applies the stricter of the schema, the browser reader and the publisher's own rules:

1. Bytes: payload budget of the file, then (when expected digests are given) exact size and SHA-256, then the manifest descriptor's size and SHA-256 for the two data files. Only then is anything parsed.
2. Strict parse (`canonical.strict_loads`): UTF-8, no BOM, no duplicate keys, no floats or non-finite numbers, no unsafe integers.
3. Schema: `schema.ContractSchema` validates each document against its definition in `contracts/public-snapshot-v1.schema.json` with draft-07 semantics.
4. Recursive forbidden-field scan (`exporter.forbidden_keys`): every object key at every depth. Refused are exact names such as `description`, `run_id`, `business_hash`, `sort_order`, `evidence_reference`, `permission_id`, `lineage`; prefixes `salary`, `seniority`, `aggregate`, `metric`, `permission`, `evidence`, `attribution`, `unapproved`; suffixes `_count`, `_ratio`, `_hash`, `_p25`, `_p75`, `_median`; and credential-like names. Keys of the manifest `sources` object are source ids, not field names, and are checked by the id rule instead.
5. Explicit allowlists (`POINTER_FIELDS`, `MANIFEST_FIELDS`, `COVERAGE_FIELDS`, `SOURCE_FIELDS`, `FILE_FIELDS`, `JOBS_FIELDS`, `JOB_FIELDS`, `FACETS_FIELDS`, `FACET_OPTION_FIELDS`). They repeat the schema on purpose: a schema edit alone cannot widen the export.
6. Reader-equivalent rules: ids and bounded trimmed text measured as the browser measures them (UTF-16 length, JavaScript `trim`, no control character U+0000-U+001F or U+007F anywhere in text), pointer and manifest agree on id, version and `published_at`, `expires_at > published_at`, every job source has a manifest entry and is not `adzuna` or `remotive` in any case, `posting_key` is `source:country:id` and unique, job `published_at` is not later than the snapshot's, jobs lie inside the declared coverage, and each facet option lists exactly the ascending row ids of the jobs that carry its value (no missing option, no extra row, no empty option).

Contract problems are collected per document (at most 50 are reported) and raised as `ContractViolation` whose messages name paths, never values. A size or digest mismatch or a missing file is `ArtifactIntegrityError`.

Why `schema.py` and not the `jsonschema` package: the publishing package depends on the standard library only, and the validator is deliberately stricter. It implements exactly the keywords the repository schema uses and refuses to load a schema containing any other keyword, so a contract change cannot be silently ignored by an older validator. Patterns are translated from ECMAScript (`$` becomes `\Z`, ASCII classes) and patterns using constructs whose meaning differs in Python are refused at load. `jsonschema` is used in tests only, as an independent oracle.

### Safe URLs

`urls.parse_https_url` accepts a strict subset of URL syntax on which it and a browser's URL parser agree about scheme, credentials, host, port and origin. Anything outside the subset is refused rather than normalized, and accepted link text is preserved byte for byte.

* Trimmed text of 1 to 2048 UTF-16 units, RFC 3986 characters only, every `%` followed by two hex digits.
* Lowercase `https://` exactly. No userinfo, no IPv4 or IPv6 literal, no punycode (`xn--`) label; the host is a lowercase DNS name whose last label starts with a letter; port 1 to 65535.
* Origin is `https://host`, with the port only when it is not 443. A `link_origins` entry must be exactly that form (no path, no trailing slash, no default port).
* A job `source_url` must parse, its origin must be in its source's `link_origins`, and no query or fragment parameter name may look like a credential (`api_key`, `token`, `secret`, `password`, `signature`, `credential`, `authorization`, `app_id`). Other parameters, including approved tracking parameters, are preserved. `site_url` must parse and carry no such parameter.

### Payload budget

One snapshot may use at most **2,000,000 bytes (decimal) of uncompressed UTF-8, counted over its four files together**: `jobs.json` + `facets.json` + `manifest.json` + `current.json` (`exporter.MAX_SNAPSHOT_BYTES`). The limit is inclusive. It is not a compressed size and not a per-file allowance.

The browser reader (`web/src/lib/snapshot.ts`, `maxSnapshotBytes`) applies the same value to the same four files and checks it on the declared sizes before it requests a data file. Both sides also limit `manifest.json` and `current.json` to 256 KiB each (`exporter.MAX_CONTROL_BYTES`, `maxManifestBytes`).

A snapshot or file over budget raises `PayloadBudgetExceeded` before any registry record or stored object exists, and the publication is blocked. Listings are never truncated, no row is dropped to fit, and no card limit exists. The remedy is a narrower Gold scope or a contract change, both outside this module.

## 4. Lifecycle

### State machine

A publication record moves through the publication subset of the `snapshot_registry` vocabulary. The transitions below are `registry.TRANSITIONS`; `check_update()` enforces them in every registry implementation, together with immutable pinned fields, append-only `authorizations` and `history`, and exactly one matching history entry per transition.

| From | Allowed next states |
| --- | --- |
| (new) | `VALIDATING` (create-only, with its first history entry) |
| `VALIDATING` | `VALIDATED`, `FAILED`, `EXPIRED`, `REVOKED` |
| `VALIDATED` | `PUBLISHED` (needs an activation intent of kind `publish`), `FAILED`, `EXPIRED`, `REVOKED` |
| `PUBLISHED` | `SUPERSEDED`, `EXPIRED`, `REVOKED` |
| `SUPERSEDED` | `PUBLISHED` (needs an activation intent of kind `rollback`), `EXPIRED`, `REVOKED` |
| `FAILED` | `REVOKED` |
| `EXPIRED` | `REVOKED` |
| `REVOKED` | none: the only state with no exit |

`FAILED` is used only for proven, non-retryable violations: an immutable artifact with other content already exists (`IMMUTABLE_CONFLICT`) or stored bytes fail verification twice (`READBACK_MISMATCH`). Environment-gate denials, a busy guard, a lost pointer race and transient storage errors never change a status, and no gate ever marks a record `FAILED`. Expiry and rights checks do change statuses: `EXPIRED` when `expires_at` has passed at resume, activation or rollback; `REVOKED` for every retained snapshot whose rights are proven denied (section 5); `SUPERSEDED` when the post-activation check cannot verify rights (section 6).

### Gold registry and publication registry

There are two registries with one shared key. They answer different questions and each has exactly one writer.

| | `metadata.snapshot_registry` (Gold) | Publication registry (`registry.py`) |
| --- | --- | --- |
| Question | Was this snapshot built, and is the build intact? | Was this snapshot validated, published, superseded or withdrawn? |
| Writer | Gold only | Publisher only |
| State of a good snapshot | `BUILDING`, for as long as Gold is ready | `VALIDATING` to `PUBLISHED`, then `SUPERSEDED`, `EXPIRED` or `REVOKED` |
| Key | `snapshot_id`, `run_id` | the same `snapshot_id` and `run_id` |

The link is one way. The publisher reads Gold readiness, copies Gold's lineage verbatim into the immutable `gold` field of its record, and compares it with Gold again before activation. It never writes `metadata.snapshot_registry`, `pipeline_runs` or any other Delta table. `BUILDING` in the Gold row therefore does not mean "not published": publication state is found only in the publication registry, and what is live is decided only by the pointer. Gold readiness requires the Gold row to stay `BUILDING`, and that row's single `permission_version INT` cannot hold multi-right lineage (sections 9 and 10).


### Publish sequence

1. Environment gate. Acquire the publisher guard. Run reconciliation (heals any earlier interruption).
2. Look up the record of this snapshot. `FAILED`, `EXPIRED`, `REVOKED`: refused, a new Gold build is required. `SUPERSEDED`: refused, use rollback. `PUBLISHED`: re-check current rights and return a replay result without writing an artifact. `VALIDATING` or `VALIDATED`: resume. None: new publication.
3. Load Gold through the port, which must confirm readiness before and after the read. Verify lineage against Gold's own inventory digest, scope and cutoff (a cutoff in the future is refused), and compute the projection digest.
4. Resolve the source policy entry and run the environment gate again with the source. New publication: evaluate all three rights now (phase `intent`).
5. New publication: pin `published_at` (now, floored to the millisecond) and `expires_at` (`published_at + ttl`, or the end of the earliest grant if sooner), export and self-verify, then create the record as `VALIDATING` with the pinned times, Gold lineage, artifact digests, source entries and the authorization. This record is the durable publication intent. Resume: if `expires_at` has passed the record becomes `EXPIRED`; otherwise rebuild the export from the pinned times, require the same Gold lineage, source policy and artifact digests, and only then evaluate all three rights (phase `resume`, covering the pinned `expires_at`). A changed Gold snapshot or source policy therefore refuses the resume before any right is evaluated.
6. Upload `jobs.json`, `facets.json`, then `manifest.json` with create-only writes. An object that already exists with identical bytes is accepted; other content is `FAILED`.
7. Read every stored byte back and verify it like a consumer against the pinned digests (one repeat), then `VALIDATING -> VALIDATED`.
8. Activation preflight at a fresh instant: environment gate, expiry, Gold re-read and compared with the pinned lineage and digest, rights re-evaluated and required to cover the pinned `expires_at` (phase `activation`), pointer read, and the monotonic rule against the live snapshot.
9. Write the durable activation intent (`kind`, expected pointer version and snapshot, authorization digest, guard generation) to the record.
10. One conditional write of the pointer: replace only if the stored version is the one read in step 8, or create only if none existed. Read the pointer back and require the exact bytes.
11. Registry finalization: this record `-> PUBLISHED`, every other `PUBLISHED` record `-> SUPERSEDED` (or `EXPIRED` if its time has passed).
12. Post-activation check: rights of the now-live snapshot are evaluated once more; a denial withdraws it at once and the call raises `PublicationBlocked`.
13. Purge the pointer from edge caches if the adapter can; otherwise, or if the purge fails, the result carries `purge_required=True`.

### What is and is not atomic

Artifact storage, the publication registry and Gold are three stores and **no transaction spans them. There is no cross-store atomicity and none is claimed.** The only atomic step of a publication is the single conditional write of the pointer in step 10. Everything else is ordered so that an interruption leaves a state the next run can recognise, and the pointer alone decides what is live: the registry is brought in line with the pointer, never the reverse.

| Interruption point | State left behind | What the next run does |
| --- | --- | --- |
| Before the intent (steps 1-5) | No record, nothing stored, pointer unchanged | Starts a new publication with new pinned times |
| After the intent, during upload | `VALIDATING`; none, some or all version files; no pointer change. A version without its manifest cannot be loaded | `publish(run_id)` resumes from the pinned record; existing identical files are accepted; output is byte-identical |
| Stored bytes differ from the pinned digests | `FAILED` (`READBACK_MISMATCH` or `IMMUTABLE_CONFLICT`); pointer unchanged; files stay until revoked | Refuses this snapshot; a new Gold build is needed; `revoke()` removes the files |
| Resumed after `expires_at` has passed | The record becomes `EXPIRED` before anything further is stored; pointer unchanged | Refuses this snapshot; a new Gold build is needed |
| After `VALIDATED`, before the activation intent | `VALIDATED`; pointer unchanged | Resume: upload is a no-op, readback, preflight, activation |
| After the activation intent, before the pointer write | `VALIDATED` with an intent; pointer unchanged | Reconciliation sees the old live snapshot and changes nothing; resume writes a fresh intent |
| Pointer write lost the race | `ConcurrentPointerChange`; record stays `VALIDATED` | Retry re-evaluates everything against the new live snapshot |
| Pointer write or artifact upload with unknown outcome | The object is read back: landed means continue. Not landed on an adapter with settled writes: the error propagates and the record keeps its state. Otherwise `UnsettledWrite` and the guard stays owned | Operator confirms the write is dead or landed, releases the guard, reconciles (section 7) |
| **After pointer activation, before registry finalization** | **The new snapshot is live; its record is still `VALIDATED` with a `publish` intent; the previous record is still `PUBLISHED`** | Reconciliation, which every guarded operation runs first, finds the pointer naming this record, finalizes it to `PUBLISHED`, moves the previous one to `SUPERSEDED` or `EXPIRED`, and then runs the post-activation rights check the interrupted call never reached |
| Between the two finalization writes | Two `PUBLISHED` records, one pointer | The record the pointer does not name becomes `SUPERSEDED` or `EXPIRED` |
| After finalization, before the post-activation check | Live and `PUBLISHED`, check not run | The next `enforce()` or `publish()` replay evaluates rights |
| Revocation intent written, pointer not yet removed | `PUBLISHED` with a `withdrawal` intent whose target is `REVOKED`; pointer still present | Reconciliation completes the revocation: the decision was durable, so the pointer is removed, the record becomes `REVOKED` and a pending takedown runs. A reversible withdrawal (target `SUPERSEDED`) interrupted here is not completed; `enforce()` re-evaluates rights |
| Revocation intent written for a snapshot that is not live, status not yet changed | Any non-`REVOKED` state with a `REVOKED` withdrawal intent | Reconciliation moves it to `REVOKED` and runs the pending takedown. It can never be restored in between |
| Pointer removed, status not yet changed | `PUBLISHED` with a `withdrawal` intent; no pointer | Reconciliation applies the intent's target status, then any pending takedown |
| `REVOKED`, takedown interrupted | `REVOKED`, `takedown_pending`; manifest already gone if any file was removed | Reconciliation removes the remaining files and records completion |
| A late pointer write lands on a snapshot that is `REVOKED` or has a pending revocation intent | Pointer names that record; the snapshot it displaced is still `PUBLISHED` | Reconciliation removes the pointer and completes the revocation: revocation wins over any activation. The displaced snapshot becomes `SUPERSEDED` and stays restorable by rollback |
| The live pointer is withdrawn while an earlier finalization was still unfinished | Pointer gone; an older record still `PUBLISHED` | The withdrawal itself moves every other `PUBLISHED` record to `SUPERSEDED`, so nothing is left `PUBLISHED` without a pointer |

Rollback has the same activation shape (`SUPERSEDED` with a `rollback` intent, finalized by reconciliation if the pointer already names it). An activation intent is marked `finalized` when it is used, so reconciliation never adopts a later pointer change with an old intent, and the direct path and reconciliation write the same record.

Reconciliation refuses to guess. It raises `RegistryInconsistent` before changing anything when the pointer names an unregistered snapshot, differs from the pointer bytes registered for that snapshot, or names a record in a state no protocol step could have activated. It raises the same error when a `PUBLISHED` record has no pointer and no withdrawal intent; in that case the same pass may already have applied the durable withdrawal intent of another snapshot (for example an interrupted revocation moved to `REVOKED`), and that snapshot's takedown stays pending until the inconsistency is resolved. In that last case every operation except `revoke()` and `enforce()` stops at the same error, so revocation is the way out. `revoke()` and `enforce()` also proceed past an unreadable pointer, an unreadable unrelated record and a version that cannot be deleted yet.

`reconcile()` is the guarded public form; `publish`, `rollback`, `revoke` and `enforce` run the same logic first. A hard kill also leaves the guard owned, which must be cleared before anything can run (section 7).

### Idempotency and ordering

* Retries are byte-identical. `published_at` and `expires_at` are pinned in the intent and are immutable registry fields, so a resumed publication rebuilds the same four files, and a rollback rebuilds the exact pointer the snapshot had before.
* Repeating `publish()` for the live snapshot writes no artifact and returns `replayed=True`.
* Upload is create-only, registry writes are revision-checked, the pointer moves by compare-and-swap. Two publications racing each other are therefore safe even without the guard. The order of a revocation against a concurrent activation does rest on the guard; if it is bypassed, reconciliation is the backstop (a pointer that lands on a revoked snapshot is removed).
* Monotonic rule: a publication replaces the live snapshot only if its Gold cutoff is not older and its `published_at` is strictly later. Otherwise it is refused ("a newer snapshot is already published"). While a snapshot is live, rollback is the only way back. The rule compares with the live snapshot only: after a withdrawal there is no live snapshot, and an older Gold snapshot that passes every gate can be published.

## 5. Authorization

### Channels

`environment_problems()` reports every reason the environment forbids a channel. Only `publish` and `rollback` pass this gate. `reconcile`, `revoke` and `enforce` are never gated: a switch that stops publishing must not stop a takedown.

| Requirement | `Channel.TEST` | `Channel.PUBLIC` |
| --- | --- | --- |
| `validate_settings()` passes; the three switches are real booleans | required | required |
| `ALLOW_PUBLIC_METRICS` | `False` | `False` |
| Storage: conditional create, replace, delete and read-after-write | required | required |
| Source not blocked by the contract (`adzuna`, `remotive`) | required | required |
| `ENVIRONMENT` | `"test"` | `"production"` |
| `ALLOW_PUBLICATION` | `False` | `True` |
| `ALLOW_EXTERNAL_CALLS`, `APPROVED_TEST_CALLS_REMAINING` | `False`, `0` | not checked |
| Storage visibility | `"test"` | `"public"`, with cache headers and purge |
| Sources | synthetic only (`mocksource`, `mock`, `test_publisher`); the publisher also requires exactly the `SYNTHETIC_SOURCE_POLICY` entry | none synthetic; every source in `APPROVED_PUBLIC_SOURCES` |

The gate is evaluated against the injected settings and against the repository's `data_platform.config.settings`. Injection can only add problems; it can never remove the repository floor.

The test channel can never publish publicly: it refuses storage whose visibility is not `"test"`, refuses any non-synthetic source, and is disabled, not promoted, by `ALLOW_PUBLICATION=True`. The local adapter additionally refuses any path under `web/public`.

The public channel cannot complete in this phase, whatever the flags say: `APPROVED_PUBLIC_SOURCES` is empty, no storage adapter declares public visibility, the repository settings floor (`ENVIRONMENT="test"`, `ALLOW_PUBLICATION=False`) is always checked, and Gold itself builds only synthetic sources under test isolation.

### Rights, attribution, denial

Every source needs three rights, each evaluated on its own at the current instant: `PUBLIC_LISTINGS`, `PUBLIC_JSON_REDISTRIBUTION`, `CDN_DISTRIBUTION`. All three are evaluated even after one is denied, and each denial is reported as `source/right: cause`. One right never implies another.

A grant authorizes only if the decision is `GRANTED`, it echoes the requested source, right and instant, it has an identity, a version of at least 1, status `APPROVED`, an interval that contains the instant (inclusive start, exclusive end) and an evidence reference, and its attribution requirement is known. When attribution is required, the grant must carry attribution text and a safe HTTPS attribution link, and the published source entry must show exactly that text as `label` and that link as `site_url`.

| Outcome | Meaning | Effect |
| --- | --- | --- |
| Proven denial | The authority answered and the answer does not grant (revoked, ended, pending, missing, no evidence, attribution mismatch) | Blocks the operation. Every retained snapshot whose rights are proven denied becomes `REVOKED` and its files are removed, whatever its state |
| Unverified | The authority raised, answered a different question, or returned something that is not a well-formed answer (not a `Grant`, an unknown decision, a grant with a missing or wrongly typed field). The Spark adapter also reports the resolver's "conflicting active records" refusal this way when no active record is `REVOKED`: a renewal in progress is an open question, not a revocation | Blocks the operation. Nothing is revoked. If found by a sweep for the live snapshot, the pointer is removed and the record becomes `SUPERSEDED`, restorable by rollback |

Expiry coverage: at intent, `expires_at` is cut to the end of the earliest grant. At resume, activation and rollback every grant must still cover the pinned `expires_at`, otherwise the operation is refused ("authorization does not cover the pinned expiry"). So a pointer is never activated with a promise beyond a grant known at that moment. A grant shortened afterwards is not acted on early: `enforce()` records the changed grant, and the first `enforce()` after the grant has ended withdraws the snapshot. Until then the pointer's `expires_at` and the version files' `max-age` can exceed the new end.

Public metrics stay disabled. `PUBLIC_AGGREGATES`, `PUBLIC_SALARY_DATA` and `PUBLIC_SKILL_ANALYTICS` are never consulted because contract v1 has nothing they could authorize, and `ALLOW_PUBLIC_METRICS=True` is refused on both channels.

### Permission lineage

Each evaluation that allowed a publication step is appended to the record's `authorizations` list with its phase (`intent`, `resume`, `activation`, `rollback`). Sweeps append with phase `enforce`, or `post-activation` for the check that follows an activation or a reconciled activation: a proven denial always, an unverified answer for the live snapshot, and a granted answer for the live snapshot when its digest changed. One entry holds the instant, a digest and every grant in full: source, right, decision, reason, `permission_id`, `permission_version`, `permission_status`, the interval, `evidence_reference` and the three attribution fields. The digest is the SHA-256 of the canonical JSON of all grant identities (everything except the evaluation instant and the reason), so it is stable while rights are unchanged and changes when any right does. Three rights stay three grants: nothing is reduced to one `permission_version`.

Gold lineage is carried verbatim in the immutable `gold` field: run, snapshot, scope, cutoff, Gold's inventory body (`context_json`) and Gold's digest of it, plus the digest of the projected rows. The publisher verifies the pair and never rewrites it.

Evidence references never leave the private registry. They are forbidden keys in every artifact, error messages name only source and right, and the constructor refuses a registry located in the served tree.

## 6. Rollback, revocation and enforcement

**Rollback** restores a `SUPERSEDED` snapshot: the given target, or by default the live snapshot's `previous_snapshot_id`. The default is refused when the live snapshot was itself restored by a rollback: repeating an interrupted rollback must not walk a second step back, so the target is then named explicitly. All of the following are required at the moment of the rollback. An eligibility, expiry, integrity or authorization failure is `RollbackRefused`; an environment switch that is already closed when the call starts is `PublicationBlocked` (the parent class, so catch that); a lost pointer race is `ConcurrentPointerChange` and may be retried:

* a reason; a registered target on this channel whose status is `SUPERSEDED` (never `REVOKED`, `EXPIRED`, `FAILED`, `VALIDATING`, `VALIDATED`);
* the environment gate for the target's sources;
* the target not expired (an expired target becomes `EXPIRED`);
* current authorization of the target's published source entries, covering its pinned `expires_at`;
* immutable artifact integrity: the stored files and the rebuilt pointer verify against the digests pinned in the record;
* the pointer compare-and-swap succeeds.

The restored pointer is byte-identical to the one the snapshot originally had. Repeating a rollback whose target is already live is refused like any other non-`SUPERSEDED` target, and changes nothing. The monotonic rule does not apply to rollback. The post-activation check runs as in publish. An unverified answer from the permission store refuses the rollback and changes nothing else; whether the live snapshot stays served in that situation is decided by `enforce()`.

**Revocation overrides everything.** `revoke(snapshot_id, reason=...)` is legal from every state, is not subject to the environment gate, and proceeds even when reconciliation reports an inconsistent registry. A `REVOKED` snapshot can never be published or restored, and a proven denial discovered during a rollback revokes the target instead of restoring it. There is no automatic fallback to an older snapshot: after the live snapshot is revoked the site shows the unpublished state until an operator rolls back or a new snapshot is published, each with full re-authorization.

**Takedown** (`takedown=True`, the default, and always on a proven denial): the withdrawal intent is written first, then the pointer is removed if it names this snapshot, then the status changes, then the version files are deleted with the manifest first so the version stops loading at the first deletion. Completion is recorded in the intent; a takedown interrupted after the status change is finished by reconciliation. A revocation interrupted at any point after its intent was written is completed by reconciliation, including the pointer removal and the takedown (see the table in section 4). Only a reversible withdrawal interrupted before the pointer removal is left as it is.

**Purge obligation.** The withdrawal intent also names the keys whose edge copies must be purged (`purge_keys`): the pointer if the snapshot was live, and every file of the version on a takedown. The obligation is written before anything is removed and is closed (`purge_completed_at`) only when `storage.purge()` succeeds. An interruption or a failed purge therefore never loses it: every later reconciliation purges what is still owed, `ReconcileReport.purge_required` stays `True` until that succeeds, and `status()` shows `purge_pending` per snapshot. `enforce()` and `reconcile()` also return the result of each withdrawal they completed. Storage without the purge capability (the local adapter) can never close the obligation, so it stays pending there; the public channel requires the capability.

**Reversible withdrawal.** When rights cannot be verified, the live pointer is removed and the record becomes `SUPERSEDED` with its files intact. An outage of the permission store therefore takes the site to the unpublished state but destroys nothing.

**`enforce()`** re-evaluates the current rights of every retained snapshot, the live one first, and returns the withdrawals it made (a tuple, possibly empty), including any made by the reconciliation it runs first. A `REVOKED` snapshot is skipped only once its files are gone. A storage failure on one snapshot does not stop the sweep; the first such failure is raised at the end. It does not act on expiry: an expired live snapshot stays `PUBLISHED` with its pointer, `status()` reports `expired: true`, and the reader hides it. The publisher has no scheduler. How often `enforce()` runs is a deployment decision, and it bounds how long a revoked right can stay served.

### The permission-check-to-activation race

Rights are read from one store and the pointer is written to another. A right can be revoked after the last check and before the pointer write.

What is done: rights are evaluated at intent, again immediately before the activation intent and pointer write, once more right after activation (a denial there withdraws the snapshot in the same call), and by every later `enforce()` sweep.

What remains: a bounded window. Between the preflight check and the post-activation check a snapshot whose right was just revoked can be live, and a revocation that happens after the post-activation check stays served until the next `enforce()`. This window cannot be eliminated without a transaction spanning the permission store and storage, which does not exist.

### CDN and browser cache limits

* Version files are written with `public, max-age=<seconds until expires_at>, immutable` (`storage.immutable_cache`). The bound matters because browser caches cannot be purged.
* The pointer is written with `no-store`.
* `storage.purge()` is called only when the adapter declares the capability; otherwise results carry `purge_required=True`. A purge reaches CDN edges. It never reaches a browser cache or a copy someone already downloaded.
* `expires_at` is a hint the reader enforces. It is not access control: a version file remains fetchable by URL until it is deleted.
* A reader session that already loaded a snapshot keeps showing it until it reads the pointer again. An open jobs page does that every 5 minutes while visible, and when the tab returns or the network reconnects. If a check fails, the listings stay for at most 5 minutes after the last check that confirmed them. Expiry is enforced by the page's own clock.
* The local adapter stores no cache headers and has no edges, so none of this is exercised here beyond the values passed to the adapter.

## 7. Ownership

`PublisherGuard` serializes publishers. It is a separate abstraction with its own resource name (`"publisher"`) and its own store. It does not import, read, reset or release the Gold writer guard (`data_platform/gold/ownership.py`, `metadata_gold_writer_guard`).

* One owner at a time, identified by a random token and a generation that only grows. `acquire` fails with `PublisherBusy`; it never waits.
* Ownership never expires and is never stolen. A timeout proves nothing about a stalled publisher.
* `LocalPublisherGuard.provision()` creates the state once. The constructor never does, and a missing or invalid state file is `OwnershipLost`: recreating it on use would reset the generation while an earlier owner may still be running.
* The guard is released when an operation returns and when it fails with a known outcome, and in both cases only when no adapter reports an unresolved write. That is safe because a repeated write cannot overwrite an artifact or a record, and the pointer moves only by compare-and-swap.
* The guard is deliberately kept on `UnsettledWrite`: a write failed without a known outcome and may still land (a version file appearing after its takedown, a pointer appearing after a revocation). Nobody may act until that is resolved. This covers the storage, the registry and the guard itself, and also an operation that went on after the failed write and otherwise succeeded, as a revocation does after a failed reconciliation.
* Two cases differ. If **taking** the guard has no known outcome, it is free now and may become owned later. If **releasing** it has no known outcome, the operation is complete and only the release is open.
* For the same reason it is kept on such storage when the process is interrupted from outside (`KeyboardInterrupt`, `SystemExit`, a cancelled task): the interruption can hit a write that continues without the publisher.
* A hard kill leaves the guard owned. Every guarded operation, including `revoke()`, then fails with `PublisherBusy` until an operator releases it. `status()` is read-only and still works, also when the stored pointer is unreadable (it then reports `unreadable: true`). An unreadable pointer is damage from outside the protocol: `revoke()` and `enforce()` proceed past it, everything else stops until an operator removes it.

**For the nightly job use `tools/ops_recover.py` and [operations.md](operations.md), never these calls.** The tool demands the proof that step 2 asks for. Two steps differ there:

* **No `reconcile()` by hand.** It takes the guard again, and a right that cannot be read at that moment withdraws the live snapshot. The repair of the job run, or the next night, reconciles by itself and asks again.
* **No `publish()` by hand with the same `run_id`.** The guard would carry the same holder name as the one of the night, and nobody could tell whose it is.

Recovery of a publisher outside the nightly job, after a hard kill or an `UnsettledWrite`:

1. Stop admission of new publishers. Read `guard.inspect()` and record generation, token and holder.
2. Confirm that the previous process and every request it issued have terminated. If uncertain, leave the guard owned.
3. Call `force_release(generation=..., token=..., holder=..., confirmation="previous publisher process is confirmed terminated")` with exactly the recorded values. Anything else is `OwnershipLost`. The generation is never reset.
4. Run `reconcile()` and read its report and `status()`.
5. Retry the original operation with the same `run_id`. A terminal `FAILED` snapshot needs a new Gold build.

## 8. Storage

### Local/test adapter

`LocalSnapshotStorage` is the only storage adapter. On a local file system it guarantees:

* create-only writes that appear whole or not at all (temporary file in a private staging folder `.jl-staging` at the adapter root, `fsync`, hard link; a reader never sees a partial object, and a killed write leaves nothing beside the version files);
* replace and delete only if the stored version matches, serialized across threads and processes by an OS lock that the kernel drops when the process dies;
* `replace` refuses anything under `data/v/`: version folders are immutable;
* keys restricted to a safe grammar that cannot leave the root.

It refuses any directory or object path that contains the components `web/public` (in any spelling Windows resolves to them), and any directory that lacks its own sentinel file `.jl-test-storage` and holds anything other than the adapter's own `.jl-staging` folder and `.jl-storage.lock` file. Keys are at most 1024 characters, object data must be `bytes`, and every failure is a `StorageError`. It can therefore not adopt a folder the site is served from. The registry and guard adapters apply the same `web/public` refusal.

Known weakness: the version token is the SHA-256 of the content, so a token recurs when the same bytes are written again and an A-B-A sequence is invisible to compare-and-swap. This is acceptable only because local writes are synchronous. Durability is against process death, not power loss.

### Requirements for a production adapter

| Capability | Requirement | Typical mechanism |
| --- | --- | --- |
| `conditional_create` | Create an object only if absent, whole or not at all | `If-None-Match: *` |
| `conditional_replace` | Replace only if the stored version is the expected one | `If-Match` on ETag, or generation match |
| `conditional_delete` | Delete only if the stored version is the expected one | `If-Match`, or generation match |
| Version tokens | Unique per write, never derived from content alone | Object generation or version id |
| `strong_readback` | A read after a write returns that write, for every object including the pointer | Strong read-after-write consistency |
| `settled_writes` | A write that raised will not take effect later. If this cannot be promised, declare `False`: the publisher then keeps the guard owned after an unknown outcome | Request deadlines the store honours |
| `cache_control` | Persist a `Cache-Control` value per object | Object metadata |
| `purge` | Invalidate edge copies of given keys | CDN purge API |
| `visibility` | `"public"` only for the real public location | Adapter constant |
| Private control plane | Registry and guard in a separate, non-public location with their own conditional writes | Delta tables (section 9) |

Passing the local tests shows that the protocol is correct given these primitives. It does not prove that any cloud object store or CDN provides them, and nothing in this phase has been run against one. A rename is never assumed to be atomic, and no step requires several objects to change together.

## 9. Proposed Delta DDL

**Replaced in Phase 9** by setup script 19 and `delta_adapters.py`, see [durable_publication.md](durable_publication.md). The original proposal is kept for reference.

**PROPOSED - NOT APPLIED - do not run.** Nothing below exists in any catalog. Both tables need approval, exclusive provisioning and two-session conflict tests against real Delta before any adapter relies on them.

A publication registry. `metadata.snapshot_registry` cannot be reused: its single `permission_version INT` cannot hold three independent grants per source with identities, evidence and a digest per phase, and Gold readiness requires that row to stay `BUILDING` with null `validated_at` and `published_at`. JSON columns keep one record in one row, so an update is one conditional write on `revision`.

```sql
-- PROPOSED - NOT APPLIED - do not run.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_publication_registry (
  snapshot_id STRING NOT NULL, run_id STRING NOT NULL, channel STRING NOT NULL,
  format_id STRING NOT NULL, schema_version INT NOT NULL, status STRING NOT NULL,
  published_at TIMESTAMP NOT NULL, expires_at TIMESTAMP NOT NULL,       -- pinned, immutable
  scope_json STRING NOT NULL, sources_json STRING NOT NULL,
  gold_json STRING NOT NULL,                                            -- Gold lineage, verbatim
  artifacts_json STRING NOT NULL, manifest_path STRING NOT NULL, manifest_sha256 STRING NOT NULL,
  record_count BIGINT NOT NULL, total_bytes BIGINT NOT NULL,
  authorizations_json STRING NOT NULL,                                  -- append-only, every grant
  history_json STRING NOT NULL,                                         -- append-only
  activation_json STRING, withdrawal_json STRING,
  previous_snapshot_id STRING, superseded_by STRING,
  validated_at TIMESTAMP, activated_at TIMESTAMP, error_code STRING,
  created_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL,
  revision BIGINT NOT NULL                                              -- compare-and-swap token
) USING DELTA TBLPROPERTIES ('delta.isolationLevel' = 'Serializable');
-- create: insert-only MERGE on snapshot_id. update: UPDATE ... WHERE snapshot_id = :id
-- AND revision = :expected, exactly one row affected, after registry.check_update().
```

A publisher guard singleton, mirroring `data_platform/setup/16_gold_test_ownership.sql` for a different resource:

```sql
-- PROPOSED - NOT APPLIED - do not run.
CREATE TABLE IF NOT EXISTS joblens.test.metadata_publisher_guard
USING DELTA
TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
AS SELECT 'publisher' AS resource, CAST(0 AS BIGINT) AS generation,
          CAST(NULL AS STRING) AS owner, CAST(NULL AS STRING) AS holder,
          CAST(NULL AS TIMESTAMP) AS acquired_at;
```

Publisher writes to `pipeline_runs` and `data_quality_results` are deliberately absent. Both are among the metadata tables Gold pins by version during capture (`data_platform/gold/inputs.py`, `META`), so a publisher writing to them could disturb a concurrent Gold capture. Publication history lives in the publication record instead.

## 10. Contract conflicts and blocking dependencies

These were found in the repository and are reported here. None was resolved by changing established behaviour.

| # | Conflict | References | How this phase handles it |
| --- | --- | --- | --- |
| 1 | GL-31 says `ALLOW_PUBLICATION=True` is required before export. Gold readiness requires the same flag to be `False`, so with the flag on no Gold snapshot is ready | `tests/gold/qa/PHASE7_DEFERRED_SPECS.md` (GL-31); `data_platform/gold/inputs.py::isolated`, called by `gold_service._session` | Two channels. The test channel requires the flag `False` and can never be public. The public channel requires it `True`, independently of the three rights, and cannot complete until Gold can be ready outside test isolation |
| 2 | The documented lifecycle runs `BUILDING -> VALIDATING -> VALIDATED -> PUBLISHED` on `metadata.snapshot_registry`. Gold readiness requires that row to stay `BUILDING` with null `validated_at` and `published_at` | `data_platform/setup/04_create_metadata_tables.sql` (table 12), `docs/metadata_framework.md`; `data_platform/gold/gold_service.py::_verify_registry` | Separate publication registry; the Gold row is never written. Who owns that row after publication is undecided |
| 3 | No real source is publishable. Gold accepts only synthetic sources, and the contract and reader block `adzuna` and `remotive` | `data_platform/gold/context.py` (`BuildSpec.bind`); `contracts/README.md`, `web/src/lib/snapshot.ts` | `APPROVED_PUBLIC_SOURCES` is empty; test rehearsals use synthetic sources only |
| 4 | No repository table holds a source's public `label`, `site_url` or `link_origins`. `source_permissions` has attribution text and link only; Gold keeps a private host map for synthetic sources | `data_platform/setup/04_create_metadata_tables.sql` (`source_permissions`); `data_platform/gold/datasets.py` (`ORIGINS`) | Publisher-owned `source_policy` argument; `SYNTHETIC_SOURCE_POLICY` for the fixtures. A real source needs an owner-approved policy store |
| 5 | The 2 MB payload budget was written in no repository file before this phase | no match in `contracts/`, `docs/`, `web/` or `tests/` at the baseline | Decided as 2,000,000 bytes for the whole snapshot (`exporter.MAX_SNAPSHOT_BYTES`, and `maxSnapshotBytes` in the browser reader). If the unit or scope should be different, it is one constant each |
| 5a | The frontend workstream's reader refuses control characters anywhere in text; Gold's display rules only trim the edges of titles, companies, locations and labels | frontend worktree `web/src/lib/snapshot.ts` (`controlCharPattern`); `data_platform/gold/datasets.py` (`_optional`) | The exporter applies the reader's rule, so a Gold snapshot containing such a character is refused loudly instead of being published and then rejected whole by the browser. Excluding those rows is a Gold display-eligibility decision |
| 6 | SNAP-07 is a Playwright end-to-end test of the site | `tests/gold/qa/PHASE7_DEFERRED_SPECS.md` (SNAP-07) | Belongs to the frontend workstream. `test_reader_compat.py` only loads published bytes through the real reader under Node |
| 7 | The PUB-01..PUB-20 acceptance matrix was not available in any worktree | searched; no file names these ids | Tests are mapped to SNAP-01..08, GL-31 and GL-32 (section 13) |

## 11. Assumptions and open questions

* TTL: 24 hours by default, equal to the reader's freshness window. A snapshot is hidden (`expired`) at the moment it would otherwise be labelled `stale`, so one missed nightly run takes the listings offline until the next publication. A longer `ttl` can be passed explicitly.
* Coverage is emitted from the Gold scope: exactly one country and one role per snapshot.
* Attribution mapping: when a grant requires attribution, `label` must equal `attribution_text` and `site_url` must equal `attribution_url`. Whether a label may differ from the legal attribution text is undecided.
* `CDN_DISTRIBUTION` is required even for a non-public rehearsal that touches no CDN. Required anyway, so a rehearsal exercises the same gate as a publication.
* `PUBLIC_SKILL_ANALYTICS` is not required for the `skill_ids` on cards or the skill facet, because GL-31 does not list it. Whether per-listing skill ids count as skill analytics is a licensing question.
* The snapshot id is `gold_` plus the run UUID in hex, so the run UUID is visible in public paths although the key `run_id` is forbidden in artifacts.
* For the test environment, retention is set in [operations.md](operations.md#6-retention). Nothing deletes `SUPERSEDED`, `EXPIRED` or `FAILED` version folders; only a takedown removes files.
* Timestamps are emitted in `.sssZ` form only; both contract v1 forms are accepted on verification.
* The Spark adapters were written against the Gold and permission modules as they are and exercised with mocks only.

## 12. Remaining deployment requirements

- [ ] A production storage adapter meeting section 8, tested against the real store with two independent clients (conditional conflicts, interrupted writes, read-after-write).
- [ ] Delta-backed registry and guard: DDL approved, provisioned once, tested with two sessions.
- [ ] A separate execution identity with write access to the public location and the private control plane only.
- [ ] At least one real source: documented permission for all three rights with evidence, verified attribution, an approved source policy entry, an entry in `APPROVED_PUBLIC_SOURCES`, and a contract decision on the `adzuna`/`remotive` block.
- [ ] Gold able to build and be ready for a real source in production; conflicts 1 and 2 of section 10 resolved. Today readiness is tied to test isolation in four places: `gold/inputs.py::isolated` (every switch off, `ENVIRONMENT="test"`), `inputs.table` (`joblens.test.*` only), `gold_service.is_gold_ready` (`run.environment == "test"`) and `BuildSpec.bind` (synthetic sources only). Production needs a readiness check of its own that proves the same evidence (successful run, pinned inventory, live grants, critical checks, released writer) against production tables and does not read `ALLOW_PUBLICATION` at all: whether a build is good and whether publishing is allowed are separate questions, and only the publisher's gate should answer the second. Until that exists the flag must not be relaxed in `isolated()`, because that check is what keeps synthetic Gold data away from a publishing environment.
- [ ] `ENVIRONMENT="production"` and `ALLOW_PUBLICATION=True` by code release. `ALLOW_PUBLIC_METRICS` stays `False`.
- [ ] Scheduling: `publish` after Gold, `enforce()` at an agreed cadence, alerts on `RegistryInconsistent`, `UnsettledWrite`, `PublisherBusy`, `FAILED` and `purge_required`.
- [ ] CDN: per-object `Cache-Control` honoured, pointer verified `no-store` end to end, purge API wired, compression configured (the budget counts uncompressed bytes).
- [ ] An operation that removes old version folders, and a retention policy for a public store.
- [ ] Spark adapters run in an authorized test session.
- [ ] SNAP-07 run end to end with the frontend; `test_reader_compat.py` run in CI with the web dependencies installed.
- [ ] Operator runbook for guard recovery (section 7).

## 13. Tests

Run from the repository root. No Databricks, no network, no JVM; every file is written under a temporary directory.

```
python -B -m unittest discover -s tests/publishing -v
python -B -m unittest tests.publishing.test_publisher -v
```

| Module | Covers |
| --- | --- |
| `support.py` | Shared fixtures, not a test module: synthetic Gold builder, in-memory Gold and authority, fault-injecting storage wrapper, fixed clock, harness over the real local adapters. |
| `test_canonical_schema.py` | Canonical bytes, strict parsing, UTC text, trim and length helpers; schema validator against `jsonschema` as oracle; unsupported keywords and patterns; allowlists equal the schema's property sets. |
| `test_urls.py` | Accepted and refused URL forms, origins and ports, private parameters in query and fragment. |
| `test_exporter.py` | The four documents, blocked sources, forbidden fields, determinism, timestamps, optional fields, facet groups, row ids and order, payload budget, tampered bytes. |
| `test_storage_guard_registry.py` | Local adapter semantics, `web/public` refusal, create and compare-and-swap races across threads and processes, guard ownership and recovery, registry revisions and transitions. |
| `test_authorization.py` | Each right independently, grant defects, attribution, proven and unverified denials, channel separation, metrics switch, lineage digest; the Gold port (approved projections, lineage and scope checks, projection digest). |
| `test_publisher.py` | End-to-end publication on the local adapters: the four files, lineage, channel gates, refusals, determinism, expiry, payload budget, corruption, partial upload and resume, lineage pinning, supersession. |
| `test_publisher_recovery.py` | Fault injection at every storage call and registry write of publish, rollback and revoke; interruption after pointer activation; reconciliation and its refusals; guard contention, lost ownership, pointer compare-and-swap loss; unknown pointer-write outcomes; real-thread invariants. |
| `test_publisher_withdrawal.py` | Rollback eligibility and refusals, revocation and takedown from every state, enforcement (proven and unverified denials, several sources), expiry, purge. |
| `test_publisher_hardening.py` | Regressions from review: a pending revocation always wins, purge reporting when reconciliation completes a removal, registry repair before pointer removal, unrecordable reasons, uploads with unknown outcome, model shape. |
| `test_spark_adapters.py` | The Spark ports with mocked sessions: only the two approved tables are read, readiness before and after, resolver agreement. |
| `test_reader_compat.py` | Published bytes loaded by the real `web/src/lib/snapshot.ts` under Node. Skipped without Node and a TypeScript compiler. |

| Requirement | Test modules |
| --- | --- |
| SNAP-01 contract validation | `test_canonical_schema`, `test_exporter`, `test_publisher` |
| SNAP-02 blocked sources | `test_exporter`, `test_authorization` |
| SNAP-03 forbidden fields | `test_exporter` |
| SNAP-04 determinism | `test_exporter`, `test_publisher` |
| SNAP-05 URL security | `test_urls`, `test_exporter` |
| SNAP-06 timestamps | `test_canonical_schema`, `test_exporter` |
| SNAP-07 web end to end | Not covered here (frontend workstream). `test_reader_compat` exercises the reader and search functions only, without Playwright |
| SNAP-08 immutability and pointer safety | `test_storage_guard_registry`, `test_publisher`, `test_publisher_recovery`, `test_reader_compat` |
| GL-31 export gates | `test_authorization`, `test_publisher`, `test_publisher_withdrawal` |
| GL-32 metrics gates | `test_authorization` (the switch is refused and the metrics rights are never consulted; no metrics export exists to gate) |

## 14. Interview framing

"Publishing is a cross-store problem: files in object storage, lifecycle state in a registry and the source of truth in the warehouse, with no transaction across them. So we did not pretend to have one. We reduced the atomic step to a single compare-and-swap of one small pointer, made every other write either create-only or revision-checked, and wrote a durable intent before each irreversible step, so any crash leaves a state that a reconcile pass can finish from the pointer alone. Version folders are immutable and verified on readback the way the browser would read them, so a corrupt or partial upload can never become live. Authorization is three independent rights per source, re-checked immediately before and after activation and swept afterwards, and we say plainly that this bounds the revocation window rather than closing it. Revocation beats rollback, an unreachable permission store withdraws the pointer without destroying data, and a test channel that can never write to public storage lets us rehearse the whole protocol while real publication stays switched off. The local adapter proves the protocol, not the cloud: what a production store must provide is written down as a capability table, not assumed."
