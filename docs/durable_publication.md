# Durable test publication (Phase 9, package A)

**Status: validated on Databricks in the `test` environment** with commit `e3456e7`, see [phase_9_closure.md](phase_9_closure.md). Setup script 19 is applied. Test-only: synthetic source, private `joblens.test` tables, no public output. The nightly job definition in this repository publishes through these adapters, see section 5 of [orchestration.md](orchestration.md).

`data_platform/publishing/delta_adapters.py` implements the three stores of the snapshot publisher on Delta tables. The protocol in [snapshot_publisher.md](snapshot_publisher.md) is unchanged. Two rules about its guard were added in package D and its corrections:

* When the process is interrupted from outside (cancellation, `KeyboardInterrupt`) on storage without settled writes, the publisher keeps its guard.
* Before every release the publisher asks all three adapters for `unresolved_writes()`. While one is left, the guard stays owned and the operation ends with `UnsettledWrite`, for every operation and every caller.

| Port | Table | Atomic step |
| --- | --- | --- |
| Snapshot storage | `metadata_publication_objects`: one row per file, content as `BINARY` | Create only if the key is absent. Replace or delete only if the version matches |
| Publication registry | `metadata_publication_registry`: one row per publication | Update only if the revision matches |
| Publisher guard | `metadata_publisher_guard`: one row | Take only if free, at the generation that was read |

The row `data/current.json` is the live pointer. Replacing it is the only step that changes what is live.

**Why tables and not a volume.** A snapshot is at most 2,000,000 bytes. The documented Files API can create a file only if it is absent, but documents no conditional replace or delete, and the publisher needs all three. Phase 8 showed the same single-row pattern to be exclusive on real Delta tables in 12 races.

## Failed statements

| What Delta answers | Meaning | What happens |
| --- | --- | --- |
| A named write conflict | The statement has no effect | The condition is read again. The write is repeated, at most three times, only while the condition still holds |
| Anything else | Unknown: the statement may have landed or may still land | `StorageError`, never repeated |

* The storage declares `settled_writes=False`. After an unknown write of the storage, the registry or the guard it looks for itself, and keeps its guard if the write may still land. An operator then follows section 7 of [snapshot_publisher.md](snapshot_publisher.md).
* A registry write that lands late can only take effect if its revision is still current, so it never overwrites a newer decision.
* The guard resolves a lost answer by reading. If an acquisition lands after its failure was reported, the guard stays owned until an operator releases it. That failure is `UnsettledWrite` too, although nobody owns the guard at that moment.
* Every statement is conditional, so a lost one can still land only while its condition holds. The adapter checks exactly that, once per question and without sending the statement again:

| Lost statement | It is settled when |
| --- | --- |
| New file or first pointer | Its own version was seen. Another object under the key proves nothing, because it can be deleted again |
| Replaced or deleted pointer or file | The stored version is no longer the expected one. Versions never recur |
| New registry record | A record with this ID exists. Records are never deleted |
| Changed registry record | The revision has moved on |
| Guard taken or released | The generation or the owner has changed |

* A table that cannot be read settles nothing.
* A revocation or enforcement that goes on after a failed reconciliation can reach the same file again. A delete without a known outcome is then not sent a second time. The takedown stays pending until an operator has released the guard.
* Every adapter also counts in `open_writes` how many of its writes ever raised without a known outcome. The nightly job reads that count after a failed publication and is stricter than the publisher: it calls the night unsettled even when the write was seen to have landed. See section 5 of [orchestration.md](orchestration.md).
* Error messages name the table and the Delta condition only. The driver's own message, and PySpark's log entry for a failed statement, can quote parameters and are suppressed. PySpark's two query-context loggers belong to the whole process: they stay silent while any thread runs a statement of these adapters, and get their original state back when the last one ends.

## Conflict classification

A failed write counts as a conflict in two cases only:

1. `getCondition()` returns one of the 39 names in `delta_adapters.CONFLICTS`. The comparison is exact.
2. `getCondition()` returns nothing, and the exception is one of four classes of the `delta` package: `ConcurrentWriteException`, `ConcurrentAppendException`, `ConcurrentDeleteReadException`, `ConcurrentDeleteDeleteException`. Metadata, protocol and transaction conflicts and their common base class stay unknown.

An exception that has a name is judged by the name alone. Message text never decides anything.

**Why the second case exists.** Databricks Connect 17.3.18 builds these classes from the message alone and drops the condition name. Campaign `c5228f22…` stopped at its first race for this reason: Delta had refused the statement with a listed name, but `getCondition()` returned nothing. The adapter reported an unknown outcome, which was safe. The four classes stand for the same refusals as the names.

The names are the complete list of the Databricks documentation for [append](https://docs.databricks.com/aws/en/error-messages/delta-concurrent-append-error-class), [delete-read](https://docs.databricks.com/aws/en/error-messages/delta-concurrent-delete-read-error-class) and [delete-delete](https://docs.databricks.com/aws/en/error-messages/delta-concurrent-delete-delete-error-class) conflicts, read on 1 January 2027: 11, 12 and 12 names with a suffix, the three names without one, and the write conflict of the open-source catalogue.

| Name | Where it was seen |
| --- | --- |
| `DELTA_CONCURRENT_APPEND.ROW_LEVEL_CHANGES` | **Databricks.** Phase 8: 8 of the 15 lost races, returned by `getCondition()` in notebooks. Phase 9 campaigns: the local client does not offer it in `getCondition()`, but quotes it in the message and the query history shows it |
| `DELTA_CONCURRENT_DELETE_READ.ROW_LEVEL_CHANGES` | **Databricks.** Phase 9: one race of a delete against a replace in each complete race campaign, quoted in the message |
| `DELTA_CONCURRENT_APPEND.WITHOUT_HINT` | Open-source Delta 4.1, local: inserts and updates |
| `DELTA_CONCURRENT_DELETE_READ.WITHOUT_HINT` | Open-source Delta 4.1, local: delete against replace |
| `DELTA_CONCURRENT_APPEND`, `DELTA_CONCURRENT_DELETE_READ`, `DELTA_CONCURRENT_DELETE_DELETE`, `DELTA_CONCURRENT_WRITE` | Not seen. In the error catalogue of open-source Delta |
| The other names with `.WITHOUT_HINT` or `.WITH_PARTITION_HINT` | Not seen. In both catalogues |
| All other names with a suffix | Not seen. In the Databricks documentation only |

The other 7 losers of Phase 8 got no exception: their statement ran and found its condition no longer true.

`DELTA_CONCURRENT_TRANSACTION` is in the catalogue but not in the list: it belongs to streaming writes. It and every unlisted name count as unknown.

**Native behaviour and the local wrapper differ.** The local races do not show how the adapter behaves with an unmodified local session:

| Environment | What the adapter receives | Result for the loser |
| --- | --- | --- |
| Databricks notebooks, Phase 8 | An exception with a name in `getCondition()` | Recognised by the Phase 8 probes with the same method |
| Local Databricks Connect 17.3.18 | One of the four classes, without a name | Recognised by the class. 18 of 18 real races had one winner and the matching refusal |
| Nightly job on Databricks | Still not known which of the two: the races ran from a local client | Both are recognised |
| Local classic PySpark, unmodified | `Py4JJavaError` without `getCondition()` | **Unknown outcome**, `StorageError`; for the guard `PublisherBusy`, because the winner is visible. Still one winner in every race |
| Local classic PySpark, with the test wrapper | The wrapper reads the name from the Java exception and offers it through `getCondition()` | The matching refusal |

The wrapper exists only in the local check scripts, not in the package. The adapters are meant for Databricks and do not translate Java exceptions.

## Use

```python
from data_platform.publishing.delta_adapters import open_delta_control
control = open_delta_control(spark)   # refuses missing or not Serializable tables
publisher = SnapshotPublisher(
    gold=SparkGoldSnapshotSource(), authority=SparkPermissionAuthority(),
    storage=control.storage, registry=control.registry, guard=control.guard,
    source_policy=SYNTHETIC_SOURCE_POLICY, channel=Channel.TEST, ttl=SNAPSHOT_TTL)
```

The adapters refuse anything outside `joblens.test`. The other safety switches stop a publication or a rollback through the publisher's gate, but never a revocation.

## Reading the state

Monitoring may read, never write:

| Question | Query |
| --- | --- |
| What is live | `metadata_publication_registry` where `status = 'PUBLISHED'`, and the row `data/current.json` |
| When does it expire | `expires_at` of that record |
| Is a publisher active or was one interrupted | `owner IS NOT NULL` in `metadata_publisher_guard` |
| Is a takedown or purge unfinished | `withdrawal` in `record_json`. This storage has no edge caches, so a purge always stays pending |

## Runtime validation

All eight points were checked by campaign `f14dc7bf6eda4362a33da93be524b424`, see [phase_9_closure.md](phase_9_closure.md). What is still open is marked. Points 1 to 6, and the rollback and revocation of point 7, ran through a local Databricks Connect session:

1. Setup script 19 applies: three `Serializable` tables, five constraints, one guard row.
   The object-key constraint must accept `data/current.json` and `data/v/<id>/jobs.json` and reject both with a line break at the end: `\n`, `\r`, `\r\n`, U+0085, U+2028, U+2029. Under Java's rules, which Spark follows for `RLIKE`, `$` alone accepts all six. The added `LIKE '%.json'` closes that. Local Spark, local Delta and serverless compute on Databricks confirm it. The rule assumes the default collation of `object_key`, `UTF8_BINARY`.
2. Every statement of the three adapters works through Spark Connect, including named parameters, `BINARY` content and a file of 2,000,000 bytes.
3. Two independent sessions race for a new object, the pointer, a delete against a replace, a registry record, a registry revision and the guard. One winner each.
4. **The conflict names Databricks returns** for each of these races, and that `getCondition()` offers them. An unlisted name must be reported, not added on the spot. None appeared. **The local client offers no name**, see *Conflict classification*.
5. How a lost connection appears, and whether its statement can still land. **Open:** no connection was lost in the test. A statement cancelled on request reported `OPERATION_CANCELED` and did not land.
6. PySpark writes no statement parameters to the log. **Open in part:** checked in the local client. In the task output of a night only two known private texts were searched for.
7. A complete publication, a replacement, a rollback and a revocation from a real Gold run.
8. A failed night leaves the previous snapshot live.

The nightly schedule is active, still in the private test environment only.

## Limits

* **Deleted bytes stay in the table history.** `VACUUM` removes files that are no longer used, after 7 days by default. These tables have deletion vectors, so a `DELETE` only marks the row. The bytes go only after the file was rewritten as well, for example by `OPTIMIZE`. That is acceptable for private synthetic data. A real takedown needs a rule for this.
* Nothing removes superseded or expired snapshots. What is kept and for how long is in [operations.md](operations.md#6-retention).
* This is not public delivery. A public store needs its own adapter or a relay, and a takedown that works without Databricks.

## Tests

```powershell
python -B -W ignore::ResourceWarning -m unittest tests.publishing.test_delta_adapters tests.publishing.test_delta_protocol
```

A SQLite stand-in is built from script 19 and enforces its constraints. The accepted publisher scenarios run again over it, with a failure of every storage and registry call. A second suite ends the connection before and after every statement of a publication, a rollback and a revocation.

Outside the suite, the adapters also ran on open-source Delta 4.1 on one computer: script 19, a complete cycle of publication, rollback and revocation, and six races of two sessions with three rounds each. Every race had one winner. The loser got the matching refusal only through the test wrapper described under *Conflict classification*.
