# Bronze and Silver quality evidence

## Interruption and replay (C-1b)

Each suite collects results until all checks return, then writes them with one
MERGE. An interrupted suite may leave no partial DQ rows, even for checks that
finished. An interruption before the MERGE leaves existing evidence unchanged.
Recovery reruns the suite using the original run ID and quality result keys.
A direct check still writes immediately.

## MERGE source lifetime (C-1a)

Each write registers a unique session-local view without replacing any existing
view. Only a successful registration schedules a drop, on both MERGE success
and failure. If the catalog refuses cleanup, the view can remain in the session.
A retry uses a fresh name and can replay an already committed MERGE.

## Statement counts per complete suite

These counts cover evidence writes only. They exclude check reads and count
explicit Spark SQL calls separately from view APIs.

| Layer | Before batching, SQL | Batched SQL at 9beaac0 | C-1a SQL | C-1a view creates | C-1a catalog drops |
| --- | ---: | ---: | ---: | ---: | ---: |
| Bronze (8 checks) | 16 | 2 | 2 | 1 | 1 |
| Silver (14 checks) | 28 | 2 | 2 | 1 | 1 |

Each batch submits one UNION ALL projection and one MERGE. Cleanup adds zero
explicit SQL statements and one catalog.dropTempView call. Including view
registration and cleanup, each batch uses four API calls, up from three at
9beaac0. These are local call counts, not server query-history measurements.
