# JobLens Databricks operations from VS Code

Claude Code and Codex can use the same Windows PowerShell terminal and Databricks
CLI OAuth profile. Spark and SQL execution, storage and orchestration stay in
Databricks. Collected results reach the local client. Keep samples small and
exclude row contents, identifiers and raw errors from shared documentation.
The Driver accepted the one-time smoke test. Get fresh approval before
starting compute, executing queries or making changes.
The profile inherits the signed-in user's privileges. It can have write access.

## Verified capabilities on 2026-12-31

One pass with DEFAULT, Python 3.12.10, databricks-connect 17.3.18 and
databricks-sdk 0.180.0 on Free Edition. No compatibility errors occurred.
Client elapsed time was 35.891 s including SDK setup, table discovery (1.485 s)
and session shutdown (0.578 s). These single observations include network time.

| Check | Elapsed | Observed result |
| --- | ---: | --- |
| Create serverless Connect session | 11.844 s | One new remote session |
| `spark.range(10).count()` | 6.734 s | 10, as expected |
| Delta table in `joblens.test` | 6.375 s | Collected two rows with LIMIT 2 |
| Spark SQL DESCRIBE HISTORY on the same table | 4.953 s | Retrieved the latest version, timestamp and operation |
| Lakeflow SDK list, get run and get task output | 1.015 s | Retrieved a completed run, task states and a task error |
| Query History SDK | 0.297 s | Retrieved recent finished queries |

Successful notebook output remains unverified. Query History timestamps alone
cannot attribute individual records to Spark actions.
No SQL warehouse was requested. Warehouse statement execution remains untested.
No table writes, job launches, deployments or schedule changes were made.

## Read-only checks

Run from D:\JobLens. Choose the same interpreter via **Python: Select Interpreter**
if using the editor. The official Databricks extension can reuse DEFAULT.
Keep credentials in CLI secure storage. Never dump the config, environment,
tokens, raw API responses or debug logs. If OAuth expires, have the user sign
in with `databricks auth login --profile DEFAULT` for the existing workspace.

```powershell
$py = "$HOME\.venvs\joblens\Scripts\python.exe"
databricks version
(databricks current-user me -p DEFAULT -o json | ConvertFrom-Json).active
@'
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(profile="DEFAULT")
print(w.current_user.me().active, w.workspace.get_status("/").object_type)
print(w.catalogs.get("joblens").name, w.schemas.get("joblens.gold").name)
print([x.state for x in w.warehouses.list()])
print("Job visible", next(w.jobs.list(limit=1), None) is not None)
h = w.query_history.list(max_results=1, include_metrics=False)
print("Visible query status", [q.status for q in h.res or []])
'@ | & $py -
```

Query History depends on permissions and coverage. An empty result does not
prove inactivity. For an approved table use `w.tables.get(full_name).table_type`
with its three-part name. For pipelines use `w.pipelines.get(pipeline_id).state`.
To rebuild the isolated client environment on another Windows machine use
`uv venv --python 3.12 "$HOME\.venvs\joblens"` then
`uv pip install --python $py databricks-sdk==0.180.0 databricks-connect==17.3.18`.
Keep standalone pyspark and delta-spark out of this environment.

## Lakeflow monitoring and evidence

Use only Driver-approved IDs. Set `$jobId` and `$runId` explicitly.
Inspect task IDs privately before choosing `$taskRunId`.

```powershell
databricks jobs list-runs -p DEFAULT --job-id $jobId --limit 3 -o json |
  ConvertFrom-Json | ForEach-Object { $_ } |
  Select-Object run_id,@{Name='result';Expression={$_.state.result_state}}
$run = databricks jobs get-run $runId -p DEFAULT -o json | ConvertFrom-Json
$run.tasks | Select-Object task_key,run_id,@{Name='result';Expression={$_.state.result_state}}
$out = databricks jobs get-run-output $taskRunId -p DEFAULT -o json | ConvertFrom-Json
[pscustomobject]@{
  observedUtc = [DateTime]::UtcNow.ToString('o')
  result = $out.metadata.state.result_state
  hasError = [bool]$out.error
  hasNotebookResult = $null -ne $out.notebook_output.result
} | ConvertTo-Json
```

Use the child task run ID for multi-task output. Review `$out.error`,
`$out.error_trace` and `$out.notebook_output.result` privately if authorized.
Output can be truncated. Capture only reviewed fields and sanitized errors in
the approved evidence location. Keep existing evidence intact.

## Asset Bundle validation

The repository root `D:\JobLens` contains `databricks.yml`. It includes
`resources/*.job.yml` and defines a single target, `test`, with triggers paused
by default. When authorized, validate the existing bundle from the repository
root. Validation can create local cache files. Leave private overrides untouched.

```powershell
Set-Location -LiteralPath 'D:\JobLens' -ErrorAction Stop
databricks bundle validate --strict -t test -p DEFAULT
```

Do not initialize another bundle, deploy, launch, retry, cancel, or enable schedules
under this review. A successful validation says nothing about runtime success.

## Compute examples for later approval

Free Edition has serverless quotas. Even reads may consume compute. Use one
path per check. In a fresh Python process initialize `w` as above. For SQL,
use an approved running warehouse ID. Recheck state because SQL can auto-start
a stopped warehouse. Poll the same statement ID if pending.

```python
from databricks.sdk.service.sql import State
if w.warehouses.get(warehouse_id).state != State.RUNNING:
    raise RuntimeError("Warehouse is not running")
s = w.statement_execution.execute_statement(
    warehouse_id=warehouse_id, statement="SELECT 1", wait_timeout="10s")
print(s.status.state)
# s = w.statement_execution.get_statement(s.statement_id)
```

For remote Spark use Databricks Connect only. Close the session you create.
If unavailable, use authorized SQL or stop. Never fall back to local Spark.

```python
from databricks.connect import DatabricksSession
spark = DatabricksSession.builder.profile("DEFAULT").serverless().create()
try:
    count = spark.range(10).count()
    if count != 10:
        raise RuntimeError(f"Unexpected remote count {count}")
    table = "joblens.test.silver_job_postings"
    print(len(spark.table(table).limit(2).collect()))
    history = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select(
        "version", "timestamp", "operation").collect()
    print("History available", bool(history))
finally:
    spark.stop()
```
