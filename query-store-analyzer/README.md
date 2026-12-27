# Query Store Analyzer

Read-only incident tool for the moment someone says **"the database is slow."** Point it at an instance and database; it scans live requests and blocking, checks Query Store health, compares a recent window with a baseline, and writes a self-contained HTML report plus a short console summary.

Nothing is applied automatically. Every fix is T-SQL for you to review, including rollback such as `sp_query_store_unforce_plan`.

No dbatools or SqlServer module is required. The script uses `Microsoft.Data.SqlClient` when it is present, otherwise `System.Data.SqlClient`. It runs on Windows PowerShell 5.1 and PowerShell 7+.

## Quick start

```powershell
cd query-store-analyzer

# Windows authentication (typical on a lab box such as sql1)
.\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database StackOverflow2013 -TrustServerCertificate

# SQL authentication
$cred = Get-Credential
.\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database Sales -SqlCredential $cred `
    -RecentHours 1 -BaselineDays 7 -Top 15 `
    -OutputPath .\slow.html -JsonPath .\slow.json
```

Open the HTML file in any browser. It has no CDN links, so it works on an air-gapped lab VM.

The console summary lists Query Store health, blocking, and the top culprits **before** you open the report.

## What it does

1. **Live scan** — `sys.dm_exec_requests`, sessions, waiting tasks, SQL text, cached plans, and memory grants. The analyzer's own session (`@@SPID`) and system background sessions are excluded.
2. **Blocking chains** — lead blocker, victim count, wait types, blocked duration, and SQL text. Sleeping lead blockers (open transactions) are included.
3. **Query Store health** — `sys.database_query_store_options` is read first. `OFF`, `READ_ONLY` (for example max storage reached), `ERROR`, or "no baseline yet" are explained in plain English, with the T-SQL to enable or unblock Query Store. The live / blocking report is still produced.
4. **Recent vs baseline** — runtime stats, plans, query text, and (SQL Server 2017+) wait stats. SQL Server 2016 is supported; wait-shift diagnosis is skipped there.
5. **Culprit ranking** — lead blockers and **Live + Regressed** queries first, then recent regressions, then high-impact active queries. Recent Query Store regressions are included even if the statement is not mid-flight at the exact second the script runs.

## Diagnoses

| Diagnosis | What it means | Typical fix (review first) |
| --- | --- | --- |
| Plan regression / plan flip | Recent `plan_id` is slower than the baseline `plan_id` | `sp_query_store_force_plan` on the faster baseline plan, rollback with `sp_query_store_unforce_plan` |
| Parameter sniffing / high variance | Same `plan_id`, huge min vs max duration or high stdev | `OPTION (RECOMPILE)`, `OPTIMIZE FOR UNKNOWN`, or force a *known-good* plan |
| Data growth / stale statistics | Same plan, logical reads or rowcount climbed | Targeted `UPDATE STATISTICS` on tables named in the plan XML |
| Wait-profile shift | CPU, Buffer IO, Lock, Memory, Parallelism, or Log IO share moved | Match the new wait to blocking, I/O, grants, or log flush |
| Frequency spike | Call rate jumped; each execution may or may not be slower | Separate "the app called it 15× more often" from "each call got slower" |
| Aborted / timed-out executions | Elevated Query Store `Aborted` / `Exception` counts | Correlate with client timeouts |
| Plan XML red flags | Missing indexes, implicit conversions, tempdb spills, lookups, scans, forced-plan failures | Ready-to-review `CREATE INDEX` DDL and `UPDATE STATISTICS` |

## Parameters

| Parameter | Default | Meaning |
| --- | --- | --- |
| `-SqlInstance` | *(required)* | Instance name, optionally `host\instance,port` |
| `-Database` | *(required)* | Database to analyse |
| `-RecentHours` | `2` | Recent window. Fractional values are allowed (`0.05`) for lab demos |
| `-BaselineDays` | `7` | Baseline window ending when the recent window starts |
| `-Top` | `10` | Maximum culprit cards |
| `-OutputPath` | timestamped HTML in the current directory | Report path |
| `-JsonPath` | *(none)* | Optional JSON dump of the analysis |
| `-SqlCredential` | *(Windows auth)* | SQL authentication credential |
| `-TrustServerCertificate` | off | Use with self-signed certificates |
| `-CommandTimeout` | `60` | Seconds per command; `0` = unlimited |
| `-FunctionsOnly` | off | Load functions without connecting (Pester) |

## Permissions

Read-only rights are enough:

- `VIEW SERVER STATE` (live DMVs)
- `VIEW DATABASE STATE` on the target database (Query Store views)

The script never runs `ALTER`, `UPDATE STATISTICS`, `CREATE INDEX`, or plan forcing.

## Lab demo (`sql1`)

`demo/Invoke-QueryStoreLabDemo.ps1` is **optional** and **writes** to a test database. Do not run it on production.

It verifies Query Store, creates a skewed table and `dbo.usp_QsAnalyzerSniffDemo`, runs a fast baseline (`@Bucket = 1`), waits so that baseline can fall outside a short recent window, then runs the slow sniffed shape (`@Bucket = 2`).

```powershell
.\demo\Invoke-QueryStoreLabDemo.ps1 -SqlInstance sql1 -Database StackOverflow2013 `
    -TrustServerCertificate -EnableQueryStore

.\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database StackOverflow2013 `
    -RecentHours 0.02 -BaselineDays 1 -TrustServerCertificate -OutputPath .\qs-demo.html
```

Clean up afterwards:

```powershell
.\demo\Invoke-QueryStoreLabDemo.ps1 -SqlInstance sql1 -Database StackOverflow2013 -Cleanup
```

## Tests

Pester 5 unit tests live in `tests/`. They do not need SQL Server.

```powershell
Invoke-Pester -Path .\tests\Invoke-QueryStoreAnalyzer.Tests.ps1 -Output Detailed
```

Covered: plan regression, parameter sniffing, volume spike, wait shift, aborted queries, plan XML parsing, Query Store `OFF` / `READ_ONLY` / no-baseline handling, blocking chains, HTML escaping, and HTML generation.

## Notes

- Query Store interval times are UTC. The recent window is "the last N hours of captured intervals," not a guarantee that a 200 ms burst was flushed yet. `EXEC sys.sp_query_store_flush_db;` is a DBA action if you need the latest in-memory stats on disk.
- Plan forcing is a containment tactic. Test it, monitor it, and keep the unforce script.
- Missing-index suggestions come from the optimizer's plan XML. Check existing indexes before creating another one.
