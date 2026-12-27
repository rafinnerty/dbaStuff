# dbaStuff

A small toolbox of production-minded SQL Server utilities I've built and used as a DBA / Database Reliability Engineer. The headline pieces are an **execution-plan analysis engine** (PowerShell) and a **self-contained HTML plan visualiser** that work together as a two-stage tuning workflow — but everything here is designed to be picked up and run on its own.

Two principles run through all of it:

- **Nothing leaves your machine.** The visualiser is a single HTML file with no network calls — your execution plans (which can leak schema, object names and literal parameter values) are never uploaded anywhere. The PowerShell tools only ever talk to the instances you point them at.
- **Read before you run.** The scripts that change things default to *script-only / dry-run*. You get reviewable T-SQL out; nothing touches the database until you explicitly ask it to. The diagnostic tools (estate checker, plan analyzer) are read-only and never change anything at all.

> **Licence:** MIT — see [`LICENSE`](LICENSE).

---

## Contents

| Folder | Tool | What it does |
| --- | --- | --- |
| [`plan-visualizer`](plan-visualizer) | [`plan_visualizer_v4.html`](plan-visualizer/plan_visualizer_v4.html) | Single-file, offline execution-plan viewer. Drag in a `.sqlplan` or a JSON bundle from the analyzer and get an interactive diagram, operator grid, Est vs Actual comparison, and a tuning-insights panel. See [`plan-visualizer/README.md`](plan-visualizer/README.md). |
| [`execution-plans`](execution-plans) | `executionPlanReport_v10.ps1` (`Get-SqlPlanInsights`) | Parses ShowPlan XML like an automated tuning consultant — CE mismatches, TempDB spills, SARGability violations, implicit conversions, parameter-sniffing risk — and can augment it with live Query Store / index telemetry. |
| [`execution-plans`](execution-plans) | `Invoke-SqlPerformanceTriage.ps1` | Live triage: `sp_whoisactive` + Query Store + `Get-SqlPlanInsights` on captured plans. |
| [`query-store-analyzer`](query-store-analyzer) | `Invoke-QueryStoreAnalyzer.ps1` | Read-only "database is slow" analyzer: live requests and blocking, Query Store health, recent vs baseline regressions, and a self-contained HTML report with copy-paste fixes. No dbatools required. |
| [`execution-plans`](execution-plans) | `BeastQuery.sql` | Deliberately pathological StackOverflow2013 procedure used to exercise the analyzer. |
| [`checker`](checker) | `Invoke-SqlEstateAudit.ps1` | Read-only estate auditor: HTML/CSV report, `-InstancesFile`, `-OutputPath`, optional Perfmon and config database. |
| [`checker`](checker) | `Invoke-SqlEstateChecks_v2.ps1` | **(WIP)** Read-only JSON/console health checks across a list of instances — configuration, backups, integrity, Agent jobs. |
| [`move-database-objects`](move-database-objects) | `shrinkDbObjects.ps1` | Relocates tables, heaps and indexes (including LOB data) onto a target filegroup, preserving constraints. Used to reclaim space after a shrink, or to move objects between filegroups safely. |
| [`permissions`](permissions) | `sqlPermissions.ps1` | Exports instance-level role memberships and database-level permissions across a list of instances to a filtered, auto-width Excel workbook, then zips it. |
| [`troubleshooting`](troubleshooting) | `Troubleshooting_Guide.html` | Offline HTML incident runbook for triaging SQL Server under pressure — blocking, deadlocks, tempdb, high CPU, plan regressions, log growth, AG health. |

---

## The headline workflow: analyze → bundle → visualise

The PowerShell analyzer and the HTML visualiser are designed to hand off to each other, so you get both a scriptable, CI-friendly report *and* a rich visual you can hand to a colleague — without ever uploading a plan to a third-party site.

```powershell
# 1. Analyse a saved plan, augment it with live database telemetry,
#    and emit a self-contained JSON bundle.
Get-SqlPlanInsights `
    -Path        ".\Execution plan.sqlplan" `
    -ServerInstance "PROD-SQL-01" `
    -Database    "StackOverflow2013" `
    -InspectDatabase `
    -OutFile     ".\plan.json"
# -OutFile writes that exact path. Add -TimestampOutFile to stamp the filename.
```

```text
2. Open plan_visualizer_v4.html in any browser.
3. Drag plan.json (or any raw .sqlplan) onto the page.
```

The bundle carries the plan XML *plus* the analyzer's findings, live index/statistics inventory, stale-stats candidates and Query Store regressions — so the visualiser's insights panel lights up with everything the engine found, all rendered locally.

---

## Plan Visualizer (`plan_visualizer_v4.html`)

A single, dependency-free HTML file. Open it in any modern browser — no install, no build step, no server. Drag and drop (or open / paste) a raw `.sqlplan` / `SHOWPLAN_XML` document or a `sqlplan-insights/1` JSON bundle produced by `Get-SqlPlanInsights`. Full usage notes, controls, and the archive policy are in [`plan-visualizer/README.md`](plan-visualizer/README.md).

**What you get**

- **Interactive operator diagram** — operators coloured by cost (green → amber → red), arrow thickness proportional to row counts, cardinality-skew warnings flagged inline. Wheel-zoom and drag-to-pan; click any node to inspect costs, cardinality, predicates, spills, and warnings.
- **Operator grid** — every operator with estimated **total** rows (`EstimateRows × EstimateExecutions`), actual rows, execution counts, CPU, elapsed time and reads. Sortable, with per-statement chips.
- **Est vs Actual** — the same estimated-total vs actual-total comparison, ranked by mismatch ratio.
- **Tuning insights panel** — TempDB spills (pages and MB), SARGability and parameter-sniffing signals, merged missing-index suggestions, and (when a JSON bundle is supplied) the analyzer summary plus live statistics, stale-stats candidates, multi-column statistics opportunities and Query Store regressions.

Get a plan out of SSMS with right-click → **Save Execution Plan As…**.

**Everything runs locally — the page never connects to a database and nothing is uploaded.**
---

## Execution Plan Analyzer — `Get-SqlPlanInsights` (`executionPlanReport_v10.ps1`)

An automated query-tuning consultant in a function. It parses ShowPlan XML and surfaces the things that actually matter for tuning: cardinality-estimation mismatches, TempDB spills, non-SARGable predicates, implicit conversions and parameter-sniffing risk.

**Two modes**

1. **Offline file parsing** — analyse a static `.xml` / `.sqlplan` file with no connection.
2. **Telemetry & regression** — connect to the instance to append real-time Query Store metrics, inspect existing indexes / statistics staleness / missing-index coverage, and auto-generate plan-forcing scripts where regressions are found.

**Usage**

```powershell
# Standard offline analysis
Get-SqlPlanInsights -Path ".\Execution plan.xml"

# File analysis + Query Store telemetry + live index/coverage check
Get-SqlPlanInsights -Path ".\Execution plan.xml" `
    -ServerInstance "PROD-SQL-01" -Database "StackOverflow2013" -InspectDatabase

# ...and emit a JSON bundle to open in the Plan Visualizer
Get-SqlPlanInsights -Path ".\Execution plan.xml" `
    -ServerInstance "PROD-SQL-01" -Database "StackOverflow2013" -InspectDatabase `
    -OutFile ".\plan.json"

# Connect with SQL authentication (via dbatools)
$cred = Get-Credential
Get-SqlPlanInsights -Path ".\Execution plan.xml" -ServerInstance "192.168.1.195" -Database "StackOverflow" -SqlCredential $cred

# Tighten CE-mismatch sensitivity
Get-SqlPlanInsights -Path ".\Execution plan.xml" -CEMismatchRatio 5 -CEMinRows 50
```

**Notes**

- Requires the **dbatools** module only when connecting to a database for telemetry/inspection; offline parsing has no dependencies.
- Missing-index suggestions are merged to prevent bloat; parameter-sniffing test scripts (`OPTION (RECOMPILE)`, `OPTIMIZE FOR`) are generated automatically.
- **CE severity scoring** is runtime-evidence-only (revised per feedback from Joe Chang): severity is a function of the CE mismatch ratio, CPU-volume weight (`RowsRead`) and a waste multiplier penalising operators that scan many rows but pass few — the optimizer's page-weighted cost estimate is deliberately *not* used.

---

## Query Store Analyzer (`Invoke-QueryStoreAnalyzer.ps1`)

Read-only first response when a database suddenly feels slow. The script scans currently running queries and blocking, checks whether Query Store is healthy, compares a recent window with a baseline, and writes a self-contained HTML report that explains **why** each culprit got worse — plan flip, parameter sniffing, data growth / stale statistics, wait-profile shift, frequency spike, aborted executions, or plan XML red flags — plus copy-paste T-SQL fixes and rollback. It never applies changes.

```powershell
.\query-store-analyzer\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database StackOverflow2013 -TrustServerCertificate
```

Windows or SQL authentication (`-SqlCredential`). No dbatools / SqlServer module. Works on Windows PowerShell 5.1 and PowerShell 7+. If Query Store is `OFF` or `READ_ONLY`, the live / blocking report is still produced. See [`query-store-analyzer/README.md`](query-store-analyzer/README.md).

---

## SQL Estate Audit — `Invoke-SqlEstateAudit.ps1`

A **read-only** estate auditor that sweeps a list of SQL Server instances in one pass. Point it at instances (directly, from a file, from a Central Management Server, and/or via discovery) and it inspects configuration drift, backup/integrity currency, capacity, Agent jobs, HA/DR, and day-one triage signals — then writes a CSV, an optional remediation T-SQL script, and a single self-contained HTML report you can hand to a colleague, attach to a change review, or keep as a point-in-time baseline.

Default checks only *read*. There is no `-Execute` switch. Optional `-PreferDbatoolsPerfmon` is the exception: it creates a Windows Data Collector Set on the target host, samples it, and removes it.

**Typical checks** *(see the script for the current set)*

- **Instance configuration** — max server memory, MAXDOP, cost threshold for parallelism, tempdb file layout, and surface-area settings.
- **Database settings** — page verify (`CHECKSUM`), auto-shrink, auto-close, compatibility level, owner, Query Store, TDE, orphaned users.
- **Backup currency** — last full / differential / log backup per database, skipping snapshots, restoring/standby copies, and non-preferred AG replicas.
- **Integrity** — most recent successful `DBCC CHECKDB`, suspect pages, error-log I/O and dump signals.
- **Capacity** — disk headroom, file MAXSIZE caps, percent autogrowth, files on the OS drive.
- **Agent & jobs** — failed jobs, missing failure notification, long-running jobs, alerts/operators/mail.
- **HA/DR** — Availability Group sync state and log-shipping `Status`.

Findings are graded High / Medium / Low / Informational / OK so the HTML report leads with what actually needs attention.

```powershell
# From an instances.txt file (one instance per line; # comments allowed)
.\Invoke-SqlEstateAudit.ps1 -InstancesFile .\instances.txt -OutputPath .\out

# Or pass instances inline
.\Invoke-SqlEstateAudit.ps1 -SqlInstance "SQL01","SQL02\PROD" -OutputPath .\out

# Optional: SQL auth, self-signed certificates, CMS, Perfmon
.\Invoke-SqlEstateAudit.ps1 -InstancesFile .\instances.txt -OutputPath .\out -TrustServerCertificate -RunPerfmon -PerfmonMode Quick
```

Requires **dbatools**, PowerShell 5.1+, and read access (typically `VIEW SERVER STATE` plus database-level read) on each instance. Thresholds and check enablement can optionally come from a small configuration database (`-ConfigSqlInstance` / `-ConfigDatabase`). Earlier HTML/console versions are kept in [`checker/archive`](checker/archive) for reference only.

---

## SQL Estate Checks — `Invoke-SqlEstateChecks_v2.ps1`  *(work in progress)*

A lighter **read-only** checker that runs daily health, configuration, and security checks and emits coloured console output plus optional JSON (`-OutputJsonPath`) for a companion visualizer. Estate topology (volume hosts, uptime hosts, log-shipping pairs, thresholds, email) lives in an optional JSON config file.

It only ever *reads*. Check failures (timeouts, permissions) are recorded as Critical results rather than looking healthy.

```powershell
# Instances as an array, including host,port pairs
.\Invoke-SqlEstateChecks_v2.ps1 -Instances "SQL01","SQL02\PROD,1433" -OutputJsonPath .\results.json

# With estate config (volumes, hosts, log shipping, email)
.\Invoke-SqlEstateChecks_v2.ps1 -Instances "SQL-PRD1" -ConfigPath .\estate-config.json -OutputJsonPath .\results.json
```

Requires **dbatools**. `Update-DbaBuildReference` is opt-in (`-UpdateBuildReference`) so offline runs do not hit the internet on every invocation. Earlier console versions are kept in [`checker/archive`](checker/archive).

---

## Move Database Objects (`shrinkDbObjects.ps1`)

Shrinks rowstore tables, heaps and indexes in a single database by relocating them onto a target filegroup — **including LOB / BLOB (`TEXTIMAGE` / `LOB_DATA`) data** — while preserving PK / UNIQUE / FK / CHECK / DEFAULT constraints. The classic use case is reclaiming space after the file-level fragmentation a `DBCC SHRINKFILE` leaves behind, by genuinely rewriting allocation units onto a clean filegroup. Full usage, pre-flight checks, LOB recovery, and Pester tests are in [`move-database-objects/README.md`](move-database-objects/README.md).

For each object it generates the correct DDL:

- **Clustered tables** → `CREATE ... CLUSTERED INDEX ... WITH (DROP_EXISTING = ON) ON [TargetFG]` (constraints preserved in place).
- **Clustered tables with LOB** → the partition-scheme technique (credit: Alex Yumashev / Jitbit) to rewrite *every* allocation unit, LOB included, then de-partition.
- **Heaps** → temporary clustered index on the target FG, then `DROP ... WITH (MOVE TO [TargetFG])`.
- **Nonclustered indexes** → recreated on the target FG, reproducing filtered predicates, included columns, uniqueness and key sort direction.

`SORT_IN_TEMPDB = ON` throughout; compression configurable; `ONLINE` optional (Enterprise / Developer). Index rebuilds preserve `FILLFACTOR`, `PAD_INDEX`, `IGNORE_DUP_KEY`, lock options, and `STATISTICS_NORECOMPUTE`. Disabled indexes are skipped so `DROP_EXISTING` does not silently re-enable them.

**By design the default is script-only.** Nothing runs until you pass `-Execute`. Review the T-SQL, take a backup, and run in a maintenance window with adequate free space and log headroom.

```powershell
# Dry run — generate a reviewable script, change nothing
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -OutputScriptPath .\move_sales.sql

# Classify and size every object, emit no DDL
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -ReportOnly -ReportCsvPath .\report.csv

# Execute, forcing PAGE compression, online
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -Compression Page -Online -Execute

# Resume a partial run; target specific tables, largest first
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -SkipAlreadyOnTarget `
    -IncludeTable 'dbo.Orders','dbo.OrderLines' -OrderBy SizeDesc -Execute

# Online rebuilds that wait with a low-priority lock (SQL Server 2014+)
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -Online -LowPriorityAbortAfterMinutes 5 `
    -LowPriorityAbortAfterWait SELF -Execute

# Long window: log to disk; continue after a failed object
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -Execute -ContinueOnError -LogPath .\shrink_sales.log
```

Optional targeting and operational switches:

- `-IncludeTable` / `-ExcludeTable` — `schema.table` include and exclude lists.
- `-OrderBy Name|SizeAsc|SizeDesc` — processing order (`Name` is the default).
- `-SkipAlreadyOnTarget` — skip objects already on the target filegroup when compression already matches (always true with `-Compression AsIs`).
- `-LowPriorityAbortAfterMinutes` / `-LowPriorityAbortAfterWait` — `WAIT_AT_LOW_PRIORITY` for `-Online` operations (`NONE`, `SELF`, or `BLOCKERS`).
- `-LogPath` — timestamped log file for long maintenance windows (screen output is unchanged).
- `-ContinueOnError` — on `-Execute`, keep going after a failed object (fail-fast is the default). A structured summary is always printed.

Pre-flight checks warn (or fail fast) before DDL is emitted: `-Online` is rejected on editions that cannot run online index rebuilds; target-filegroup free space is compared with the largest object; Always On, replication, CDC, and Change Tracking are detected; leftover `ZZ_MoveFG_*` partition objects from a failed LOB move get recovery T-SQL. Replicated heaps and replicated LOB partition-scheme moves are skipped. LOB `DROP`/`CREATE` partition batches are split, and `datetimeoffset` boundaries use `'20000101 00:00:00 +00:00'`.

Columnstore indexes are relocated only with `-IncludeColumnstore`. Partitioned, XML / spatial / full-text / indexed views / in-memory / FILESTREAM structures, and disabled indexes, are skipped with a warning by design — they need bespoke handling. Prefers **dbatools**, falls back to the **SqlServer** module, then raw `SqlClient`. `-StatementTimeout 0` is unlimited.

```powershell
Invoke-Pester -Path .\move-database-objects\tests\shrinkDbObjects.Tests.ps1 -Output Detailed
```


---

## Permissions Export (`sqlPermissions.ps1`)

Given a list of SQL Server instances, produces a single Excel workbook with:

1. An **All Instance Perms** worksheet — every instance-level role membership.
2. An **All DBs Perms** worksheet — every database-level permission.

The workbook is auto-width with filters on every column, then zipped (the unzipped copy is removed). Handy for access reviews, audits and handover documentation.

```powershell
# From an instances.txt file (one instance per line; # comments allowed)
.\sqlPermissions.ps1 -InstancesFile .\instances.txt -OutputDir .\out

# Or pass instances inline
.\sqlPermissions.ps1 -Instances "SQL01","SQL02\PROD" -OutputDir .\out
```

Noise-reduction switches let you include/exclude policy logins, blank logins and `NT*` service principals. Requires **dbatools** and **ImportExcel**, plus sysadmin on each instance. (The permission-enumeration T-SQL is adapted from a well-known [DBA StackExchange answer](https://dba.stackexchange.com/questions/36618/list-all-permissions-for-a-given-role).)


---

## Troubleshooting Guide (`Troubleshooting_Guide.html`)

A single, offline HTML runbook for triaging a SQL Server incident while it's happening — the structured first-response reference you'd want open during a major incident, rather than half-remembering which DMV to hit at 2 a.m. Open it in any browser: no install, no build step, no network calls.

**Covers** *(see the guide for the current set)*

- **Blocking & lock waits** — finding the head blocker, walking the blocking chain, and seeing what's holding what.
- **Deadlocks** — pulling and reading the deadlock graph, and the usual resolution paths.
- **tempdb contention** — allocation (PFS / GAM / SGAM) and metadata contention, spills, version-store growth.
- **High CPU** — separating a plan problem from a workload problem, and the queries to confirm which.
- **Plan regressions** — spotting a regressed plan and the Query Store route to forcing a known-good one.
- **Runaway log growth** — what's holding `log_reuse_wait_desc`, and how to recover headroom safely.
- **Availability Groups** — synchronisation state, redo queue and failover health.

Each section pairs a short "what you're looking at" with the diagnostic queries to run and a decision path through the fix.

---

## Requirements

- **PowerShell** 5.1+ (the scripts are Windows PowerShell / PowerShell 7 compatible).
- **[dbatools](https://dbatools.io/)** — used by the plan analyzer (when connecting), the estate checker, the move-objects script and the permissions export. The Query Store analyzer does **not** need dbatools.
- **[ImportExcel](https://github.com/dfinke/ImportExcel)** — used by the permissions export.
- A modern browser for the Plan Visualizer and the Troubleshooting Guide. No other dependencies — each is one self-contained HTML file.

```powershell
Install-Module dbatools, ImportExcel -Scope CurrentUser
```

---

## Acknowledgements

- **LOB-move technique** — Alex Yumashev / Jitbit, *"Moving SQL table text/image to a new filegroup."*
- **CE severity model** — refined following feedback from Joe Chang.
- **Permissions T-SQL** — adapted from DBA StackExchange.
- **SSMS hides missing indexes** — Brent Ozar.

---

## Licence

MIT. See [`LICENSE`](LICENSE).
