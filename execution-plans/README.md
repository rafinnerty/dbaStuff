# SQL Plan Insights (PowerShell)

A PowerShell script that transforms raw SQL Server execution plan XML into performance insights.

`outputScorecard.txt` in this folder is a **v9 sample** of console output. Use `executionPlanReport_v10.ps1` for current analysis. Archived script versions live in [`archive/`](archive/).

## Why this exists

As a DBA/developer, you save an execution plan and see a "Missing Index" suggestion. You come back later, and it's gone. You see a slow operator but can't easily tell why SQL Server chose it. This script solves that by providing consistent, detailed, and prioritized analysis of any execution plan XML file.

## What it does

This script parses SQL Server ShowPlan XML and automatically surfaces:

- **Hidden missing indexes**: Index suggestions embedded in the XML, even when SSMS doesn't show the green bang.
- **Cardinality mismatches**: Where estimated rows vs. actual rows are wildly different. Nested Loops inner-side operators compare per-execution actuals with `EstimateRows`.
- **Parameter sensitivity**: Any compiled vs. runtime parameter difference, including strings and dates.
- **SARGability issues**: Implicit conversions, functions on columns, and leading-wildcard `LIKE` (including `LIKE @param` when the runtime value starts with `%`).
- **Operational red flags**: Spills to tempdb, parallelism skew, expensive key/RID lookups, large sorts, execution mode, and adaptive-join runtime type.

## Quick start

### 1. Get the script

```powershell
git clone https://github.com/rafinnerty/dbaStuff.git
cd dbaStuff
```

Or download the script:

```powershell
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/rafinnerty/dbaStuff/main/execution-plans/executionPlanReport_v10.ps1" -OutFile "executionPlanReport_v10.ps1"
```

### 2. Run your first analysis

```powershell
# Source the function into your session
. .\executionPlanReport_v10.ps1

# Analyze a saved execution plan
Get-SqlPlanInsights -Path "C:\temp\slow_query.sqlplan"
```

**Pro tip:** In SSMS, after running a query with "Include Actual Execution Plan" (Ctrl+M), right-click the plan and select "Show Execution Plan XML...". Save that XML file and feed it to this script.

## Detailed usage

### Basic analysis

```powershell
Get-SqlPlanInsights -Path ".\Execution plan.xml"
```

### Deep dive analysis

```powershell
# Get more operator details and check for index coverage
Get-SqlPlanInsights -Path ".\plan.xml" -TopOperators 25 -InspectDatabase -ServerInstance ".\SQL2019" -Database "AdventureWorks"
```

### Output control

```powershell
# Write the sqlplan-insights JSON bundle to the exact path (open in plan_visualizer_v4.html)
Get-SqlPlanInsights -Path ".\plan.xml" -OutFile ".\plan.json"

# Optional: stamp the filename so successive runs do not overwrite
Get-SqlPlanInsights -Path ".\plan.xml" -OutFile ".\plan.json" -TimestampOutFile
```

## Sample output walkthrough

The script generates a structured console report. Here's what you'll see:

```
=== SQL Plan Insights ===
File: C:\plans\query.sqlplan
DOP: 4
Memory grant KB: Requested=102,400 Granted=102,400 Used=12,288 MaxUsed=24,576
```

**Key sections in the full output:**

1. Plan overview: Degree of Parallelism (DOP), memory grant efficiency
2. Top expensive operators: the "hot spots" in the plan
3. Cardinality issues: sorted by severity, with likely root causes
4. Missing index suggestions: with ready-to-use CREATE INDEX statements
5. DBA heuristics: join warnings, spill detection, parallelism skew, execution mode
6. Actionable suggestions: a prioritized to-do list

## Full parameter reference

- **-Path** (string): Path to the .sqlplan or .xml file. Required.
- **-TopOperators** (int): Number of costly operators to display. Default: 15
- **-CEMismatchRatio** (double): Threshold to flag cardinality mismatches. Default: 10
- **-CEMinRows** (double): Minimum row count before a CE mismatch is flagged. Default: 10
- **-LookupCallsThreshold** (double): Lookup call volume that triggers a high-volume lookup warning. Default: 10000
- **-InspectDatabase** (switch): Connect to the source DB to check existing indexes and stats.
- **-ServerInstance** (string): Server name. Required with `-InspectDatabase`. When supplied together with `-Database`, the script also opens a read-only Query Store telemetry connection.
- **-Database** (string): Database name. Required with `-InspectDatabase`. Also required with `-ServerInstance` before Query Store is queried.
- **-SqlCredential** (pscredential): SQL authentication credential passed through to dbatools.
- **-Statement** (string): Analyse a specific statement key (for example `"1.1"`) instead of the auto-chosen statement.
- **-OutFile** (string): Write a `sqlplan-insights` JSON bundle to this exact path.
- **-TimestampOutFile** (switch): When used with `-OutFile`, append `yyyyMMdd_HHmmss` to the filename.
- **-ShowAllHeuristicMatches** (switch): List every matching operator for heuristic sections instead of grouped findings.

## Query Store and connections

Offline parsing (`-Path` only) never connects.

A Query Store lookup runs only when **both** `-ServerInstance` and `-Database` are supplied and the chosen statement has QueryHash / QueryPlanHash values. That connection is independent of `-InspectDatabase`. `-InspectDatabase` opens a second connection for live index, statistics, and missing-index coverage checks.

Query Store metrics are aggregated across runtime-stats intervals and limited to `execution_type = 0` (regular executions). If a cheaper historical plan is found, the generated `sp_query_store_force_plan` script is a candidate to **test and monitor**, not an instruction to force immediately.

## Companion scripts

### Invoke-SqlPerformanceTriage.ps1

Live triage wrapper: `sp_whoisactive` for current sessions, Query Store for the last hour, then `Get-SqlPlanInsights` on each captured plan.

```powershell
.\Invoke-SqlPerformanceTriage.ps1 -SqlInstance "PROD-SQL-01" -Database "StackOverflow" -MinDurationSeconds 10
.\Invoke-SqlPerformanceTriage.ps1 -SqlInstance "PROD-SQL-01" -Database "StackOverflow" -TrustServerCertificate
```

Requires dbatools and `sp_whoisactive`. `-InsightsScriptPath` defaults to `executionPlanReport_v10.ps1` next to the triage script. `-Database` is passed to `sp_whoisactive` as `@filter_database`.

### BeastQuery.sql

A StackOverflow2013 stored procedure that deliberately exercises CE mismatches, spills, lookups, merge joins, SARGability, parameter sniffing (`@Loc = N'%united%'`), and hint detection. See the comments in the file for the execution protocol and expected v10 scorecard.

## FAQ

**Q: Does this work with both estimated and actual execution plans?**  
A: Yes. It works with any valid SQL Server ShowPlan XML. For the richest insights (actual rows, runtime parameters), use an actual execution plan. Estimated plans skip cardinality-mismatch claims that need runtime rows.

**Q: Does the script connect to or modify my database?**  
A: It never modifies the database. It connects only when you supply `-ServerInstance` and `-Database` (Query Store telemetry) and/or `-InspectDatabase` (index/stats inspection).

**Q: I see duplicate missing index suggestions. Why?**  
A: The plan XML can contain duplicate entries. The script shows them and also merges/deduplicates for the final CREATE INDEX examples. Suggested names are deterministic (table + key columns + hash).

**Q: The script mentions "SARGability." What does that mean?**  
A: Search ARGument-able. A predicate is sargable if SQL Server can use an index seek for it. Functions like CONVERT, UPPER, or `WHERE Column LIKE '%value'` often break sargability.

**Q: How do I know which cardinality mismatches to fix first?**  
A: The script calculates a Severity score from the CE mismatch ratio, CPU-volume weight (`RowsRead`), and a waste multiplier. Focus on high-severity issues near the top of the cardinality list. For Nested Loops inner sides, compare `ActPerExec` with `EstRows`.

## How it works

The script uses PowerShell XML to navigate the ShowPlan schema. Key functions:

- Select-Nodes: Queries the XML with namespace handling
- Get-RunTimeSum: Aggregates runtime counters across parallel threads
- Get-NonSargableFlags: Detection of anti-patterns in predicates

## License

Distributed under the MIT License. See [LICENSE](../LICENSE) for more information.

## Acknowledgments and inspiration

- Brent Ozar and team for pioneering sp_BlitzCache and making plan analysis accessible
- Erik Darling for deep dives into cardinality estimation and SARGability
- The SQL Server community for sharing knowledge freely
