# Move database objects (`shrinkDbObjects.ps1`)

Relocates tables, heaps, and indexes in a single database onto a target filegroup — **including LOB / BLOB (`TEXTIMAGE` / `LOB_DATA`) data** — while preserving PK / UNIQUE / FK / CHECK / DEFAULT constraints. Typical use: reclaim space after `DBCC SHRINKFILE` left the source filegroup fragmented, by rewriting allocation units onto a clean filegroup.

Compatible with **Windows PowerShell 5.1** and **PowerShell 7+**. The script is standalone: it prefers **dbatools**, then the **SqlServer** module, then raw `SqlClient`. No extra modules are required to generate or execute the T-SQL.

**By design the default is script-only.** Nothing runs until you pass `-Execute`. Review the T-SQL, take a backup, and run in a maintenance window with free space of at least the largest object plus log headroom.

## Usage

```powershell
# Dry run — generate a reviewable script, change nothing
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -OutputScriptPath .\move_sales.sql

# Classify and size every object, emit no DDL
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -ReportOnly -ReportCsvPath .\report.csv

# Execute, forcing PAGE compression, online (Enterprise / Developer / Azure SQL)
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -Compression Page -Online -Execute

# Resume a partial run; target specific tables, largest first
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -SkipAlreadyOnTarget `
    -IncludeTable 'dbo.Orders','dbo.OrderLines' -OrderBy SizeDesc -Execute

# Long window: write a log file; keep going after a failed object
.\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
    -TargetFileGroup DATA_FG2 -Execute -ContinueOnError `
    -LogPath .\shrink_sales.log
```

## Parameters

Existing operational switches are unchanged:

| Switch | Purpose |
| --- | --- |
| `-Compression AsIs\|Page\|Row\|None` | Keep current compression (default) or force a setting. |
| `-Online` | Emit `ONLINE = ON`. Fails fast if the instance edition cannot run online index operations. |
| `-ReportOnly` | Classify and size every object; emit no DDL. |
| `-Execute` | Apply the generated DDL. Omit for a dry run. |
| `-WhatIf` / `-Confirm` | Standard `ShouldProcess` behaviour (`ConfirmImpact = High`). |
| `-SkipAlreadyOnTarget` | Skip objects already on the target filegroup when compression already matches. |
| `-IncludeColumnstore` | Also relocate clustered / nonclustered columnstore indexes. |
| `-IncludeTable` / `-ExcludeTable` | `schema.table` include and exclude lists. |
| `-OrderBy Name\|SizeAsc\|SizeDesc` | Processing order (`Name` is the default). |
| `-LowPriorityAbortAfterMinutes` / `-LowPriorityAbortAfterWait` | `WAIT_AT_LOW_PRIORITY` for `-Online` (SQL Server 2014+). |

New operational switches:

| Switch | Purpose |
| --- | --- |
| `-LogPath` | Append timestamped log lines (start, pre-flight warnings, each batch outcome, errors, final summary). Screen output is unchanged. |
| `-ContinueOnError` | On `-Execute`, record a failed batch and continue with the **next object**. Fail-fast remains the default. Remaining batches for the failed object are skipped so a mid-sequence LOB failure does not cascade. |

`-FunctionsOnly` is for the Pester suite: it loads the helper functions and returns without connecting to SQL Server.

## Pre-flight checks

These run after the script connects and (where sizing is required) after object sizes are known. They print before DDL is emitted or executed.

1. **Edition check for `-Online`.** The script queries `SERVERPROPERTY('EngineEdition')` and `SERVERPROPERTY('Edition')`. Online index operations are allowed on EngineEdition 3 (Enterprise / Developer / Evaluation), 5 (Azure SQL Database), and 8 (Managed Instance). Standard, Express, Web, and Edge **fail fast** with an actionable message so invalid `ONLINE = ON` DDL is never emitted. Re-run without `-Online` for an offline rebuild.

2. **Target filegroup free space vs largest object.** Using the same sizing data as `-ReportOnly`, the script compares current free space in `-TargetFileGroup` (or `-NewFileSizeMB` when the filegroup/file will be created) with the largest in-scope object. If free space is below that size it warns, notes whether autogrowth is enabled, and reports transaction-log free space / autogrowth. LOB moves briefly double-write; log backups should stay in place in FULL recovery.

3. **Always On, replication, CDC, and Change Tracking.**
   - Database-level AG membership: warns about log send / redo queue impact and synchronous-commit secondary latency during large rebuilds. Membership is detected from `sys.databases.group_database_id`; a standalone database on an AG-enabled instance is not warned. Replica queue sizes are logged when `sys.dm_hadr_database_replica_states` is readable. If the AG metadata query fails, the script warns because membership could not be confirmed.
   - Replication (`is_published` / `is_replicated` / `is_merge_published`): warns per table. **Replicated heaps are skipped** (temp clustered-index create/drop is unsafe). **LOB partition-scheme moves on replicated tables are skipped**; the in-row clustered rebuild still runs and LOB_DATA is left in place, with a clear skip reason.
   - CDC (`is_tracked_by_cdc`) and Change Tracking (`sys.change_tracking_tables`): warns per table about extra log / capture volume. These tables are not skipped.

4. **Leftover `ZZ_MoveFG_*` objects.** If a previous LOB or heap move failed mid-sequence, the script detects temp partition schemes/functions and `ZZ_MoveFG_CI_*` indexes and prints recovery T-SQL.

## How objects are moved

- **Clustered tables** → `CREATE ... CLUSTERED INDEX ... WITH (DROP_EXISTING = ON) ON [TargetFG]`.
- **Clustered tables with LOB** → partition-scheme technique (Alex Yumashev / Jitbit): rebuild onto `ZZ_MoveFG_ps_<object_id>` whose partitions all map to the target filegroup, then rebuild onto the plain filegroup to de-partition.
- **Heaps** → temporary clustered index on the target FG, then `DROP ... WITH (MOVE TO [TargetFG])`.
- **Nonclustered indexes** → recreated on the target FG, reproducing filters, included columns, uniqueness, and sort direction.

`SORT_IN_TEMPDB = ON` throughout for rowstore. Index rebuilds preserve `FILLFACTOR`, `PAD_INDEX`, `IGNORE_DUP_KEY`, lock options, and `STATISTICS_NORECOMPUTE`. Disabled indexes are skipped so `DROP_EXISTING` does not silently re-enable them.

Partitioned, XML / spatial / full-text / indexed views / in-memory / FILESTREAM structures, and disabled indexes, are skipped with a warning.

## LOB partition batches and stuck-state recovery

`DROP PARTITION SCHEME` / `DROP PARTITION FUNCTION` are emitted in **separate GO-delimited batches** from `CREATE PARTITION FUNCTION` / `CREATE PARTITION SCHEME`. SQL Server must not compile a drop and recreate of the same partition object in one batch.

If a previous run failed **after** an index was rebuilt onto `ZZ_MoveFG_ps_<object_id>` and **before** it was de-partitioned onto the target filegroup, that temp scheme still has a dependent index. A naive `DROP PARTITION SCHEME` fails. The generated DROP batches detect a bound index and raise a clear error instead of leaving you with the engine's "currently in use" message.

Recovery (also printed by pre-flight when leftovers exist):

```sql
-- Clustered table: de-partition onto the target filegroup, then drop leftovers.
CREATE CLUSTERED INDEX [PK_Table] ON [dbo].[Table] ([Id] ASC)
    WITH (DROP_EXISTING = ON, SORT_IN_TEMPDB = ON) ON [DATA_FG2];
GO
DROP PARTITION SCHEME [ZZ_MoveFG_ps_123];
GO
DROP PARTITION FUNCTION [ZZ_MoveFG_pf_123];
GO
```

For a heap leftover, `DROP_EXISTING` the `ZZ_MoveFG_CI_<object_id>` index onto the target filegroup, then `DROP INDEX ... WITH (MOVE TO [DATA_FG2])`, then drop the scheme and function in separate batches.

`datetimeoffset` partition boundaries use the unambiguous literal `'20000101 00:00:00 +00:00'`.

## `-Execute` summary

On `-Execute` the script always prints a structured summary in the same style as `-ReportOnly`: batches applied (including prep `ADD FILEGROUP` / `ADD FILE` batches), skipped, and failed (with error details), plus the skip/flag list. Comment-only separator batches are ignored and are not counted as skipped. `Batches skipped` counts real SQL batches skipped after an earlier failure under `-ContinueOnError`. Fail-fast is the default: the first error stops the run after the summary is printed. `-ContinueOnError` continues with the next object.

## Tests

Pester v5 tests cover the pure DDL builders and do not need SQL Server:

```powershell
# From the repo root, or from move-database-objects\
Install-Module Pester -MinimumVersion 5.0 -Scope CurrentUser   # if needed
Invoke-Pester -Path .\move-database-objects\tests\shrinkDbObjects.Tests.ps1 -Output Detailed
```

The suite dot-sources `shrinkDbObjects.ps1 -FunctionsOnly` and covers `Quote-Name`, `Get-SqlTypeSpec`, `Get-BoundaryLiteral`, `Get-IndexKeyBytes`, `Add-PreservedIndexOptions`, `Get-WithOptions`, `Get-ColumnstoreWithOptions`, `Get-PartitionSetupSql`, `Select-HeapKeyColumn`, `Test-AliasOrClrType`, `Test-PartitionLegal`, `Test-AvailabilityGroupDatabase`, and `Test-CommentOnlyBatch`.
