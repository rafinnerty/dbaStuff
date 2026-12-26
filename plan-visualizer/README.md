# Plan Visualizer (`plan_visualizer_v4.html`)

Single-file, offline viewer for SQL Server execution plans. Open the HTML file in a modern browser — no install, no server, no network calls.

Use this version. Earlier builds live in [`archive/`](archive/) for reference only.

## Open a plan

1. Open `plan_visualizer_v4.html` in Chrome, Edge, Firefox, or Safari.
2. Load a plan in any of these ways:
   - **Drag and drop** a `.sqlplan`, `.xml`, or `plan.json` file onto the page.
   - **Open file…** and pick the same file types.
   - **Paste plan…** and paste SHOWPLAN XML or a `sqlplan-insights/1` JSON bundle.
   - Use the built-in **Serial**, **Parallel**, or **Augmented** samples.

From SSMS: right-click the plan → **Save Execution Plan As…**. For the richest diagnostics, capture an **actual** plan (Ctrl+M, or `SET STATISTICS XML ON`).

### Raw `.sqlplan` / SHOWPLAN XML

The page parses the XML locally and runs client-side heuristics: cardinality mismatches (estimated total vs actual total), spills, SARGability, parameter sniffing, join strategy, lookups, and parallelism skew.

Supported statement shapes include `StmtSimple`, `StmtCond` (IF condition plans), and `StmtCursor`.

### `plan.json` bundles from `executionPlanReport_v10.ps1`

```powershell
Get-SqlPlanInsights -Path ".\Execution plan.sqlplan" -OutFile ".\plan.json"
# optional live telemetry:
Get-SqlPlanInsights -Path ".\Execution plan.sqlplan" -ServerInstance "PROD-SQL-01" -Database "Sales" -InspectDatabase -OutFile ".\plan.json"
```

The bundle carries `planXml` plus the analyzer `analysis` summary. When `-InspectDatabase` was used, it also carries index/statistics inventory, stale-stats candidates, missing-index coverage, and Query Store regressions. The Analysis tab shows the analyzer summary and any live-database sections, and still runs the in-page heuristics against the XML.

## What you get

| Tab | Contents |
| --- | --- |
| **Plan diagram** | Operators coloured by estimated cost, actual CPU, or memory-grant share. Arrow thickness follows row counts. Click a node for the details pane. |
| **Operator grid** | Every operator with estimated **total** rows (`EstimateRows × EstimateExecutions`), actual rows, execution counts, CPU, elapsed, and reads. Click a column header to sort. |
| **Est vs Actual** | Operators ranked by cardinality miss using the same totals as Details. |
| **Analysis** | CE mismatches, spills (pages and MB), parameter sniffing, SARGability, join checks, lookups, skew, memory grant, waits, and bundle findings. |
| **Query text** / **Plan XML** | Statement text, missing-index DDL, and the raw XML. |

Details include actual vs estimated execution mode (row/batch), Adaptive Join `ActualJoinType`, Nested Loops join predicates, `UnmatchedIndexes`, worker DOP (coordinator thread 0 excluded), and spill pages written/read.

## Mouse and keyboard

| Control | Action |
| --- | --- |
| Click a node, grid row, or Analysis link | Select the operator and open details |
| Mouse wheel on the diagram | Zoom toward the pointer |
| Drag on the diagram | Pan |
| `+` / `-` | Zoom in / out |
| `0` | Fit the diagram |
| `1` | Zoom to 100% |
| `Esc` | Close the paste overlay |
| Fit / 100% / ± buttons | Same zoom actions as the keyboard |

Colour mode (estimated cost / actual / memory) is on the diagram legend. The operator pane can be collapsed from its header.

## Notes

- Everything stays in the browser. The page never connects to SQL Server and does not upload the plan.
- Query Store `query_id` / `plan_id` values are shown as identifiers (`9001`), not abbreviated counts.
- Parallel `ActualExecutions` follow ShowPlan / `executionPlanReport_v10.ps1`: worker threads are not summed, so a DOP 8 operator that ran once shows **1** execution.
- Archived visualizers (`archive/plan_visualizer_v1.html` … `v3.html`) are unsupported.
