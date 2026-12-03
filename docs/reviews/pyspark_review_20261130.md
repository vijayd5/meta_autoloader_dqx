# PySpark Code Review Report

**Reviewed:** `Meta_AutoLoader/Source/DQX_Quarantine_rows` (notebook 3665986399354179, 3 code cells)
**Date:** 2026-11-30
**Lines of code:** ~90 (3 cells)

## Summary

Good overall quality: no High-severity findings. The notebook profiles quarantined rows with DQX (read-only, no Silver writes) and charts column coverage in a single Spark aggregation. One Medium issue: Cell 3 triggers two separate Spark actions over the same table. Findings: 0 High, 1 Medium, 3 Low.

## Findings

| # | Severity | Location | Issue | Recommendation |
|---|----------|----------|-------|----------------|
| 1 | Medium | Cell 3 | Two separate table scans: `q_df.count()` then `q_df.agg(...)` — violates "trigger each action once" standard | Add `F.count("*").alias("total_rows")` to the same `agg()` call and drop the separate `count()` |
| 2 | Low | Cell 3 | Driver-side matplotlib chart instead of workspace-standard `display(df)` | Acceptable for a labeled bar chart; alternatively build a coverage DataFrame and `display()` it |
| 3 | Low | Cell 2 | `sample_fraction: 1.0` with `limit: 10000` on a 73-row table — redundant options | Harmless; simplify to defaults, or set limit to the actual row count |
| 4 | Low | Cell 1 | `%pip install databricks-labs-dqx` re-runs (and restarts Python) on every full run of the notebook | Pin a version (e.g. `databricks-labs-dqx==0.9.*)` for reproducibility, or install via cluster libraries for scheduled runs |

## What looks good


- Single Spark aggregation computes all non-null counts — no per-column scans
- No pandas round trips, no Python UDFs, no RDD API; `when/otherwise` used for conditional counting
- Division-by-zero guarded when computing percentages
- Explicit exclusion of audit/metadata columns keeps the chart focused on business fields
- Backtick-quoting of column names (`\`{c}\``) guards against reserved words
- Read-only against `transportation.bronze.quarantine_raw_trips` — comment and code both honor the no-Silver-writes constraint
- Deterministic logic throughout; snake_case, clear comments, no unused imports or dead code
- `.collect()[0]` fetches only one pre-aggregated row, not the full DataFrame — acceptable
