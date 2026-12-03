# PySpark Code Review Report

**Reviewed:** Bronze_Run_Benchmark (notebook 1142320649556496, `/Users/vijaykumar.oracle@gmail.com/Meta_AutoLoader/Source/Bronze_Run_Benchmark`)
**Date:** 2026-11-29
**Lines of code:** ~98 (5 Python cells)

## Summary

The benchmark notebook is well structured for its purpose — guarded table reads, real assert-based gates, and a consolidated summary table. No High findings: it is safe to run as the new `bronze_run_benchmark` job task. Two Medium findings (repeated table-scanning actions without persisting; CAST that can silently return NULL on malformed fares) matter mainly at larger data volumes, which is where a benchmark scales to. 0 High, 2 Medium, 4 Low.

## Findings

| # | Severity | Location | Issue | Recommendation |
|---|----------|----------|-------|----------------|
| 1 | Medium | Cells 2–4, `valid_df` | 5+ separate actions (`count()`, `filter().count()`, `distinct().count()`) each re-scan the Delta table; no persist across reuse | `valid_df.cache()` once before the checks (or `.persist()`), materialize with the first action, and `unpersist()` at the end — matters at scale; violates "trigger each action once" standard |
| 2 | Medium | Cells 1–2, `NEGATIVE_FARE_EXPR` | `CAST(fare_amount AS DOUBLE)` returns NULL on malformed string fares — invalid values silently pass the negative-fare gate in both directions | Use `try_cast` and additionally assert no NULL casts (i.e., malformed fares are surfaced, not skipped) |
| 3 | Low | Cell 4 | `non_meta_cols` computed but never printed or used (dead code) | Remove it, or print it as part of the schema-evolution check |
| 4 | Low | Cells 2 & 5 | Negative-fare assert duplicated: asserted in cell 2 and re-asserted as the branch gate in cell 5 | Keep a single gate — cell 5 is the right home for the branch-gate assert |
| 5 | Low | Cells 1–2 | String expressions via `F.expr("CAST(...)")` instead of native column functions | Use `F.col("fare_amount").cast("double") < 0` per workspace standards (explicit imports, native expressions) |
| 6 | Low | Cell 3 | `.collect()[0]` on the duplicate-count aggregate — acceptable (single-row result) but non-idiomatic | Prefer `.first()["extra_dup_rows"]`; not a large-data risk as written |

## What looks good


- `safe_read_table` / `table_exists` guards make the benchmark robust to a missing quarantine table — no hard failure on first runs
- Assert-based gates genuinely fail the task (and now the job branch) on data violations
- `binaryFile` scan projects only `path`; `element_at(split(path, "/"), -1)` is a native, driver-light file-name extraction
- Summary built with `spark.createDataFrame` from a 7-row Python list — appropriate small-data usage
- No pandas round trips, no UDFs, no `inferSchema=True`, no full-DataFrame `.collect()`

## Suggested fixed version

N/A — no High findings; Medium fixes are localized (add `valid_df.cache()` + `unpersist()`, switch to `try_cast`).
