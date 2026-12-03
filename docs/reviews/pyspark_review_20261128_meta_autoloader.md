# PySpark Code Review Report

**Reviewed:** Meta_AutoLoader/Source — 01_bronze_ingest, 02_silver_transform_scd, 03_gold_serve_audit (3 pipeline tasks)
**Date:** 2026-11-28
**Cells:** 10 + 10 + 8 (28 total, all PySpark)

## Summary

Solid metadata-driven medallion design (config table drives loader options, validation rules, quarantine routing, SCD mode). Top risks: the SCD2 path joins on only the first key column (row duplication with composite keys) and quarantine rules can duplicate bad rows. 2 High, 9 Medium, 4 Low findings.

## Findings

| # | Severity | Location | Issue | Recommendation |
|---|----------|----------|-------|----------------|
| 1 | High | 02 / cell 9 | `biz_key = dedup_keys[0]` — SCD2 join uses only the FIRST key column; composite keys duplicate rows and corrupt change detection | Join on ALL `dedup_keys` (build join condition or `on=[...]` list) |
| 2 | High | 02 / cell 5 | A row failing multiple `action=quarantine` rules is unioned once per rule → duplicate quarantine rows | Dedup `silver_bad_df` on unique keys before write, or evaluate all quarantine rules in one combined condition |
| 3 | Medium | 01 / cell 3, 02 / cell 2, 03 / cell 2 | Widget values interpolated into filter strings via f-string — injection / filter-spelling hazard | Use column conditions: `.filter((F.col("target_catalog") == catalog) & ...)` |
| 4 | Medium | 02 / cell 2, 03 / cell 2 | `.collect()[0]` with no row-count check — IndexError if config missing or duplicated (01 asserts this, the others don't) | Reuse 01's `assert len(cfg_rows) == 1` pattern |
| 5 | Medium | 02 / cell 3 | Full Bronze table re-read each run — reprocesses entire history every execution | Add incremental filter (e.g. `_ingested_at` > last run watermark) or track last-processed in audit table |
| 6 | Medium | 02 / cell 9 | `joined` is consumed 3× (new_or_changed, expired, unchanged) — join + `isDistinctFrom` lineage recomputed each branch | `.cache()` / persist `joined` before branching, materialize, `unpersist()` after write (workspace standard) |
| 7 | Medium | 02 / cell 9 | SCD2 does full-table `mode("overwrite")` + `overwriteSchema` every run — rewrites all history; risky as table grows | Use Delta `MERGE`: expire current rows + insert new versions instead of overwrite |
| 8 | Medium | 03 / cell 4 | Gold aggregation hardcoded (trip_start_ts / city / fare_amount) — breaks the config-driven design of tasks 01/02 | Drive group-by / measures from config, or explicitly document 03 as per-table code |
| 9 | Medium | 03 / cell 5 | One `.count()` per `action=fail` rule — aggregation lineage recomputed per rule | Combine all fail rules into one filter and a single count |
| 10 | Medium | 03 / cell 3 | `cfg["source_table"]` used bare, unlike 01/02 which qualify `catalog.schema.source_table` — resolves via search path if unqualified | Build the fully qualified name consistently |
| 11 | Low | 02 / cell 10 | `silver_bad_df.limit(1).count() > 0` emptiness check | Use `.isEmpty()` (workspace correctness standard) |
| 12 | Low | 03 / cells 6–7 | `OPTIMIZE` immediately after full overwrite — compacts files just written, adds runtime with little gain | Keep only if the table is partitioned or large |
| 13 | Low | 01 / cell 7 | Quarantine stream keeps `_is_valid_core` while the valid stream drops it — inconsistent quarantine schema | Drop `_is_valid_core` in the quarantine branch too |
| 14 | Low | 02 / cell 9 | `F.col(is_curr) == True`, `F.lit(True)` booleans compared with `== True` | Use `F.col(is_curr)` directly (style) |

## What looks good


- Bounded Auto Loader drain done correctly: `trigger(availableNow=True)` + dedicated `checkpointLocation` + `awaitTermination()` per stream (01 cells 8–9)

- Dedup by `row_number()` window BEFORE the SCD1 `MERGE` — upsert keys unique, merge keys stated explicitly (02 cells 6, 8)

- Null-safe change detection with `isDistinctFrom` for SCD2 tracking columns (02 cell 9)

- Explicit schema on the audit `createDataFrame` — no inference (03 cell 8)

- Config assertion in 01 (`assert len(cfg_rows) == 1`) — fail fast on ambiguous config

- Rules / loader options / quarantine routing all config-driven in 01 — no hardcoded business logic in bronze

## Suggested fixed version (High finding #1)

02 / cell 9 — join on the full key list instead of `biz_key = dedup_keys[0]`:

```python
join_cond = [F.col(f"src.{k}") == F.col(f"cur.{k}") for k in dedup_keys]
joined = dedup_df.alias("src").join(curr_df.alias("cur"), on=join_cond, how="left")

null_check = F.col(f"cur.{dedup_keys[0]}").isNull()  # or: & all keys' isNull
changed = F.col(f"cur.{dedup_keys[0]}").isNotNull() & changed_expr
```

(plus persist `joined` before the three branches — finding #6)