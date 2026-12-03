# PySpark Code Review Report

**Reviewed:** bronze_soft_hammer-v6 (/Users/vijaykumar.oracle@gmail.com/Meta_AutoLoader/Source/bronze_soft_hammer-v6)
**Date:** 2026-11-29
**Lines of code:** ~100 (5 cells: 1 markdown, 4 Python; never executed)

## Summary

Solid, standards-aware design: deduplicated match keys before MERGE, NULL-safe join conditions, TRY_CAST guarding the fare gate, no driver round-trips. No High findings. 4 Medium (repeated lineage evaluation across actions, widget-derived identifiers interpolated into SQL strings, shuffle-heavy match keys) and 4 Low.

## Findings

| # | Severity | Location | Issue | Recommendation |
|---|----------|----------|-------|----------------|
| 1 | Medium | Cell 3→4 | `targets_df.count()` then MERGE re-evaluates the same eligible_df lineage (table scan + from_json + filter) a second time via the temp view | Persist `targets_df`, materialize with the `count()`, `unpersist()` after MERGE (per cache/persist standard) |
| 2 | Medium | Cell 5 | `neg_fares_df.count()` followed by `display(neg_fares_df)` computes from_json + coalesce + filter twice on the full quarantine table | Persist before both actions, or fold the count into the displayed DataFrame / drop the separate count() |
| 3 | Medium | Cells 3, 4 | Widget-derived identifiers (`source_table`, `flag_column`, match keys, coalesce candidates) interpolated into `spark.sql(f"...")` and `F.expr(f"TRY_CAST(`{cand}` ...)")` — injection / broken-identifier risk if a widget value contains backticks | Validate identifiers against the table's actual columns before interpolating, and quote/escape them (same class as the benchmark's F.expr finding) |
| 4 | Medium | Cells 3, 4 | `match_keys` default includes `_rescued_data` (large JSON string) — dropDuplicates and the MERGE join shuffle the full JSON payload | Match on narrower keys, or pre-compute an `xxhash64(_rescued_data)` column and join on the hash instead of the string |
| 5 | Low | Cell 2 | `from pyspark.sql import functions as F` wildcard-style import vs explicit imports standard | Import col, lit, from_json, coalesce explicitly |
| 6 | Low | Cell 2 | Coalesce priority interleaves per candidate: col(c1), rescued(c1), col(c2), rescued(c2) — all-table-columns-first priority may be intended when alias specs have multiple entries | Resolve all existing columns first, then rescued-map keys, or document the interleaved priority |
| 7 | Low | Cell 2 | `float(dbutils.widgets.get("min_valid_value"))` raises a bare ValueError on malformed input | Wrap with a clear error message naming the widget |
| 8 | Low | Cell 5 | `F.col(...) == True` style comparison | Drop the `== True`; the column is already boolean |

## What looks good

- Deduplicates match keys before MERGE (`select(valid_match_keys).dropDuplicates()`) — meets the dedup-before-upsert standard.
- NULL-safe MERGE join via `IS NOT DISTINCT FROM`, matching `_rescued_data`-bearing rows correctly.
- TRY_CAST on the metric gate so malformed fares return NULL and are excluded rather than silently flagged.
- No `.collect()`/`.toPandas()`; inspection via `display()` and `.limit(20)`.
- Flag column backfilled (`SET false WHERE NULL`) before MERGE, so no tri-state ambiguity downstream.
- Defensive `ValueError` when none of the match keys exist in the source table.

## Suggested fixed version

N/A — no High findings.
