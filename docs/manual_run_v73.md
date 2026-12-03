# Manual Run Checklist — `bronze_soft_hammer-v7-v3` (cell-by-cell print verification)

Run cells 1 → 19 top-to-bottom (default widgets: catalog=`transportation`, schema=`bronze`, table_name=`quarantine_raw_trips`). Tick each print as it matches the expected output below.

## Cell 1 — Widget parameters
* **Print:** `Widgets set: catalog=..., schema=..., table_name=...`
* **Expect:** `Widgets set: catalog=transportation, schema=bronze, table_name=quarantine_raw_trips`

## Cell 2 — Derive source_table
* **Print:** `source_table = ...`
* **Print:** `meta table   = ...`
* **Print:** `flag column  = ...`
* **Expect:** `source_table = transportation.bronze.quarantine_raw_trips` · `meta table = transportation.meta.auto_loader_config` · `flag column = _hammerd_flag`

## Cell 3 — Read meta config row
* **Print:** `Loaded config_id=<config_id> from transportation.meta.auto_loader_config for transportation.bronze.quarantine_raw_trips`
* **Expect:** config_id = `cfg_trips_bronze_v1`

## Cell 4 — Parse metric & min value
* **Print:** `target_metric   = ...`
* **Print:** `min_valid_value = ...`
* **Expect:** `target_metric = fare_amount` · `min_valid_value = 0.0`

## Cell 5 — Parse coalesce spec & match keys
* **Print:** `coalesce_spec     = ...`
* **Print:** `match_keys        = ...`
* **Print:** `metric_candidates = ...`
* **Expect:** coalesce_spec from config (e.g. `{'fare_amount': ['fare_amount']}`) · match_keys = `['trip_id', '_source_file', '_ingested_at', '_rescued_data']` · metric_candidates = `['fare_amount']`

## Cell 6 — Define coalesce helper
* **Print:** `Helper build_coalesce_expr defined.`
* **Expect:** exactly that line (no execution yet)

## Cell 7 — Load source table & ensure flag column
* **Print:** `<source_table> loaded: <N> columns`
* **Print:** `flag column '_hammerd_flag' present = True`
* **Expect:** 13 rows table; flag column already exists from earlier runs (if absent, ALTER TABLE runs first)

## Cell 8 — Backfill NULL flags
* **Print:** `NULL `_hammerd_flag` values set to false in transportation.bronze.quarantine_raw_trips.`
* **Expect:** exactly that line; normally 0 rows updated

## Cell 9 — Parse rescued_map & resolve metric
* **Print:** `has_rescued_col = ...`
* **Print:** `resolved metric expression built from candidates ['fare_amount']`
* **Expect:** `has_rescued_col = True`

## Cell 10 — Filter eligible rows
* **Print:** `Eligible rows (fare_amount resolved >= 0.0): <count>`
* **Expect:** 7–8 (known dry-run vs MERGE discrepancy: dry run counted 7, MERGE flagged 8 in the Nov 29 run)

## Cell 11 — Validate match keys
* **Print:** `valid_match_keys = ...`
* **Expect:** `['trip_id', '_source_file', '_ingested_at', '_rescued_data']`

## Cell 12 — Rescue targets from coalesce_spec
* **Print:** `Rescue targets from coalesce_spec: <list>`
* **Expect:** columns listed in coalesce_spec present in the table (e.g. `['fare_amount']`)

## Cell 13 — Extra rescue keys from rescued_map
* **Print:** `rescued_map keys found: <list>` (only when `_rescued_data` exists)
* **Print:** `Final rescue target cols: <list>`
* **Expect:** rescued_map keys matching source columns, appended after Cell 12 targets

## Cell 14 — Build MERGE targets view
* **Print:** `Source table:       transportation.bronze.quarantine_raw_trips`
* **Print:** `Target metric:      fare_amount -> candidates ['fare_amount'] (min >= 0.0)`
* **Print:** `Rescue target cols: <list>`
* **Print:** `Rows to merge:      <count>`
* **Expect:** `Rows to merge` matches or is close to Cell 10 count (dedup on match keys)

## Cell 15 — MERGE rescues & flag
* **Print:** `Rescued fields <list> and updated `_hammerd_flag` = true on <count> rows in transportation.bronze.quarantine_raw_trips.`
* **Expect:** count = Cell 14 `Rows to merge`; 8 rows flagged in the Nov 29 run

## Cell 16 — Audit flag counts (display, no print)
* **Display:** grouped counts by `_hammerd_flag` (false / true)
* **Expect:** true = 8, false = 5 (13 total) from Nov 29 run

## Cell 17 — Below-threshold anomalies
* **Print:** `Negative / below-threshold rows (fare_amount < 0.0): <count>` + display
* **Expect:** matches the false count (5 rows stay unflagged)

## Cell 18 — Preview rescued rows
* **Print:** `Previewing rescued & flagged rows in ... (_hammerd_flag = true):` + display
* **Expect:** shows up to 20 flagged rows with rescued field values populated

## Cell 19 — Flag meta config row
* **Print:** `Meta config row flagged: soft_hammer_flag = true for transportation.bronze.quarantine_raw_trips.`
* **Expect:** exactly that line; config row `cfg_trips_bronze_v1` flagged
