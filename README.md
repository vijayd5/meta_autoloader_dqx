# Meta_AutoLoader — Config-Driven Medallion Pipeline

Databricks project: config table `transportation.meta.auto_loader_config` drives Auto Loader ingestion,
validation/quarantine routing, SCD mode, and soft-hammer recovery across bronze → silver → gold.

## Layout
- `notebooks/` — production notebooks (01/02/03, benchmark, soft hammer v7.3_fix2, DQX) + reference/discarded versions
- `queries/` — verification and hammer-field SQL queries
- `jobs/` — job export (Meta AutoLoader Pipeline 01-03, 6 tasks)
- `seed_data/sql/` — setup SQL (catalog/schemas/volumes) + config table seed (3 rows)
- `seed_data/trips/` — 196 raw source files (193 CSV + 3 crafted bad-data TSV)
- `docs/` — design docs, logic notes, column-layer mapping xlsx, pyspark review reports
- `META_AUTOLOADER_DB_objects_lookup.csv` — full inventory of DB objects, notebooks, job, SQL, seed data, raw files

## Run order
1. `seed_data/sql/00_setup_transportation.sql` — create catalog/schemas/volumes
2. Copy `seed_data/trips/` into volume `transportation.bronze.raw_files/trips/`
3. `seed_data/sql/01_auto_loader_config_seed.sql` — create + seed config table
4. Run `notebooks/01_bronze_ingest.ipynb` (bronze raw_trips + quarantine_raw_trips)
5. `02_silver_transform_scd.py`, `03_gold_serve_audit.py` (config-driven, silver/gold)
6. Optional: Bronze_Run_Benchmark, bronze_soft_hammer_v7.3_fix2 (params: transportation/bronze/quarantine_raw_trips), DQX_Quarantine_rows
7. Re-create the job from `jobs/Meta_AutoLoader_Pipeline_01-03.json` (update notebook paths first)

## Notes
- Soft-hammer v7-v3 copies have a known missing config-read cell — v7.3_fix2 is the current job target.
- Review findings (docs/reviews) are NOT applied — code kept as-is per project ownership.
