# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gentleman Hammer — Metadata-Driven In-Place Quarantine Flagging & Field Rescue (`bronze_soft_hammer_v7.3_fix1`)
# MAGIC
# MAGIC This notebook receives minimal inputs (`catalog`, `schema`, `table_name` — the source quarantine table's location), queries the fixed metadata table `transportation.meta.auto_loader_config` to fetch the row's soft-hammer settings (keyed by `quarantine_table`), rescues values from `_rescued_data` / aliases into their respective quarantine table columns on qualifying rows (case-insensitively with trimmed/cleaned casts), flags those rows in place (`_hammerd_flag = true`), and updates `soft_hammer_flag = true` on the metadata row:
# MAGIC - **Zero row deletions** in the quarantine table (full audit & Delta time-travel history preserved).
# MAGIC - **Zero physical writes/inserts** into target Bronze tables.
# MAGIC - **In-place rescue & flagging** on recoverable rows (e.g., schema-drifted `fare_amount >= 0` rescued in `_rescued_data`), while keeping invalid/below-threshold rows unflagged (`_hammerd_flag = false`).

# COMMAND ----------

# DBTITLE 1,Cell 1: Widget parameters
#CHANGE_29NOV2026_v7_3_fix1
# Cell 1: Define minimal dbutils.widgets parameters (source table location only)
dbutils.widgets.removeAll()

dbutils.widgets.text("catalog", "transportation", "1. Catalog")
dbutils.widgets.text("schema", "bronze", "2. Schema")
dbutils.widgets.text("table_name", "quarantine_raw_trips", "3. Table Name")

print(f"Widgets set: catalog={dbutils.widgets.get('catalog').strip()}, "
      f"schema={dbutils.widgets.get('schema').strip()}, "
      f"table_name={dbutils.widgets.get('table_name').strip()}")

# COMMAND ----------

# DBTITLE 1,Cell 2: Derive source_table
#CHANGE_29NOV2026_v7_3_fix1
# Cell 2: Derive source_table from widgets & define fixed project constants
import json
from pyspark.sql import functions as F

source_table = (
    f"{dbutils.widgets.get('catalog').strip()}"
    f".{dbutils.widgets.get('schema').strip()}"
    f".{dbutils.widgets.get('table_name').strip()}"
)
full_meta_table = "`transportation`.`meta`.`auto_loader_config`"  # fixed metadata table for this project
flag_column = "_hammerd_flag"

print(f"source_table = {source_table}")
print(f"meta table   = {full_meta_table}")
print(f"flag column  = {flag_column}")

# COMMAND ----------

# DBTITLE 1,Cell 3: Read meta config row
#CHANGE_29NOV2026_v7_3_fix1
# Cell 3: Read the latest matching config row from the fixed meta table
meta_rows = spark.sql(f"""
    SELECT *
    FROM {full_meta_table}
    WHERE lower(trim(quarantine_table)) = '{source_table.lower()}'
      AND lower(trim(medallion_layer)) = 'bronze'
    ORDER BY updated_at DESC NULLS LAST
    LIMIT 1
""").collect()

if not meta_rows:
    raise ValueError(f"No metadata row found for quarantine_table='{source_table}' in {full_meta_table}")

cfg = meta_rows[0]
print(f"Loaded config_id={cfg['config_id']} from {full_meta_table} for {source_table}")

# COMMAND ----------

# DBTITLE 1,Cell 4: Parse metric & min value
#CHANGE_29NOV2026_v7_3_fix1
# Cell 4: Parse target metric & minimum valid value from config
raw_metric = cfg["soft_hammer_metric"]
if not raw_metric or not str(raw_metric).strip():
    dbutils.notebook.exit(f"SKIPPED: soft_hammer_metric is NULL/empty for {source_table}")

target_metric = str(raw_metric).strip()
min_valid_value = (
    float(cfg["soft_hammer_min_value"])
    if cfg["soft_hammer_min_value"] is not None
    else 0.0
)

print(f"target_metric   = {target_metric}")
print(f"min_valid_value = {min_valid_value}")

# COMMAND ----------

# DBTITLE 1,Cell 5: Parse coalesce spec & match keys
#CHANGE_29NOV2026_v7_3_fix1
# Cell 5: Parse coalesce spec, match keys & metric candidates from config
raw_coalesce = cfg["soft_hammer_coalesce_json"]
if raw_coalesce and str(raw_coalesce).strip():
    coalesce_spec = json.loads(str(raw_coalesce))
else:
    coalesce_spec = {target_metric: [target_metric]}

raw_match_keys = cfg["match_keys_soft_hammer"]
if raw_match_keys and str(raw_match_keys).strip():
    parsed_keys = json.loads(str(raw_match_keys))
    match_keys = [str(k).strip() for k in parsed_keys if str(k).strip()]
else:
    match_keys = ["trip_id", "_source_file", "_ingested_at", "_rescued_data"]

metric_candidates = list(dict.fromkeys([target_metric] + coalesce_spec.get(target_metric, [])))

print(f"coalesce_spec     = {coalesce_spec}")
print(f"match_keys        = {match_keys}")
print(f"metric_candidates = {metric_candidates}")

# COMMAND ----------

# DBTITLE 1,Cell 6: Define coalesce helper (case-insensitive)
#CHANGE_29NOV2026_v7_3_fix1
# Cell 6: Define coalesce/rescue expression helper (case-insensitive map lookup + string cleanup)


def build_coalesce_expr(df_cols: set, candidates: list, cast_type: str = None):
    """Coalesce existing DataFrame columns and lowercased rescued_map keys."""
    col_lookup = {c.lower(): c for c in df_cols}
    exprs = []
    for cand in candidates:
        cand_lower = cand.strip().lower()
        # 1. Existing table column (case-insensitive match)
        if cand_lower in col_lookup:
            actual_col = col_lookup[cand_lower]
            col_expr = F.col(f"`{actual_col}`")
            if cast_type:
                col_expr = F.expr(f"TRY_CAST(NULLIF(TRIM(CAST(`{actual_col}` AS STRING)), '') AS {cast_type})")
            exprs.append(col_expr)

        # 2. Rescued map value (matched against lowercased map keys, stripping commas for numeric casts)
        rescued_raw = F.col("rescued_map_lower")[F.lit(cand_lower)]
        rescued_clean = F.nullif(F.trim(rescued_raw), F.lit(""))
        if cast_type:
            ct_upper = cast_type.upper()
            if any(t in ct_upper for t in ["DOUBLE", "FLOAT", "DECIMAL", "INT", "BIGINT", "LONG", "SHORT"]):
                rescued_clean = F.regexp_replace(rescued_clean, ",", "")
            rescued_expr = rescued_clean.cast(cast_type)
        else:
            rescued_expr = rescued_clean
        exprs.append(rescued_expr)

    return F.coalesce(*exprs) if exprs else F.lit(None)


print("Helper build_coalesce_expr defined (case-insensitive).")

# COMMAND ----------

# DBTITLE 1,Cell 7: Load source table & ensure flag column
#CHANGE_29NOV2026_v7_3_fix1
# Cell 7: Load source table & ensure flag column exists
src_df = spark.table(source_table)
src_cols = set(src_df.columns)
dtype_map = dict(src_df.dtypes)

if flag_column not in src_cols:
    spark.sql(f"""
        ALTER TABLE {source_table}
        ADD COLUMNS (`{flag_column}` BOOLEAN COMMENT 'Marked true by gentleman_hammer for downstream recovery')
    """)
    src_df = spark.table(source_table)
    src_cols = set(src_df.columns)
    dtype_map = dict(src_df.dtypes)

print(f"{source_table} loaded: {len(src_cols)} columns")
print(f"flag column '{flag_column}' present = {flag_column in src_cols}")

# COMMAND ----------

# DBTITLE 1,Cell 8: Backfill NULL flags
#CHANGE_29NOV2026_v7_3_fix1
# Cell 8: Backfill NULL flag values to false in place
spark.sql(f"""
    UPDATE {source_table}
    SET `{flag_column}` = false
    WHERE `{flag_column}` IS NULL
""")
print(f"NULL `{flag_column}` values set to false in {source_table}.")

# COMMAND ----------

# DBTITLE 1,Cell 9: Parse rescued_map & resolve metric
#CHANGE_29NOV2026_v7_3_fix1
# Cell 9: Parse _rescued_data into rescued_map & rescued_map_lower, then build resolved metric expression
has_rescued_col = "_rescued_data" in src_cols
parsed_df = src_df.withColumn(
    "rescued_map",
    F.from_json(F.col("`_rescued_data`"), "MAP<STRING, STRING>")
    if has_rescued_col
    else F.map_from_arrays(F.array(), F.array()),
).withColumn(
    "rescued_map_lower",
    F.transform_keys(F.col("rescued_map"), lambda k, v: F.lower(F.trim(k))),
)

resolved_metric_col = build_coalesce_expr(src_cols, metric_candidates, cast_type="DOUBLE")

print(f"has_rescued_col = {has_rescued_col}")
print(f"resolved metric expression built from candidates {metric_candidates}")

# COMMAND ----------

# DBTITLE 1,Cell 10: Filter eligible rows
#CHANGE_29NOV2026_v7_3_fix1
# Cell 10: Identify recoverable (eligible) rows where resolved metric >= min_valid_value
eligible_df = parsed_df.withColumn("_hammer_resolved_metric", resolved_metric_col).filter(
    F.col("_hammer_resolved_metric").isNotNull()
    & (F.col("_hammer_resolved_metric") >= F.lit(min_valid_value))
)

eligible_raw_count = eligible_df.count()
print(f"Eligible rows ({target_metric} resolved >= {min_valid_value}): {eligible_raw_count}")

# COMMAND ----------

# DBTITLE 1,Cell 11: Validate match keys
#CHANGE_29NOV2026_v7_3_fix1
# Cell 11: Keep only match keys that actually exist in source table (case-insensitive resolution)
col_lookup = {c.lower(): c for c in src_cols}
valid_match_keys = [col_lookup[k.strip().lower()] for k in match_keys if k.strip().lower() in col_lookup]
if not valid_match_keys:
    raise ValueError(f"None of match_keys {match_keys} exist in {source_table}")

print(f"valid_match_keys = {valid_match_keys}")

# COMMAND ----------

# DBTITLE 1,Cell 12: Rescue targets from coalesce_spec
#CHANGE_29NOV2026_v7_3_fix1
# Cell 12: Build rescued value expressions for coalesce_spec target columns (case-insensitive)
col_lookup = {c.lower(): c for c in src_cols}
dtype_lookup = {c.lower(): t for c, t in dtype_map.items()}
excluded_lower = {flag_column.lower(), "_rescued_data"}

rescue_target_cols = []
for dest_col, candidates in coalesce_spec.items():
    dest_lower = dest_col.strip().lower()
    if dest_lower in col_lookup and dest_lower not in excluded_lower:
        actual_dest = col_lookup[dest_lower]
        cand_list = list(dict.fromkeys([actual_dest] + (candidates if isinstance(candidates, list) else [candidates])))
        target_sql_type = dtype_lookup.get(dest_lower, "STRING")
        rescue_expr = build_coalesce_expr(src_cols, cand_list, cast_type=target_sql_type)
        eligible_df = eligible_df.withColumn(f"__rescued__{actual_dest}", rescue_expr)
        if actual_dest not in rescue_target_cols:
            rescue_target_cols.append(actual_dest)

print(f"Rescue targets from coalesce_spec: {rescue_target_cols}")

# COMMAND ----------

# DBTITLE 1,Cell 13: Extra rescue keys from rescued_map
#CHANGE_29NOV2026_v7_3_fix1
# Cell 13: Add extra rescue columns for lowercased rescued_map keys matching existing source columns
if has_rescued_col:
    rescued_keys_rows = (
        eligible_df.select(F.explode(F.map_keys(F.col("rescued_map_lower"))).alias("rk"))
        .dropna()
        .distinct()
        .collect()
    )
    found_keys = [r["rk"] for r in rescued_keys_rows if r["rk"] != "_file_path"]
    print(f"rescued_map keys found (excluding _file_path): {found_keys}")
    for rk_lower in found_keys:
        if rk_lower in col_lookup and rk_lower not in excluded_lower:
            actual_dest = col_lookup[rk_lower]
            if actual_dest not in rescue_target_cols:
                target_sql_type = dtype_lookup.get(rk_lower, "STRING")
                rescue_expr = build_coalesce_expr(src_cols, [actual_dest], cast_type=target_sql_type)
                eligible_df = eligible_df.withColumn(f"__rescued__{actual_dest}", rescue_expr)
                rescue_target_cols.append(actual_dest)

print(f"Final rescue target cols: {rescue_target_cols}")

# COMMAND ----------

# DBTITLE 1,Cell 14: Build MERGE targets view
#CHANGE_29NOV2026_v7_3_fix1
# Cell 14: Build deduplicated targets DataFrame for the MERGE & preview rescued values
select_cols = list(dict.fromkeys(valid_match_keys + [f"__rescued__{c}" for c in rescue_target_cols]))
targets_df = eligible_df.select(*select_cols).dropDuplicates(valid_match_keys)

eligible_count = targets_df.count()
print(f"Source table:       {source_table}")
print(f"Target metric:      {target_metric} -> candidates {metric_candidates} (min >= {min_valid_value})")
print(f"Rescue target cols: {rescue_target_cols}")
print(f"Rows to merge:      {eligible_count}")
display(targets_df.limit(10))

# COMMAND ----------

# DBTITLE 1,Cell 15: MERGE rescues & flag
#CHANGE_29NOV2026_v7_3_fix1
# Cell 15: MERGE rescues fields into quarantine table & sets _hammerd_flag = true
targets_df.createOrReplaceTempView("tmp_gentleman_hammer_targets")

join_clause = " AND ".join(
    [f"target.`{k}` IS NOT DISTINCT FROM src.`{k}`" for k in valid_match_keys]
)

update_assignments = [f"target.`{flag_column}` = true"]
for col_name in rescue_target_cols:
    update_assignments.append(f"target.`{col_name}` = COALESCE(src.`__rescued__{col_name}`, target.`{col_name}`)")

update_set_sql = ",
        ".join(update_assignments)

merge_sql = f"""
    MERGE INTO {source_table} AS target
    USING tmp_gentleman_hammer_targets AS src
      ON {join_clause}
    WHEN MATCHED THEN
      UPDATE SET
        {update_set_sql}
"""
print("Executing MERGE SQL:
", merge_sql)
spark.sql(merge_sql)
print(f"Rescued fields {rescue_target_cols} and updated `{flag_column}` = true on {eligible_count} rows in {source_table}.")

# COMMAND ----------

# DBTITLE 1,Cell 16: Audit flag counts
#CHANGE_29NOV2026_v7_3_fix1
# Cell 16: Audit flag counts in the quarantine table
quar_audit_df = spark.table(source_table)
display(
    quar_audit_df.groupBy(F.coalesce(F.col(f"`{flag_column}`"), F.lit(False)).alias(flag_column))
    .count()
    .orderBy(flag_column)
)

# COMMAND ----------

# DBTITLE 1,Cell 17: Below-threshold anomalies
#CHANGE_29NOV2026_v7_3_fix1
# Cell 17: Inspect below-threshold anomalies (invalid rows stay unflagged)
if has_rescued_col:
    neg_fares_df = (
        quar_audit_df.withColumn("rescued_map", F.from_json(F.col("`_rescued_data`"), "MAP<STRING, STRING>"))
        .withColumn("rescued_map_lower", F.transform_keys(F.col("rescued_map"), lambda k, v: F.lower(F.trim(k))))
        .withColumn("_metric_val", build_coalesce_expr(src_cols, metric_candidates, cast_type="DOUBLE"))
        .filter(F.col("_metric_val") < F.lit(min_valid_value))
    )
    print(f"Negative / below-threshold rows ({target_metric} < {min_valid_value}): {neg_fares_df.count()}")
    display(neg_fares_df)

# COMMAND ----------

# DBTITLE 1,Cell 18: Preview rescued rows
#CHANGE_29NOV2026_v7_3_fix1
# Cell 18: Preview rescued & flagged rows in source_table
print(f"Previewing rescued & flagged rows in {source_table} ({flag_column} = true):")
display(quar_audit_df.filter(F.col(f"`{flag_column}`") == True).limit(20))

# COMMAND ----------

# DBTITLE 1,Cell 19: Flag meta config row
#CHANGE_29NOV2026_v7_3_fix1
# Cell 19: Flag the meta config row (soft_hammer_flag = true), same WHERE condition as Cell 3
spark.sql(f"""
    UPDATE {full_meta_table}
    SET soft_hammer_flag = true
    WHERE lower(trim(quarantine_table)) = '{source_table.lower()}'
      AND lower(trim(medallion_layer)) = 'bronze'
""")
print(f"Meta config row flagged: soft_hammer_flag = true for {source_table}.")