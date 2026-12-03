# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Bronze Ingestion
# MAGIC Reads configuration from `meta.auto_loader_config`, ingests files incrementally via Auto Loader (`cloudFiles`), applies validation rules, routes bad rows to quarantine, and writes valid rows to the Bronze Delta table.

# COMMAND ----------

dbutils.widgets.text("catalog", "transportation")
dbutils.widgets.text("layer", "BRONZE")
dbutils.widgets.text("target_table", "raw_trips")

catalog = dbutils.widgets.get("catalog")
layer = dbutils.widgets.get("layer").upper()
target_table = dbutils.widgets.get("target_table")

# COMMAND ----------

# DBTITLE 1,Cell 3: read config
import json

cfg_rows = (
    spark.table("transportation.meta.auto_loader_config")
    .filter(
        f"target_catalog = '{catalog}' "
        f"AND medallion_layer = '{layer}' "
        f"AND target_table = '{target_table}' "
        f"AND is_enabled = true"
    )
    .collect()
)

assert len(cfg_rows) == 1, f"Expected 1 active config row for {catalog}.{layer}.{target_table}, found {len(cfg_rows)}"
cfg = cfg_rows[0].asDict()
loader_opts = json.loads(cfg["loader_options_json"] or "{}")
rules = json.loads(cfg["validation_rules_json"] or "[]")

# COMMAND ----------

from pyspark.sql import functions as F

raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", cfg["file_format"])
    .option("cloudFiles.schemaLocation", cfg["schema_location"])
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .options(**loader_opts)
    .load(cfg["source_path"])
)


#raw_stream = (
#    spark.readStream.format("cloudFiles")
#    .option("cloudFiles.format", "csv")
#    .option("cloudFiles.schemaLocation", cfg["schema_location"])
#    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
#    .option("header", "true")
#    .load(cfg["source_path"])
#)



# COMMAND ----------

bronze_staged = (
    raw_stream
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_ingestion_date", F.to_date(F.current_timestamp()))
    .withColumn("_schema_version", F.lit(cfg["schema_version"]))
    .withColumn("_rule_version", F.lit(cfg["rule_version"]))
)

# COMMAND ----------

not_null_cols = cfg["not_null_cols"] or []
if not_null_cols:
    not_null_cond = F.lit(True)
    for col_name in not_null_cols:
        not_null_cond = not_null_cond & F.col(col_name).isNotNull()
    bronze_checked = bronze_staged.withColumn("_is_valid_core", not_null_cond)
else:
    bronze_checked = bronze_staged.withColumn("_is_valid_core", F.lit(True))

# COMMAND ----------

rule_exprs = [F.col("_is_valid_core")]
for r in rules:
    cond = F.expr(r["expr"])
    rule_exprs.append(cond)

valid_cond = rule_exprs[0]
for c in rule_exprs[1:]:
    valid_cond = valid_cond & c

#valid_stream = bronze_checked.filter(valid_cond).drop("_is_valid_core")
#quarantine_stream = bronze_checked.filter(~valid_cond).withColumn("_quarantined_at", F.current_timestamp())

# COMMAND ----------

from pyspark.sql import functions as F


def build_safe_cast_expr(col_name: str, target_type: str):
  """Returns a Column expression that cleans string formatting and safely casts via TRY_CAST."""
  cleaned = F.trim(F.regexp_replace(F.col(f"`{col_name}`").cast("string"), ",", ""))
  target_upper = target_type.strip().upper()

  # If casting to an integer type, cast via DOUBLE first so values like ' 361.00 ' don't fail
  if target_upper in {"INT", "INTEGER", "BIGINT", "LONG", "SMALLINT", "SHORT"}:
    sql_expr = (
        f"TRY_CAST(TRY_CAST(TRIM(REPLACE(CAST(`{col_name}` AS STRING), ',',"
        f" '')) AS DOUBLE) AS {target_upper})"
    )
    return F.expr(sql_expr)

  sql_expr = (
      f"TRY_CAST(TRIM(REPLACE(CAST(`{col_name}` AS STRING), ',', '')) AS"
      f" {target_type})"
  )
  return F.expr(sql_expr)


cast_cols = cfg.get("cast_cols") or {}  # e.g., {"fare_amount": "INT"}
available_cols = set(bronze_checked.columns)

bronze_casted = bronze_checked
for col_name, target_type in cast_cols.items():
  if col_name in available_cols and target_type:
    bronze_casted = bronze_casted.withColumn(
        col_name, build_safe_cast_expr(col_name, target_type)
    )


# COMMAND ----------

def extract_cast_map(df, cfg: dict) -> dict[str, str]:
  """Builds {actual_col_name: target_sql_type} from cfg metadata without hardcoding column names."""
  col_lookup = {c.lower(): c for c in df.columns}
  cast_map: dict[str, str] = {}

  expected = _parse_json_field(cfg.get("expected_schema_json"))
  if isinstance(expected, dict):
    for k, v in expected.items():
      actual = col_lookup.get(str(k).strip().lower())
      if actual and v:
        cast_map[actual] = str(v).strip()
  elif isinstance(expected, list):
    for item in expected:
      if isinstance(item, dict):
        name = item.get("name") or item.get("col") or item.get("column")
        dtype = item.get("type") or item.get("data_type")
        actual = col_lookup.get(str(name).strip().lower()) if name else None
        if actual and dtype:
          cast_map[actual] = str(dtype).strip()

  rules = _parse_json_field(cfg.get("validation_rules_json"))
  if isinstance(rules, list):
    for rule in rules:
      if not isinstance(rule, dict):
        continue
      col_name = rule.get("column") or rule.get("col") or rule.get("col_name")
      actual = (
          col_lookup.get(str(col_name).strip().lower()) if col_name else None
      )
      if not actual or actual in cast_map:
        continue
      explicit_type = rule.get("target_type") or rule.get("cast_to")
      if explicit_type:
        cast_map[actual] = str(explicit_type).strip()

  return cast_map


def apply_dynamic_casts(df, cfg: dict):
  cast_map = extract_cast_map(df, cfg)
  out = df
  for actual_col, target_type in cast_map.items():
    t_clean = target_type.strip()
    t_upper = t_clean.upper()
    if t_upper in {"INT", "INTEGER", "BIGINT", "LONG", "SMALLINT", "SHORT"}:
      expr_sql = (
          f"TRY_CAST(TRY_CAST(TRIM(REPLACE(CAST(`{actual_col}` AS STRING), ',',"
          f" '')) AS DOUBLE) AS {t_upper})"
      )
    else:
      expr_sql = (
          f"TRY_CAST(TRIM(REPLACE(CAST(`{actual_col}` AS STRING), ',', '')) AS"
          f" {t_clean})"
      )
    out = out.withColumn(actual_col, F.expr(expr_sql))
  return out


bronze_casted = apply_dynamic_casts(bronze_checked, cfg)
print("bronze_casted fare_amount type:", bronze_casted.schema["fare_amount"].dataType)

valid_stream = bronze_casted.filter(valid_cond).drop("_is_valid_core")
quarantine_stream = bronze_casted.filter(~valid_cond).withColumn("_quarantined_at", F.current_timestamp())

print("cfg keys:", list(cfg.keys()))
for k, v in cfg.items():
  if "cast" in k.lower() or "type" in k.lower() or "col" in k.lower():
    print(f"  {k}: {v}")
print("bronze_casted fare_amount type:", bronze_casted.schema["fare_amount"].dataType)
print("valid_stream fare_amount type:", valid_stream.schema["fare_amount"].dataType)
print(valid_stream.schema["fare_amount"].dataType)

# COMMAND ----------

fq_target = f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['target_table']}"
ckpt_main = f"{cfg['checkpoint_location']}/{cfg['target_table']}/valid"

valid_query = (
    valid_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", ckpt_main)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(fq_target)
)
valid_query.awaitTermination()

# COMMAND ----------

if cfg.get("quarantine_table"):
    ckpt_quar = f"{cfg['checkpoint_location']}/{cfg['target_table']}/quarantine"
    quar_query = (
        quarantine_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", ckpt_quar)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(cfg["quarantine_table"])
    )
    quar_query.awaitTermination()

# COMMAND ----------

#for prop_k, prop_v in (cfg["table_properties"] or {}).items():
#    spark.sql(f"ALTER TABLE {fq_target} SET TBLPROPERTIES ('{prop_k}' = '{prop_v}')")

#spark.sql(f"OPTIMIZE {fq_target}")

props = cfg.get("table_properties") or {}
if props:
  set_clauses = ", ".join(
      f"'{str(k).replace(chr(39), chr(39)*2)}' = '{str(v).replace(chr(39), chr(39)*2)}'"
      for k, v in props.items()
  )
  spark.sql(f"ALTER TABLE {fq_target} SET TBLPROPERTIES ({set_clauses})")

if cfg.get("run_optimize", True):
  zorder_cols = [c.strip() for c in (cfg.get("zorder_cols") or []) if c.strip()]
  if zorder_cols:
    zorder_sql = ", ".join(f"`{c}`" for c in zorder_cols)
    spark.sql(f"OPTIMIZE {fq_target} ZORDER BY ({zorder_sql})")
  else:
    spark.sql(f"OPTIMIZE {fq_target}")