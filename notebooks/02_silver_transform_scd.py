# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver Transform & SCD
# MAGIC Cleanses Bronze records, enforces Silver business rules, deduplicates by natural key and sequence column, and applies SCD Type 1 or SCD Type 2 updates.
# MAGIC
# MAGIC final_silver built from unchanged , expired, new_or_changed ) after removing bad rows for quarantine.. this is the core of silver layer
# MAGIC
# MAGIC when table has lots of column of the biz_columns to keep track of the change required then hash column is used
# MAGIC
# MAGIC bad rows are away to qurantine

# COMMAND ----------

# DBTITLE 1,Cell 2: read config
import json

dbutils.widgets.text("catalog", "transportation")
dbutils.widgets.text("target_table", "dim_drivers")

catalog = dbutils.widgets.get("catalog")
target_table = dbutils.widgets.get("target_table")

cfg = (
    spark.table("transportation.meta.auto_loader_config")
    .filter(
        f"target_catalog = '{catalog}' "
        f"AND medallion_layer = 'SILVER' "
        f"AND target_table = '{target_table}' "
        f"AND is_enabled = true"
    )
    .collect()[0]
    .asDict()
)

# COMMAND ----------

#src_df = spark.table(cfg["source_table"])
src_df = spark.table(f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['source_table']}")

# COMMAND ----------

from pyspark.sql import functions as F

cleaned_df = src_df
for field in cleaned_df.schema.fields:
    if field.dataType.simpleString() == "string":
        cleaned_df = cleaned_df.withColumn(field.name, F.trim(F.col(field.name)))

#FOR FUTURE USE
#from pyspark.sql import functions as F
#type_casts = {
#    "fare_amount": "decimal(12,2)",
#    "trip_distance": "decimal(10,3)",
#}

#for col_name, spark_type in type_casts.items():
#  if col_name in cleaned_df.columns:
#    cleaned_df = cleaned_df.withColumn(col_name, F.col(col_name).cast(spark_type))

# COMMAND ----------

rules = json.loads(cfg["validation_rules_json"] or "[]")
silver_valid_df = cleaned_df
silver_bad_df = cleaned_df.limit(0)

for r in rules:
    cond = F.expr(r["expr"])
    if r.get("action") == "quarantine":
        silver_bad_df = silver_bad_df.unionByName(silver_valid_df.filter(~cond), allowMissingColumns=True)
        silver_valid_df = silver_valid_df.filter(cond)
    elif r.get("action") == "drop":
        silver_valid_df = silver_valid_df.filter(cond)

# COMMAND ----------

from pyspark.sql.window import Window

dedup_keys = cfg["unique_key_cols"] or cfg["primary_key_cols"]
seq_col = cfg["sequence_by_col"] or "_ingested_at"

win_spec = Window.partitionBy(*dedup_keys).orderBy(F.col(seq_col).desc())
dedup_df = (
    silver_valid_df
    .withColumn("_rn", F.row_number().over(win_spec))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("_silver_updated_at", F.current_timestamp())
    .withColumn("_rule_version", F.lit(cfg["rule_version"]))
)

# COMMAND ----------

fq_silver = f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['target_table']}"
scd_type = (cfg["scd_type"] or "SCD1").upper()

if not spark.catalog.tableExists(fq_silver):
    init_df = dedup_df
    if scd_type == "SCD2":
        init_df = (
            init_df
            .withColumn(cfg["effective_start_col"] or "effective_from", F.col(seq_col).cast("timestamp"))
            .withColumn(cfg["effective_end_col"] or "effective_to", F.lit(None).cast("timestamp"))
            .withColumn(cfg["is_current_col"] or "is_current", F.lit(True))
        )
    writer = init_df.write.format("delta")
    if cfg["partition_cols"]:
        writer = writer.partitionBy(*cfg["partition_cols"])
    writer.saveAsTable(fq_silver)

# COMMAND ----------

from delta.tables import DeltaTable

if scd_type == "SCD1":
    target_dt = DeltaTable.forName(spark, fq_silver)
    merge_cond = " AND ".join([f"t.{k} = s.{k}" for k in dedup_keys])
    (
        target_dt.alias("t")
        .merge(dedup_df.alias("s"), merge_cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

if scd_type == "SCD2":
    eff_start = cfg["effective_start_col"] or "effective_from"
    eff_end = cfg["effective_end_col"] or "effective_to"
    is_curr = cfg["is_current_col"] or "is_current"
    tracked = cfg["scd_tracked_cols"] or [c for c in dedup_df.columns if c not in dedup_keys]

    curr_df = spark.table(fq_silver).filter(F.col(is_curr) == True)
    biz_key = dedup_keys[0]

    joined = dedup_df.alias("src").join(curr_df.alias("cur"), on=biz_key, how="left")
    changed_expr = F.lit(False)
    for col_name in tracked:
        changed_expr = changed_expr | F.col(f"src.{col_name}").isDistinctFrom(F.col(f"cur.{col_name}"))

    new_or_changed = (
        joined.filter(F.col(f"cur.{biz_key}").isNull() | changed_expr)
        .select("src.*")
        .withColumn(eff_start, F.col(seq_col).cast("timestamp"))
        .withColumn(eff_end, F.lit(None).cast("timestamp"))
        .withColumn(is_curr, F.lit(True))
    )

    expired_rows = (
        joined.filter(F.col(f"cur.{biz_key}").isNotNull() & changed_expr)
        .select("cur.*")
        .withColumn(eff_end, F.current_timestamp())
        .withColumn(is_curr, F.lit(False))
    )

    unchanged_rows = joined.filter(F.col(f"cur.{biz_key}").isNotNull() & (~changed_expr)).select("cur.*")

    final_silver = (
        unchanged_rows
        .unionByName(expired_rows, allowMissingColumns=True)
        .unionByName(new_or_changed, allowMissingColumns=True)
    )
    final_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq_silver)

# COMMAND ----------

if cfg.get("quarantine_table") and silver_bad_df.limit(1).count() > 0:
    silver_bad_df.withColumn("_quarantined_at", F.current_timestamp()).write.format("delta").mode("append").saveAsTable(cfg["quarantine_table"])

spark.sql(f"OPTIMIZE {fq_silver}")