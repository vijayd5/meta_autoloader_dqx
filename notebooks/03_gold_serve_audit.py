# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold Serving & Audit
# MAGIC Builds aggregated Gold business tables from Silver data, enforces blocking quality assertions, optimizes the target table, and logs run metrics to an audit table.

# COMMAND ----------

# DBTITLE 1,Cell 2: read config
import json

dbutils.widgets.text("catalog", "transportation")
dbutils.widgets.text("target_table", "city_daily_kpis")

catalog = dbutils.widgets.get("catalog")
target_table = dbutils.widgets.get("target_table")

cfg = (
    spark.table("transportation.meta.auto_loader_config")
    .filter(
        f"target_catalog = '{catalog}' "
        f"AND medallion_layer = 'GOLD' "
        f"AND target_table = '{target_table}' "
        f"AND is_enabled = true"
    )
    .collect()[0]
    .asDict()
)

# COMMAND ----------

silver_trips_df = spark.table(cfg["source_table"])

# COMMAND ----------

from pyspark.sql import functions as F

gold_kpis_df = (
    silver_trips_df
    .withColumn("trip_date", F.to_date("trip_start_ts"))
    .groupBy("trip_date", "city")
    .agg(
        F.count("*").alias("total_trips"),
        F.sum("fare_amount").alias("gross_revenue"),
        F.avg("fare_amount").alias("avg_fare")
    )
    .withColumn("_gold_refreshed_at", F.current_timestamp())
    .withColumn("_schema_version", F.lit(cfg["schema_version"]))
    .withColumn("_rule_version", F.lit(cfg["rule_version"]))
)

# COMMAND ----------

rules = json.loads(cfg["validation_rules_json"] or "[]")
for r in rules:
    if r.get("action") == "fail":
        bad_count = gold_kpis_df.filter(f"NOT ({r['expr']})").count()
        assert bad_count == 0, f"Gold validation failed for rule '{r['name']}': {bad_count} invalid rows"

# COMMAND ----------

fq_gold = f"{cfg['target_catalog']}.{cfg['target_schema']}.{cfg['target_table']}"

writer = gold_kpis_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
if cfg["partition_cols"]:
    writer = writer.partitionBy(*cfg["partition_cols"])
writer.saveAsTable(fq_gold)

# COMMAND ----------

spark.sql(f"OPTIMIZE {fq_gold}")

# COMMAND ----------

audit_table = f"{catalog}.gold.pipeline_run_audit"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.gold")

row_count = spark.table(fq_gold).count()
audit_df = spark.createDataFrame(
    [
        (
            cfg["config_id"],
            fq_gold,
            cfg["medallion_layer"],
            cfg["schema_version"],
            cfg["rule_version"],
            row_count,
            "SUCCESS"
        )
    ],
    schema="config_id STRING, target_table STRING, medallion_layer STRING, schema_version STRING, rule_version STRING, output_rows LONG, status STRING"
).withColumn("run_ts", F.current_timestamp())

audit_df.write.format("delta").mode("append").saveAsTable(audit_table)