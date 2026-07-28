# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — Raw Ingestion
# MAGIC Loads raw source files as-is into Delta Bronze tables (append-only, schema-on-read).
# MAGIC Bronze preserves the source faithfully and adds ingestion metadata for lineage/audit.

# COMMAND ----------

from pyspark.sql import functions as F

# Parameters (wired from ADF / Databricks Job)
dbutils.widgets.text("source_path", "/mnt/landing/retail")
dbutils.widgets.text("bronze_path", "/mnt/lakehouse/bronze")
source_path = dbutils.widgets.get("source_path")
bronze_path = dbutils.widgets.get("bronze_path")

ENTITIES = ["customers", "orders", "products"]

# COMMAND ----------

def ingest_bronze(entity: str) -> int:
    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(f"{source_path}/{entity}.csv")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(f"{bronze_path}/{entity}")
    )
    return df.count()

for e in ENTITIES:
    n = ingest_bronze(e)
    print(f"🥉 bronze.{e}: appended {n} rows")

# COMMAND ----------

dbutils.notebook.exit("bronze_ok")
