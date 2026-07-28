# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — Cleanse & Conform
# MAGIC Deduplicates, enforces types/quality rules, and upserts into Silver with an idempotent
# MAGIC Delta `MERGE`. Invalid rows (cancelled/returned orders, negative amounts) are filtered out.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("bronze_path", "/mnt/lakehouse/bronze")
dbutils.widgets.text("silver_path", "/mnt/lakehouse/silver")
bronze_path = dbutils.widgets.get("bronze_path")
silver_path = dbutils.widgets.get("silver_path")

# COMMAND ----------

def upsert(df, path: str, keys: list[str]):
    """Idempotent Delta MERGE on business keys (safe to re-run)."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        return
    tgt = DeltaTable.forPath(spark, path)
    cond = " AND ".join([f"t.{k} = s.{k}" for k in keys])
    (
        tgt.alias("t")
        .merge(df.alias("s"), cond)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# COMMAND ----------

# Customers: dedup on customer_id, normalize email
customers = (
    spark.read.format("delta").load(f"{bronze_path}/customers")
    .withColumn("email", F.lower(F.trim("email")))
    .dropDuplicates(["customer_id"])
    .select("customer_id", "first_name", "last_name",
            F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
            "email", "country", F.to_date("signup_date").alias("signup_date"))
)
upsert(customers, f"{silver_path}/customers", ["customer_id"])

# Products: cents -> currency units
products = (
    spark.read.format("delta").load(f"{bronze_path}/products")
    .dropDuplicates(["product_id"])
    .withColumn("cost_amount", F.round(F.col("cost_cents") / 100, 2))
    .withColumn("list_price_amount", F.round(F.col("price_cents") / 100, 2))
    .select("product_id", "product_name", "category", "cost_amount", "list_price_amount")
)
upsert(products, f"{silver_path}/products", ["product_id"])

# Orders: keep only valid, completed transactions
orders = (
    spark.read.format("delta").load(f"{bronze_path}/orders")
    .dropDuplicates(["order_id"])
    .filter(F.col("status") == "completed")
    .filter(F.col("quantity") > 0)
    .withColumn("unit_price", F.round(F.col("unit_price_cents") / 100, 2))
    .withColumn("order_amount", F.round(F.col("unit_price_cents") / 100 * F.col("quantity"), 2))
    .select("order_id", "customer_id", "product_id",
            F.to_date("order_date").alias("order_date"),
            "quantity", "unit_price", "order_amount", "status")
)
upsert(orders, f"{silver_path}/orders", ["order_id"])

print("🥈 silver upserts complete")

# COMMAND ----------

dbutils.notebook.exit("silver_ok")
