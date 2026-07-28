# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold — Star Schema & Marts
# MAGIC Builds the dimensional model consumed by BI: `dim_customers`, `dim_products`,
# MAGIC `fct_orders`, and an aggregated `daily_revenue` mart.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("silver_path", "/mnt/lakehouse/silver")
dbutils.widgets.text("gold_path", "/mnt/lakehouse/gold")
silver_path = dbutils.widgets.get("silver_path")
gold_path = dbutils.widgets.get("gold_path")

def write_gold(df, name: str):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{gold_path}/{name}")
    print(f"🥇 gold.{name}: {df.count()} rows")

# COMMAND ----------

customers = spark.read.format("delta").load(f"{silver_path}/customers")
products = spark.read.format("delta").load(f"{silver_path}/products")
orders = spark.read.format("delta").load(f"{silver_path}/orders")

# Dimensions
write_gold(customers.select("customer_id", "full_name", "email", "country", "signup_date"),
           "dim_customers")

write_gold(products.withColumn("unit_margin_amount",
                               F.round(F.col("list_price_amount") - F.col("cost_amount"), 2)),
           "dim_products")

# Fact (grain: one row per order line) with gross margin
fct = (
    orders.join(products.select("product_id", "cost_amount"), "product_id", "left")
    .withColumn("gross_margin_amount",
                F.round((F.col("unit_price") - F.col("cost_amount")) * F.col("quantity"), 2))
    .select("order_id", "customer_id", "product_id", "order_date",
            "quantity", "unit_price", "order_amount", "gross_margin_amount")
)
write_gold(fct, "fct_orders")

# Aggregated mart
daily = (
    fct.groupBy("order_date")
    .agg(F.countDistinct("order_id").alias("orders_count"),
         F.sum("quantity").alias("units_sold"),
         F.round(F.sum("order_amount"), 2).alias("revenue_amount"),
         F.round(F.sum("gross_margin_amount"), 2).alias("gross_margin_amount"))
    .orderBy("order_date")
)
write_gold(daily, "daily_revenue")

# COMMAND ----------

dbutils.notebook.exit("gold_ok")
