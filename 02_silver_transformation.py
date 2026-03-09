# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.table("bronze_stock_prices")
df.printSchema()

# COMMAND ----------

# Window - har ticker ke liye date wise sort
window = Window.partitionBy("ticker").orderBy("Date")

silver_df = df \
    .withColumn("Date", F.to_date("Date")) \
    .withColumn("prev_close", F.lag("Close", 1).over(window)) \
    .withColumn("daily_return_pct", 
        F.round(((F.col("Close") - F.col("prev_close")) / F.col("prev_close")) * 100, 4)) \
    .withColumn("price_range", F.round(F.col("High") - F.col("Low"), 4)) \
    .dropna(subset=["prev_close"]) \
    .select("Date", "ticker", "Open", "High", "Low", "Close", 
            "Volume", "daily_return_pct", "price_range")

silver_df.show(5)

# COMMAND ----------

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("silver_stock_prices")

print("Silver table saved!")
print(f"Total rows: {silver_df.count()}")

# COMMAND ----------

