# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

df = spark.table("silver_stock_prices")

# COMMAND ----------

window_7 = Window.partitionBy("ticker").orderBy("Date").rowsBetween(-6, 0)
window_21 = Window.partitionBy("ticker").orderBy("Date").rowsBetween(-20, 0)

gold_df = df \
    .withColumn("ma_7", F.round(F.avg("Close").over(window_7), 4)) \
    .withColumn("ma_21", F.round(F.avg("Close").over(window_21), 4)) \
    .withColumn("volatility_7d", F.round(F.stddev("daily_return_pct").over(window_7), 4))

gold_df.show(5)

# COMMAND ----------

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("gold_stock_analytics")

print("Gold table saved!")

# COMMAND ----------

spark.sql("""
    SELECT ticker,
        ROUND(AVG(daily_return_pct), 4) as avg_daily_return,
        ROUND(MAX(daily_return_pct), 4) as best_day,
        ROUND(MIN(daily_return_pct), 4) as worst_day,
        ROUND(AVG(volatility_7d), 4)    as avg_volatility
    FROM gold_stock_analytics
    GROUP BY ticker
    ORDER BY avg_daily_return DESC
""").show()