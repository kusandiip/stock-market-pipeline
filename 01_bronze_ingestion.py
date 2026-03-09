# Databricks notebook source
# MAGIC %pip install yfinance

# COMMAND ----------

import yfinance as yf
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime

# COMMAND ----------

tickers = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]

all_data = []

for ticker in tickers:
    df = yf.download(ticker, start="2023-01-01", end="2025-01-01", auto_adjust=True, progress=False)
    df.columns = df.columns.get_level_values(0)  # fix multi-level columns
    df["ticker"] = ticker
    df.reset_index(inplace=True)
    all_data.append(df)

raw_df = pd.concat(all_data, ignore_index=True)
print(f"Total rows fetched: {len(raw_df)}")
print(raw_df["ticker"].value_counts())  # verify all 5 tickers ka data aaya
raw_df.head()

# COMMAND ----------

spark_df = spark.createDataFrame(raw_df)
spark_df = spark_df.withColumn("ingested_at", current_timestamp())
spark_df.printSchema()
spark_df.display()

# COMMAND ----------

spark_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("bronze_stock_prices")

print("Bronze table saved successfully!")
spark.sql("SELECT * FROM bronze_stock_prices where ticker = 'AMZN'").show()

# COMMAND ----------

spark.sql("""
    SELECT ticker, COUNT(*) as total_rows 
    FROM bronze_stock_prices 
    GROUP BY ticker 
    ORDER BY ticker
""").show()