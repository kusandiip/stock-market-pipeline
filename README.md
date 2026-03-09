# 📈 Stock Market Analytics Pipeline

An end-to-end data engineering pipeline built on **Databricks** using **PySpark** and **Delta Lake**, implementing the **Medallion Architecture** (Bronze → Silver → Gold) for stock market analytics.

## 🏗️ Architecture

```
Raw API Data (yfinance)
        ↓
  🥉 Bronze Layer  →  Raw Delta Table (bronze_stock_prices)
        ↓
  🥈 Silver Layer  →  Cleaned + Daily Returns (silver_stock_prices)
        ↓
  🥇 Gold Layer    →  Moving Averages + Volatility (gold_stock_analytics)
```

## 📊 Dataset

- **Tickers:** AAPL, GOOGL, MSFT, AMZN, TSLA
- **Period:** Jan 2023 – Jan 2025
- **Total Records:** ~2,500 rows
- **Source:** Yahoo Finance via `yfinance` Python library

## 🔧 Tech Stack

| Tool | Purpose |
|------|---------|
| Databricks (Community Edition) | Compute & Notebook environment |
| PySpark | Distributed data processing |
| Delta Lake | Storage format with ACID transactions |
| Python | Data ingestion & transformation |
| yfinance | Stock market data API |
| Spark SQL | Analytics queries |

## 📁 Project Structure

```
stock-market-pipeline/
│
├── 01_bronze_ingestion.py       # Fetch raw stock data → Bronze Delta table
├── 02_silver_transformation.py  # Clean data + compute daily returns → Silver table
└── 03_gold_analytics.py         # Moving averages + volatility → Gold table
```

## 🔍 Key Features

- **Bronze Layer:** Ingests raw OHLCV data for 5 tickers using yfinance API and stores as Delta table
- **Silver Layer:** Cleans data, fixes schema, computes `daily_return_pct` and `price_range` using PySpark Window functions
- **Gold Layer:** Computes 7-day & 21-day moving averages and rolling volatility metrics for trend and risk analysis

## 📈 Sample Insights (2023–2025)

| Ticker | Avg Daily Return | Best Day | Worst Day | Avg Volatility |
|--------|-----------------|----------|-----------|----------------|
| TSLA   | +0.33%          | +21.9%   | -12.3%    | 3.45           |
| AMZN   | +0.21%          | +8.3%    | -8.8%     | 1.79           |
| GOOGL  | +0.17%          | +10.2%   | -9.5%     | 1.68           |
| AAPL   | +0.15%          | +7.3%    | -4.8%     | 1.25           |
| MSFT   | +0.13%          | +7.2%    | -6.1%     | 1.34           |
