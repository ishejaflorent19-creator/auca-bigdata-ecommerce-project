# AUCA Big Data Analytics Final Project
### Distributed Multi-Model Analytics for E-commerce Data

**Author:** Ishejaflorent
**Course:** Big Data Analytics, AUCA
**Date:** June 2026

## Overview

This project implements a multi-model analytics system for a synthetic e-commerce platform, combining three complementary big data technologies:

- **MongoDB** (document model) — product catalog, user profiles, transactions
- **HBase** (wide-column model) — time-series session and product performance data
- **Apache Spark** (distributed processing) — batch processing, recommendations, cohort analysis, and Spark SQL analytics

The project also includes an integrated analytics workflow combining all three systems, and a set of visualizations summarizing key business insights.

## Repository Structure

```
.
├── dataset/              # Synthetic data generator (Faker-based)
│   └── dataset_generator.py
├── mongodb/              # MongoDB loading scripts and aggregation queries
│   └── load_and_query_mongo.py
├── hbase/                # HBase schema creation and query scripts
│   ├── create_tables
│   ├── generate_hbase_commands.py
│   ├── load_product_metrics
│   ├── load_user_sessions
│   └── sample_queries
├── spark/                # Spark batch processing and SQL analytics
│   └── spark_analysis.py
├── app/                  # Integrated cross-database analytical queries
│   └── integration_query.py
├── visualizations/       # Chart generation script and output images
│   ├── visualizations.py
│   ├── chart1_top_products.png
│   ├── chart2_revenue_by_category.png
│   └── chart3_clv_tiers.png
├── report/               # Technical report (PDF)
├── docker-compose.yml    # Docker setup for MongoDB/HBase services
└── README.md
```

> **Note on data files:** The generated dataset (`users.json`, `products.json`, `categories.json`, `sessions_*.json`, `transactions.json`) is **not included** in this repository due to size (~50MB+). Regenerate it locally using the steps below.

## Prerequisites

- Python 3.9+
- Docker and Docker Compose (for MongoDB and HBase)
- Apache Spark (PySpark)

Install Python dependencies:

```bash
pip install faker pandas pymongo pyspark matplotlib seaborn
```

## Setup & Reproduction Steps

### 1. Generate the dataset

```bash
cd dataset
python dataset_generator.py
```

This produces `users.json`, `categories.json`, `products.json`, `sessions_*.json`, and `transactions.json` in the project root.

### 2. Start MongoDB and HBase via Docker

```bash
docker-compose up -d
```

### 3. Load data and run MongoDB aggregation queries

```bash
cd mongodb
python load_and_query_mongo.py
```

This loads the product catalog, user profiles, and transactions into MongoDB and runs the two aggregation pipelines (product popularity and revenue analytics).

### 4. Create HBase tables and load session data

```bash
cd hbase
python generate_hbase_commands.py   # generates HBase shell commands for table creation
# Run the generated commands in the HBase shell, then:
python load_user_sessions
python load_product_metrics
```

Sample queries for retrieving a user's session history are in `sample_queries`.

### 5. Run Spark batch processing and SQL analytics

```bash
cd spark
python spark_analysis.py
```

This performs data cleaning, builds product affinity indicators ("frequently bought/viewed together"), runs cohort analysis on user purchasing patterns, and executes Spark SQL queries across the dataset.

### 6. Run the integrated analytical query

```bash
cd app
python integration_query.py
```

This combines user profile and transaction data (MongoDB) with session engagement metrics (HBase) to estimate Customer Lifetime Value (CLV) tiers.

### 7. Generate visualizations

```bash
cd visualizations
python visualizations.py
```

Outputs:
- `chart1_top_products.png` — Top-selling and most-viewed products
- `chart2_revenue_by_category.png` — Revenue breakdown by product category
- `chart3_clv_tiers.png` — Customer distribution across CLV tiers

## Key Analytical Findings

See `report/` for the full Technical Report, including methodology, data modeling justifications, scalability discussion, and detailed business insights.

## Technology Choices Summary

| Data Type | Storage | Why |
|---|---|---|
| Product catalog, user profiles, transactions | MongoDB | Flexible document model suits nested/embedded structures (line items, price history) |
| Session/page-view event streams, product performance over time | HBase | Wide-column model efficient for time-series, sparse, high-volume data with row-key scans |
| Cross-source joins, recommendations, cohort analysis | Apache Spark | Distributed processing for large-scale batch jobs and complex aggregations |

## Limitations & Future Work

See the "Limitations and Future Work" section of the Technical Report for a discussion of current constraints (e.g., simplified HBase setup, synthetic data limitations) and potential extensions (real-time streaming, production-scale deployment).
