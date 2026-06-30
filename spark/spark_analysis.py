"""
spark/spark_analysis.py

Part 2: Apache Spark Batch Processing
======================================
This script implements the following using PySpark:

  1. Data loading & normalization
     - Load users, products, categories, transactions from JSON
     - Handle missing values and standardize formats

  2. Batch Analysis A: Product Recommendations
     - "Users who bought X also bought Y" (market basket / co-purchase analysis)
     - Uses transaction data to find frequently co-purchased product pairs

  3. Batch Analysis B: Cohort Analysis
     - Group users by registration month
     - Track their total spending over subsequent months

  4. Spark SQL Analytics
     - Register DataFrames as temp views
     - Run SQL queries that mirror what would run against MongoDB/HBase

Run from /workspace inside the spark container:
    cd /workspace
    python3 spark/spark_analysis.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window

# -----------------------------------------------------------------------
# 0. Spark Session
# -----------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("EcommerceAnalytics")
    .master("local[*]")                          # use all available cores
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8") # keep low for local mode
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")           # suppress INFO noise
print("Spark session started:", spark.version)

# -----------------------------------------------------------------------
# 1. Data Loading & Normalization
# -----------------------------------------------------------------------
print("\n--- 1. Loading & Normalizing Data ---")

# Users
users_raw = spark.read.option("multiline", True).json("users.json")
users = (
    users_raw
    .select(
        F.col("user_id"),
        F.col("geo_data.city").alias("city"),
        F.col("geo_data.state").alias("state"),
        F.col("geo_data.country").alias("country"),
        F.to_timestamp("registration_date").alias("registration_date"),
        F.to_timestamp("last_active").alias("last_active"),
    )
    .fillna({"city": "Unknown", "state": "Unknown", "country": "Unknown"})
)
print(f"Users loaded: {users.count()} rows")

# Products
products_raw = spark.read.option("multiline", True).json("products.json")
products = (
    products_raw
    .select(
        F.col("product_id"),
        F.col("name").alias("product_name"),
        F.col("category_id"),
        F.col("base_price").cast(DoubleType()),
        F.col("current_stock").cast(IntegerType()),
        F.col("is_active"),
        F.to_timestamp("creation_date").alias("creation_date"),
    )
    .fillna({"is_active": False, "current_stock": 0})
)
print(f"Products loaded: {products.count()} rows")

# Categories
categories = spark.read.option("multiline", True).json("categories.json")
categories = categories.select(
    F.col("category_id"),
    F.col("name").alias("category_name"),
)
print(f"Categories loaded: {categories.count()} rows")

# Transactions -- items is a nested array, explode for row-level analysis
transactions_raw = spark.read.option("multiline", True).json("transactions.json")

# Normalize: fill null session_id and discount, cast types
transactions = (
    transactions_raw
    .fillna({"session_id": "no_session", "discount": 0.0})
    .withColumn("total", F.col("total").cast(DoubleType()))
    .withColumn("subtotal", F.col("subtotal").cast(DoubleType()))
    .withColumn("discount", F.col("discount").cast(DoubleType()))
    .withColumn("timestamp", F.to_timestamp("timestamp"))
)

# Exploded view: one row per transaction line item
txn_items = (
    transactions
    .select(
        "transaction_id",
        "user_id",
        "timestamp",
        "total",
        "payment_method",
        "status",
        F.explode("items").alias("item"),
    )
    .select(
        "transaction_id",
        "user_id",
        "timestamp",
        "total",
        "payment_method",
        "status",
        F.col("item.product_id").alias("product_id"),
        F.col("item.quantity").cast(IntegerType()).alias("quantity"),
        F.col("item.unit_price").cast(DoubleType()).alias("unit_price"),
        F.col("item.subtotal").cast(DoubleType()).alias("item_subtotal"),
    )
)
print(f"Transaction line items: {txn_items.count()} rows")

# -----------------------------------------------------------------------
# 2. Batch Analysis A: Co-Purchase Product Recommendations
#    "Users who bought X also bought Y"
# -----------------------------------------------------------------------
print("\n--- 2. Co-Purchase Product Recommendations ---")

# Get all products bought per transaction
products_per_txn = (
    txn_items
    .groupBy("transaction_id")
    .agg(F.collect_list("product_id").alias("products"))
    .filter(F.size("products") > 1)  # only multi-item transactions
)

# Self-join on transaction_id to get all product pairs in the same basket
pair_left = products_per_txn.select(
    "transaction_id",
    F.explode("products").alias("product_a")
)
pair_right = products_per_txn.select(
    "transaction_id",
    F.explode("products").alias("product_b")
)

co_purchases = (
    pair_left.join(pair_right, "transaction_id")
    .filter(F.col("product_a") < F.col("product_b"))  # avoid duplicates & self-pairs
    .groupBy("product_a", "product_b")
    .agg(F.count("*").alias("co_purchase_count"))
    .orderBy(F.desc("co_purchase_count"))
)

# Enrich with product names
co_purchases_named = (
    co_purchases
    .join(products.select("product_id", "product_name"), co_purchases.product_a == products.product_id)
    .withColumnRenamed("product_name", "name_a")
    .drop("product_id")
    .join(products.select("product_id", "product_name"), co_purchases.product_b == products.product_id)
    .withColumnRenamed("product_name", "name_b")
    .drop("product_id")
    .select("product_a", "name_a", "product_b", "name_b", "co_purchase_count")
    .orderBy(F.desc("co_purchase_count"))
)

print("Top 10 Most Frequently Co-Purchased Product Pairs:")
co_purchases_named.show(10, truncate=40)

# Save results
co_purchases_named.write.mode("overwrite").json("spark/output/co_purchase_recommendations")
print("Co-purchase results saved to spark/output/co_purchase_recommendations/")

# -----------------------------------------------------------------------
# 3. Batch Analysis B: Cohort Analysis
#    Group users by registration month, track spending over time
# -----------------------------------------------------------------------
print("\n--- 3. Cohort Analysis: Spending by Registration Month ---")

# Assign each user a cohort = their registration month (YYYY-MM)
user_cohorts = users.withColumn(
    "cohort_month",
    F.date_format("registration_date", "yyyy-MM")
)

# Join transactions with user cohorts
txn_with_cohort = (
    transactions
    .select("transaction_id", "user_id", "timestamp", "total")
    .join(user_cohorts.select("user_id", "cohort_month"), "user_id")
    .withColumn("purchase_month", F.date_format("timestamp", "yyyy-MM"))
)

# Aggregate: total revenue + order count per cohort per purchase month
cohort_spending = (
    txn_with_cohort
    .groupBy("cohort_month", "purchase_month")
    .agg(
        F.countDistinct("user_id").alias("active_users"),
        F.count("transaction_id").alias("num_orders"),
        F.round(F.sum("total"), 2).alias("total_revenue"),
        F.round(F.avg("total"), 2).alias("avg_order_value"),
    )
    .orderBy("cohort_month", "purchase_month")
)

print("Cohort Spending Summary (first 20 rows):")
cohort_spending.show(20, truncate=False)

# Save results
cohort_spending.write.mode("overwrite").json("spark/output/cohort_analysis")
print("Cohort analysis saved to spark/output/cohort_analysis/")

# -----------------------------------------------------------------------
# 4. Spark SQL Analytics
#    Register DataFrames as temp views, then query with SQL
# -----------------------------------------------------------------------
print("\n--- 4. Spark SQL Analytics ---")

# Register all DataFrames as SQL-queryable temp views
users.createOrReplaceTempView("users")
products.createOrReplaceTempView("products")
categories.createOrReplaceTempView("categories")
transactions.createOrReplaceTempView("transactions")
txn_items.createOrReplaceTempView("txn_items")
user_cohorts.createOrReplaceTempView("user_cohorts")

# --- SQL Query 1: Top 10 products by revenue with category info ---
# (mirrors the MongoDB product popularity aggregation pipeline from Part 1,
#  but expressed as SQL running over DataFrames)
print("\nSQL Q1: Top 10 products by revenue (with category):")
spark.sql("""
    SELECT
        ti.product_id,
        p.product_name,
        c.category_name,
        SUM(ti.quantity)       AS total_units_sold,
        ROUND(SUM(ti.item_subtotal), 2) AS total_revenue,
        COUNT(DISTINCT ti.transaction_id) AS num_orders
    FROM txn_items ti
    JOIN products p ON ti.product_id = p.product_id
    JOIN categories c ON p.category_id = c.category_id
    GROUP BY ti.product_id, p.product_name, c.category_name
    ORDER BY total_revenue DESC
    LIMIT 10
""").show(truncate=35)

# --- SQL Query 2: Revenue by category with % share ---
print("\nSQL Q2: Revenue share by category:")
spark.sql("""
    SELECT
        c.category_name,
        ROUND(SUM(ti.item_subtotal), 2)       AS category_revenue,
        COUNT(DISTINCT ti.transaction_id)      AS num_transactions,
        ROUND(
            SUM(ti.item_subtotal) * 100.0
            / SUM(SUM(ti.item_subtotal)) OVER (), 2
        ) AS revenue_pct
    FROM txn_items ti
    JOIN products p ON ti.product_id = p.product_id
    JOIN categories c ON p.category_id = c.category_id
    GROUP BY c.category_name
    ORDER BY category_revenue DESC
""").show(25, truncate=False)

# --- SQL Query 3: User segmentation by purchasing frequency ---
# (notionally mirrors a MongoDB user segmentation query)
print("\nSQL Q3: User segmentation by purchase frequency:")
spark.sql("""
    SELECT
        frequency_segment,
        COUNT(*) AS num_users,
        ROUND(AVG(total_spent), 2) AS avg_lifetime_value,
        ROUND(AVG(num_orders), 2)  AS avg_orders
    FROM (
        SELECT
            u.user_id,
            u.country,
            COUNT(DISTINCT t.transaction_id) AS num_orders,
            ROUND(SUM(t.total), 2)           AS total_spent,
            CASE
                WHEN COUNT(DISTINCT t.transaction_id) >= 10 THEN 'High (10+ orders)'
                WHEN COUNT(DISTINCT t.transaction_id) >= 5  THEN 'Medium (5-9 orders)'
                WHEN COUNT(DISTINCT t.transaction_id) >= 1  THEN 'Low (1-4 orders)'
                ELSE 'Inactive'
            END AS frequency_segment
        FROM users u
        LEFT JOIN transactions t ON u.user_id = t.user_id
        GROUP BY u.user_id, u.country
    )
    GROUP BY frequency_segment
    ORDER BY avg_lifetime_value DESC
""").show(truncate=False)

# --- SQL Query 4: Payment method breakdown by revenue ---
print("\nSQL Q4: Revenue by payment method:")
spark.sql("""
    SELECT
        payment_method,
        COUNT(*)               AS num_transactions,
        ROUND(SUM(total), 2)   AS total_revenue,
        ROUND(AVG(total), 2)   AS avg_order_value
    FROM transactions
    WHERE status = 'completed'
    GROUP BY payment_method
    ORDER BY total_revenue DESC
""").show(truncate=False)

# -----------------------------------------------------------------------
# Done
# -----------------------------------------------------------------------
print("\n=== Part 2 Complete ===")
print("Output directories:")
print("  spark/output/co_purchase_recommendations/")
print("  spark/output/cohort_analysis/")

spark.stop()
