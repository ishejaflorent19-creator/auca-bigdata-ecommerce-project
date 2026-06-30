"""
spark/integration_query.py

Part 3: Analytics Integration — Customer Lifetime Value (CLV) Estimation
=========================================================================
Business Question:
    Which users are our most valuable customers, and what behavioral and
    demographic factors predict high lifetime value?

Data Sources (multi-system integration):
    - MongoDB  → users collection (profiles, geo, registration date)
    - MongoDB  → transactions collection (purchase history, payment methods)
    - MongoDB  → sessions collection (engagement: page views, referrers,
                  conversion status) — in production this would be served
                  from HBase (user_id+reverse_timestamp row key design),
                  but for this integration demo we use the 5,000-session
                  sample loaded into MongoDB in Part 1.
    - Spark    → joins and aggregates across all three sources, computes
                  CLV score and segments users into value tiers.

Processing Steps:
    1. Load user profiles from MongoDB-sourced JSON (users.json)
    2. Load transaction history and compute per-user purchase metrics
    3. Load session data and compute per-user engagement metrics
       (notionally from HBase; practically from the MongoDB session sample)
    4. Join all three on user_id in Spark
    5. Compute CLV score and tier each user
    6. Output ranked CLV table + segment summary

Run from /workspace inside the spark container:
    cd /workspace
    python3 spark/integration_query.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("CLV_Integration")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("Spark session started for CLV Integration Query")

# -----------------------------------------------------------------------
# 1. Load User Profiles (MongoDB → users collection)
# -----------------------------------------------------------------------
print("\n[1] Loading user profiles (source: MongoDB → users collection)...")
users = (
    spark.read.option("multiline", True).json("users.json")
    .select(
        F.col("user_id"),
        F.col("geo_data.country").alias("country"),
        F.col("geo_data.city").alias("city"),
        F.to_timestamp("registration_date").alias("registration_date"),
        F.to_timestamp("last_active").alias("last_active"),
    )
    .withColumn(
        "days_since_registration",
        F.datediff(F.current_timestamp(), F.col("registration_date"))
    )
)
print(f"  Loaded {users.count()} user profiles")

# -----------------------------------------------------------------------
# 2. Compute Per-User Purchase Metrics
#    (source: MongoDB → transactions collection)
# -----------------------------------------------------------------------
print("\n[2] Computing purchase metrics (source: MongoDB → transactions)...")
transactions = (
    spark.read.option("multiline", True).json("transactions.json")
    .withColumn("total", F.col("total").cast(DoubleType()))
    .withColumn("timestamp", F.to_timestamp("timestamp"))
    .fillna({"discount": 0.0})
)

purchase_metrics = (
    transactions
    .groupBy("user_id")
    .agg(
        F.count("transaction_id").alias("num_orders"),
        F.round(F.sum("total"), 2).alias("total_spent"),
        F.round(F.avg("total"), 2).alias("avg_order_value"),
        F.round(F.sum("discount"), 2).alias("total_discounts"),
        F.max("timestamp").alias("last_purchase_date"),
        F.min("timestamp").alias("first_purchase_date"),
    )
    .withColumn(
        "days_since_last_purchase",
        F.datediff(F.current_timestamp(), F.col("last_purchase_date"))
    )
    .withColumn(
        "customer_lifespan_days",
        F.datediff(F.col("last_purchase_date"), F.col("first_purchase_date"))
    )
    # Purchase frequency: orders per month of active lifespan
    .withColumn(
        "purchase_frequency",
        F.when(
            F.col("customer_lifespan_days") > 0,
            F.round(F.col("num_orders") / (F.col("customer_lifespan_days") / 30.0), 2)
        ).otherwise(F.col("num_orders").cast(DoubleType()))
    )
)
print(f"  Computed metrics for {purchase_metrics.count()} users with purchases")

# -----------------------------------------------------------------------
# 3. Compute Per-User Engagement Metrics
#    (source: HBase → user_sessions table in production;
#     here: MongoDB sessions sample loaded in Part 1)
# -----------------------------------------------------------------------
print("\n[3] Computing engagement metrics (source: HBase/MongoDB → sessions)...")

# Load all 4 session chunk files
session_files = [
    "sessions_0.json", "sessions_1.json",
    "sessions_2.json", "sessions_3.json"
]
sessions_raw = spark.read.option("multiline", True).json(session_files)

engagement_metrics = (
    sessions_raw
    .groupBy("user_id")
    .agg(
        F.count("session_id").alias("num_sessions"),
        F.round(F.avg("duration_seconds"), 0).alias("avg_session_duration_secs"),
        F.sum(F.size("page_views")).alias("total_page_views"),
        # Conversion rate: fraction of sessions that ended in a purchase
        F.round(
            F.sum(F.when(F.col("conversion_status") == "converted", 1).otherwise(0))
            / F.count("session_id"), 3
        ).alias("conversion_rate"),
        # Referrer distribution: how often they came via each channel
        F.sum(F.when(F.col("referrer") == "search_engine", 1).otherwise(0)).alias("search_sessions"),
        F.sum(F.when(F.col("referrer") == "social", 1).otherwise(0)).alias("social_sessions"),
        F.sum(F.when(F.col("referrer") == "email", 1).otherwise(0)).alias("email_sessions"),
        F.sum(F.when(F.col("referrer") == "direct", 1).otherwise(0)).alias("direct_sessions"),
    )
)
print(f"  Computed engagement for {engagement_metrics.count()} users with sessions")

# -----------------------------------------------------------------------
# 4. Join All Three Sources & Compute CLV Score
# -----------------------------------------------------------------------
print("\n[4] Joining all sources and computing CLV score...")

clv_data = (
    users
    .join(purchase_metrics, "user_id", "left")
    .join(engagement_metrics, "user_id", "left")
    .fillna({
        "num_orders": 0,
        "total_spent": 0.0,
        "avg_order_value": 0.0,
        "num_sessions": 0,
        "conversion_rate": 0.0,
        "total_page_views": 0,
    })
)

# CLV Score formula:
#   - Total spent is the primary driver (historical revenue)
#   - Recency penalty: deduct if last purchase was >60 days ago
#   - Engagement bonus: users who browse more are more likely to return
#   - Frequency bonus: reward high purchase frequency
clv_scored = (
    clv_data
    .withColumn(
        "recency_score",
        F.when(F.col("days_since_last_purchase") <= 30, 1.0)
         .when(F.col("days_since_last_purchase") <= 60, 0.8)
         .when(F.col("days_since_last_purchase") <= 90, 0.6)
         .otherwise(0.4)
    )
    .withColumn(
        "engagement_bonus",
        F.least(F.col("num_sessions").cast(DoubleType()) * 5.0, F.lit(500.0))
    )
    .withColumn(
        "clv_score",
        F.round(
            (F.col("total_spent") * F.col("recency_score"))
            + F.col("engagement_bonus")
            + (F.col("purchase_frequency") * 100),
            2
        )
    )
    .withColumn(
        "clv_tier",
        F.when(F.col("clv_score") >= 70000, "Platinum")
         .when(F.col("clv_score") >= 50000, "Gold")
         .when(F.col("clv_score") >= 30000, "Silver")
         .when(F.col("clv_score") > 0,      "Bronze")
         .otherwise("Inactive")
    )
)

# -----------------------------------------------------------------------
# 5. Results
# -----------------------------------------------------------------------
print("\n=== Top 20 Customers by CLV Score ===")
clv_scored.select(
    "user_id", "country", "num_orders", "total_spent",
    "num_sessions", "conversion_rate", "clv_score", "clv_tier"
).orderBy(F.desc("clv_score")).show(20, truncate=False)

print("\n=== CLV Tier Distribution ===")
tier_summary = (
    clv_scored
    .groupBy("clv_tier")
    .agg(
        F.count("user_id").alias("num_users"),
        F.round(F.avg("total_spent"), 2).alias("avg_total_spent"),
        F.round(F.avg("num_orders"), 1).alias("avg_orders"),
        F.round(F.avg("conversion_rate"), 3).alias("avg_conversion_rate"),
        F.round(F.avg("clv_score"), 2).alias("avg_clv_score"),
    )
    .orderBy(F.desc("avg_clv_score"))
)
tier_summary.show(truncate=False)

print("\n=== CLV by Country (Top 10) ===")
clv_scored.groupBy("country").agg(
    F.count("user_id").alias("num_users"),
    F.round(F.avg("clv_score"), 2).alias("avg_clv_score"),
    F.round(F.sum("total_spent"), 2).alias("total_revenue"),
).orderBy(F.desc("total_revenue")).show(10, truncate=False)

# Save for use in Part 4 visualizations
clv_scored.select(
    "user_id", "country", "city", "num_orders", "total_spent",
    "avg_order_value", "num_sessions", "conversion_rate",
    "clv_score", "clv_tier", "days_since_registration"
).write.mode("overwrite").json("spark/output/clv_results")

tier_summary.write.mode("overwrite").json("spark/output/clv_tier_summary")

print("\n=== Part 3 Integration Complete ===")
print("Output: spark/output/clv_results/")
print("Output: spark/output/clv_tier_summary/")

spark.stop()
