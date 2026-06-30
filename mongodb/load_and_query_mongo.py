"""
mongodb/load_and_query_mongo.py

Loads the generated e-commerce dataset (users, categories, products,
transactions) into MongoDB, with light denormalization to support fast
analytical queries, then runs two required aggregation pipelines:

  1. Product popularity analysis (top-selling products by quantity)
  2. Revenue analytics (total revenue by category)

Run from /workspace inside the spark container:
    python3 load_and_query_mongo.py
"""

import json
from collections import defaultdict
from pymongo import MongoClient, UpdateOne

# --- Connection ---
# "mongodb" resolves via the Docker Compose network (service name = hostname)
client = MongoClient("mongodb://mongodb:27017/")
db = client["ecommerce"]

USERS_FILE = "users.json"
CATEGORIES_FILE = "categories.json"
PRODUCTS_FILE = "products.json"
TRANSACTIONS_FILE = "transactions.json"
SESSION_FILES = ["sessions_0.json", "sessions_1.json", "sessions_2.json", "sessions_3.json"]


def load_json(path):
    with open(path) as f:
        return json.load(f)


def reset_collections():
    """Drop existing collections so this script is safely re-runnable."""
    for name in ["users", "products", "categories", "transactions", "sessions"]:
        db[name].drop()
    print("Dropped existing collections (clean reload).")


def build_purchase_summary(transactions):
    """
    Pre-compute per-user purchase summary (total spent, order count,
    last purchase date) so we can embed it directly into the user
    document -- this is the kind of "frequently accessed, summarized"
    data MongoDB's document model is good at serving without a join.
    """
    summary = defaultdict(lambda: {"total_spent": 0.0, "order_count": 0, "last_purchase": None})
    for txn in transactions:
        uid = txn["user_id"]
        summary[uid]["total_spent"] += txn["total"]
        summary[uid]["order_count"] += 1
        ts = txn["timestamp"]
        if summary[uid]["last_purchase"] is None or ts > summary[uid]["last_purchase"]:
            summary[uid]["last_purchase"] = ts
    return summary


def load_categories(categories):
    if categories:
        db["categories"].insert_many(categories)
    print(f"Loaded {len(categories)} categories.")
    # category_id -> name lookup, used to denormalize into products
    return {c["category_id"]: c["name"] for c in categories}


def load_products(products, category_lookup):
    """Embed category_name directly on each product document so product
    listing / popularity queries don't need a $lookup against categories."""
    docs = []
    for p in products:
        doc = dict(p)
        doc["category_name"] = category_lookup.get(p["category_id"], "Unknown")
        docs.append(doc)
    if docs:
        db["products"].insert_many(docs)
    print(f"Loaded {len(docs)} products.")


def load_users(users, purchase_summary):
    """Embed a summarized purchase_history block per user -- avoids
    re-aggregating transactions every time we need a user's lifetime
    value or order count."""
    docs = []
    for u in users:
        doc = dict(u)
        s = purchase_summary.get(u["user_id"], {"total_spent": 0.0, "order_count": 0, "last_purchase": None})
        doc["purchase_summary"] = {
            "total_spent": round(s["total_spent"], 2),
            "order_count": s["order_count"],
            "last_purchase": s["last_purchase"],
        }
        docs.append(doc)
    if docs:
        db["users"].insert_many(docs)
    print(f"Loaded {len(docs)} users (with embedded purchase summaries).")


def load_transactions(transactions):
    # Transactions already embed their line items array -- load as-is.
    if transactions:
        db["transactions"].insert_many(transactions)
    print(f"Loaded {len(transactions)} transactions.")


def load_sessions_sample(max_sessions=5000):
    """
    Load a representative subset of sessions into MongoDB too, so the
    funnel/engagement integration query in Part 3 has session data
    available without requiring HBase to be queried for every demo run.
    (Full session volume is the dataset HBase is designed to own --
    see HBase loading script.)
    """
    loaded = 0
    for path in SESSION_FILES:
        if loaded >= max_sessions:
            break
        chunk = load_json(path)
        remaining = max_sessions - loaded
        to_insert = chunk[:remaining]
        if to_insert:
            db["sessions"].insert_many(to_insert)
            loaded += len(to_insert)
    print(f"Loaded {loaded} sample session documents into MongoDB.")


def create_indexes():
    db["transactions"].create_index("user_id")
    db["transactions"].create_index("items.product_id")
    db["products"].create_index("category_id")
    db["users"].create_index("user_id", unique=True)
    db["sessions"].create_index("user_id")
    print("Created supporting indexes.")


# ----------------------------------------------------------------------
# Aggregation Pipeline 1: Product Popularity (top-selling by quantity)
# ----------------------------------------------------------------------
def aggregation_product_popularity(limit=10):
    pipeline = [
        {"$unwind": "$items"},
        {
            "$group": {
                "_id": "$items.product_id",
                "total_quantity_sold": {"$sum": "$items.quantity"},
                "total_revenue": {"$sum": "$items.subtotal"},
                "num_orders": {"$sum": 1},
            }
        },
        {"$sort": {"total_quantity_sold": -1}},
        {"$limit": limit},
        {
            "$lookup": {
                "from": "products",
                "localField": "_id",
                "foreignField": "product_id",
                "as": "product_info",
            }
        },
        {"$unwind": {"path": "$product_info", "preserveNullAndEmptyArrays": True}},
        {
            "$project": {
                "_id": 0,
                "product_id": "$_id",
                "product_name": "$product_info.name",
                "category_name": "$product_info.category_name",
                "total_quantity_sold": 1,
                "total_revenue": {"$round": ["$total_revenue", 2]},
                "num_orders": 1,
            }
        },
    ]
    results = list(db["transactions"].aggregate(pipeline))
    print(f"\n=== Top {limit} Products by Quantity Sold ===")
    for r in results:
        print(
            f"  {r['product_id']:<12} {str(r.get('product_name'))[:35]:<35} "
            f"qty={r['total_quantity_sold']:<6} revenue=${r['total_revenue']:<10} "
            f"category={r.get('category_name')}"
        )
    return results


# ----------------------------------------------------------------------
# Aggregation Pipeline 2: Revenue by Category
# ----------------------------------------------------------------------
def aggregation_revenue_by_category():
    pipeline = [
        {"$unwind": "$items"},
        {
            "$lookup": {
                "from": "products",
                "localField": "items.product_id",
                "foreignField": "product_id",
                "as": "product_info",
            }
        },
        {"$unwind": {"path": "$product_info", "preserveNullAndEmptyArrays": True}},
        {
            "$group": {
                "_id": {
                    "category_id": "$product_info.category_id",
                    "category_name": "$product_info.category_name",
                },
                "total_revenue": {"$sum": "$items.subtotal"},
                "units_sold": {"$sum": "$items.quantity"},
                "num_transactions": {"$sum": 1},
            }
        },
        {"$sort": {"total_revenue": -1}},
        {
            "$project": {
                "_id": 0,
                "category_id": "$_id.category_id",
                "category_name": "$_id.category_name",
                "total_revenue": {"$round": ["$total_revenue", 2]},
                "units_sold": 1,
                "num_transactions": 1,
            }
        },
    ]
    results = list(db["transactions"].aggregate(pipeline))
    print("\n=== Revenue by Category ===")
    for r in results:
        print(
            f"  {str(r.get('category_id')):<10} {str(r.get('category_name'))[:30]:<30} "
            f"revenue=${r['total_revenue']:<12} units={r['units_sold']:<8} txns={r['num_transactions']}"
        )
    return results


def main():
    reset_collections()

    categories = load_json(CATEGORIES_FILE)
    products = load_json(PRODUCTS_FILE)
    users = load_json(USERS_FILE)
    transactions = load_json(TRANSACTIONS_FILE)

    category_lookup = load_categories(categories)
    load_products(products, category_lookup)

    purchase_summary = build_purchase_summary(transactions)
    load_users(users, purchase_summary)

    load_transactions(transactions)
    load_sessions_sample(max_sessions=5000)

    create_indexes()

    aggregation_product_popularity(limit=10)
    aggregation_revenue_by_category()

    print("\nDone. Collections in 'ecommerce' database:", db.list_collection_names())


if __name__ == "__main__":
    main()
