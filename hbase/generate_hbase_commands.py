"""
hbase/generate_hbase_commands.py

Generates HBase shell command files from the generated e-commerce dataset:
  - create_tables.txt        : table + column family creation
  - load_user_sessions.txt   : put commands for a representative subset of
                                session data, row key = user_id_<reverse_ts>
  - load_product_metrics.txt : put commands for daily product performance
                                metrics (views + purchases), row key =
                                product_id_YYYY-MM-DD
  - sample_queries.txt       : example get/scan queries to demonstrate
                                retrieval patterns

Run from /workspace inside the spark container (needs the dataset JSON
files in the current directory):
    python3 hbase/generate_hbase_commands.py

Then, from your Windows host (NOT inside a container), copy the generated
files out of the spark container and pipe them into the hbase container's
shell. See the printed instructions at the end of this script's output.
"""

import json
import datetime
from collections import defaultdict

SESSION_FILES = ["sessions_0.json", "sessions_1.json", "sessions_2.json", "sessions_3.json"]
TRANSACTIONS_FILE = "transactions.json"

# How much data to actually load into HBase. Loading everything via shell
# `put` commands is impractical (300k+ commands would take a long time to
# execute one by one) -- a representative subset is what the brief asks for.
MAX_SESSIONS_TO_LOAD = 3000
MAX_PRODUCTS_FOR_METRICS = 30  # top N products by transaction volume

REVERSE_TS_BASE = 9999999999999  # larger than any realistic epoch-ms value


def load_json(path):
    with open(path) as f:
        return json.load(f)


def epoch_ms(iso_timestamp):
    dt = datetime.datetime.fromisoformat(iso_timestamp)
    return int(dt.timestamp() * 1000)


def reverse_timestamp(iso_timestamp):
    return REVERSE_TS_BASE - epoch_ms(iso_timestamp)


def esc(value):
    """Escape a value for safe embedding inside a single-quoted HBase shell string."""
    if value is None:
        return ""
    s = str(value)
    return s.replace("'", "\\'")


# ----------------------------------------------------------------------
# 1. Table creation
# ----------------------------------------------------------------------
def write_create_tables():
    lines = [
        "create 'user_sessions', 'details'",
        "create 'product_metrics', 'metrics'",
        "list",
    ]
    with open("create_tables.txt", "w") as f:
        f.write("\n".join(lines) + "\n")
    print("Wrote create_tables.txt")


# ----------------------------------------------------------------------
# 2. User sessions loading (row key: user_id_<reverse_timestamp>)
# ----------------------------------------------------------------------
def write_user_sessions():
    loaded = 0
    puts = []
    for path in SESSION_FILES:
        if loaded >= MAX_SESSIONS_TO_LOAD:
            break
        sessions = load_json(path)
        for s in sessions:
            if loaded >= MAX_SESSIONS_TO_LOAD:
                break
            row_key = f"{s['user_id']}_{reverse_timestamp(s['start_time'])}"
            fields = {
                "user_id": s["user_id"],
                "session_id": s["session_id"],
                "start_time": s["start_time"],
                "end_time": s["end_time"],
                "duration_seconds": s["duration_seconds"],
                "device_type": s["device_profile"]["type"],
                "browser": s["device_profile"]["browser"],
                "referrer": s["referrer"],
                "conversion_status": s["conversion_status"],
                "page_view_count": len(s["page_views"]),
                "viewed_products": ",".join(s["viewed_products"][:10]),  # cap to keep cell size sane
            }
            for col, val in fields.items():
                puts.append(
                    f"put 'user_sessions', '{esc(row_key)}', 'details:{col}', '{esc(val)}'"
                )
            loaded += 1

    with open("load_user_sessions.txt", "w") as f:
        f.write("\n".join(puts) + "\n")
    print(f"Wrote load_user_sessions.txt ({loaded} sessions, {len(puts)} put commands)")
    return loaded


# ----------------------------------------------------------------------
# 3. Product daily metrics (row key: product_id_YYYY-MM-DD)
# ----------------------------------------------------------------------
def compute_top_products(transactions, top_n):
    revenue_by_product = defaultdict(float)
    for txn in transactions:
        for item in txn["items"]:
            revenue_by_product[item["product_id"]] += item["subtotal"]
    ranked = sorted(revenue_by_product.items(), key=lambda kv: kv[1], reverse=True)
    return set(pid for pid, _ in ranked[:top_n])


def write_product_metrics(transactions, top_product_ids):
    # views per product per day, from sessions' page_views
    views = defaultdict(int)
    for path in SESSION_FILES:
        sessions = load_json(path)
        for s in sessions:
            for pv in s["page_views"]:
                pid = pv.get("product_id")
                if pid and pid in top_product_ids:
                    day = pv["timestamp"][:10]  # YYYY-MM-DD
                    views[(pid, day)] += 1

    # purchases/units/revenue per product per day, from transactions
    purchases = defaultdict(int)
    units = defaultdict(int)
    revenue = defaultdict(float)
    for txn in transactions:
        day = txn["timestamp"][:10]
        for item in txn["items"]:
            pid = item["product_id"]
            if pid in top_product_ids:
                key = (pid, day)
                purchases[key] += 1
                units[key] += item["quantity"]
                revenue[key] += item["subtotal"]

    all_keys = set(views.keys()) | set(purchases.keys())
    puts = []
    for pid, day in sorted(all_keys):
        row_key = f"{pid}_{day}"
        fields = {
            "views": views.get((pid, day), 0),
            "purchases": purchases.get((pid, day), 0),
            "units_sold": units.get((pid, day), 0),
            "revenue": round(revenue.get((pid, day), 0.0), 2),
        }
        for col, val in fields.items():
            puts.append(
                f"put 'product_metrics', '{esc(row_key)}', 'metrics:{col}', '{esc(val)}'"
            )

    with open("load_product_metrics.txt", "w") as f:
        f.write("\n".join(puts) + "\n")
    print(f"Wrote load_product_metrics.txt ({len(all_keys)} product-day rows, {len(puts)} put commands)")


# ----------------------------------------------------------------------
# 4. Sample queries for the report
# ----------------------------------------------------------------------
def write_sample_queries(example_user_id, example_product_id):
    lines = [
        "# Retrieve all sessions for a specific user (most recent first,",
        "# thanks to the reverse-timestamp row key suffix):",
        f"scan 'user_sessions', {{ROWPREFIXFILTER => '{example_user_id}_'}}",
        "",
        "# Retrieve a single session row directly if you know the full row key:",
        "# get 'user_sessions', '<row_key>'",
        "",
        "# Retrieve all daily metrics for a specific product (time-range scan):",
        f"scan 'product_metrics', {{ROWPREFIXFILTER => '{example_product_id}_'}}",
        "",
        "# Retrieve metrics for a product within a specific date range:",
        f"scan 'product_metrics', {{STARTROW => '{example_product_id}_2026-01-01', STOPROW => '{example_product_id}_2026-02-01'}}",
        "",
        "# Count total rows loaded:",
        "count 'user_sessions'",
        "count 'product_metrics'",
    ]
    with open("sample_queries.txt", "w") as f:
        f.write("\n".join(lines) + "\n")
    print("Wrote sample_queries.txt")


def main():
    write_create_tables()
    n_sessions = write_user_sessions()

    transactions = load_json(TRANSACTIONS_FILE)
    top_products = compute_top_products(transactions, MAX_PRODUCTS_FOR_METRICS)
    write_product_metrics(transactions, top_products)

    # Pick one real user_id and product_id from the data for the sample queries doc
    sample_users = load_json("users.json")
    example_user_id = sample_users[0]["user_id"]
    example_product_id = sorted(top_products)[0]
    write_sample_queries(example_user_id, example_product_id)

    print(
        "\nAll HBase command files written to current directory:\n"
        "  create_tables.txt\n"
        "  load_user_sessions.txt\n"
        "  load_product_metrics.txt\n"
        "  sample_queries.txt\n"
    )


if __name__ == "__main__":
    main()
