"""
spark/visualizations.py

Part 4: Visualization & Insights
=================================
Produces 4 charts saved to spark/output/charts/:

  1. Top 10 Products by Revenue (horizontal bar chart)
  2. Revenue Share by Category (pie chart)
  3. CLV Tier Distribution — users and avg spend (grouped bar)
  4. Revenue by Payment Method (bar chart)

Reads directly from the JSON files in /workspace (dataset + Spark outputs).
Run from /workspace inside the spark container:
    cd /workspace
    python3 spark/visualizations.py
"""

import json
import os
import glob
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")  # non-interactive backend (no display needed)
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

OUTPUT_DIR = "spark/output/charts"
os.makedirs(OUTPUT_DIR, exist_ok=True)


def load_json(path):
    with open(path) as f:
        return json.load(f)


def load_spark_json_dir(directory):
    """Load all part-*.json files written by Spark's .write.json()"""
    records = []
    for path in glob.glob(f"{directory}/part-*.json"):
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return records


# -----------------------------------------------------------------------
# Shared style
# -----------------------------------------------------------------------
plt.rcParams.update({
    "figure.facecolor": "#f8f9fa",
    "axes.facecolor": "#ffffff",
    "axes.grid": True,
    "grid.alpha": 0.4,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "font.size": 11,
})

COLORS = [
    "#2196F3", "#4CAF50", "#FF9800", "#E91E63",
    "#9C27B0", "#00BCD4", "#FF5722", "#607D8B",
    "#8BC34A", "#FFC107",
]


# -----------------------------------------------------------------------
# Chart 1: Top 10 Products by Revenue
# -----------------------------------------------------------------------
def chart_top_products():
    print("Generating Chart 1: Top 10 Products by Revenue...")

    transactions = load_json("transactions.json")
    products = {p["product_id"]: p["name"] for p in load_json("products.json")}

    revenue = defaultdict(float)
    for txn in transactions:
        for item in txn["items"]:
            revenue[item["product_id"]] += item["subtotal"]

    top10 = sorted(revenue.items(), key=lambda x: x[1], reverse=True)[:10]
    labels = [products.get(pid, pid)[:30] for pid, _ in top10]
    values = [v / 1000 for _, v in top10]  # convert to $K

    fig, ax = plt.subplots(figsize=(10, 6))
    bars = ax.barh(labels[::-1], values[::-1], color=COLORS[:10], edgecolor="white")

    for bar, val in zip(bars, values[::-1]):
        ax.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height() / 2,
                f"${val:.1f}K", va="center", fontsize=10)

    ax.set_xlabel("Total Revenue (USD thousands)")
    ax.set_title("Top 10 Products by Revenue", fontsize=14, fontweight="bold", pad=15)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:.0f}K"))

    plt.tight_layout()
    path = f"{OUTPUT_DIR}/chart1_top_products.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# -----------------------------------------------------------------------
# Chart 2: Revenue Share by Category (Pie Chart)
# -----------------------------------------------------------------------
def chart_revenue_by_category():
    print("Generating Chart 2: Revenue Share by Category...")

    transactions = load_json("transactions.json")
    products_raw = load_json("products.json")
    categories_raw = load_json("categories.json")

    cat_name = {c["category_id"]: c["name"] for c in categories_raw}
    prod_cat = {p["product_id"]: p["category_id"] for p in products_raw}

    rev_by_cat = defaultdict(float)
    for txn in transactions:
        for item in txn["items"]:
            cat_id = prod_cat.get(item["product_id"], "Unknown")
            rev_by_cat[cat_name.get(cat_id, cat_id)] += item["subtotal"]

    sorted_cats = sorted(rev_by_cat.items(), key=lambda x: x[1], reverse=True)

    # Show top 10 individually, group the rest as "Others"
    top_n = 10
    top_cats = sorted_cats[:top_n]
    others_total = sum(v for _, v in sorted_cats[top_n:])
    if others_total > 0:
        top_cats.append(("Others", others_total))

    labels = [name[:20] for name, _ in top_cats]
    sizes = [v for _, v in top_cats]
    colors = COLORS[:top_n] + ["#B0BEC5"]

    fig, ax = plt.subplots(figsize=(10, 7))
    wedges, texts, autotexts = ax.pie(
        sizes, labels=None, colors=colors,
        autopct="%1.1f%%", startangle=140,
        pctdistance=0.82, wedgeprops={"edgecolor": "white", "linewidth": 1.5}
    )
    for at in autotexts:
        at.set_fontsize(9)

    ax.legend(wedges, labels, loc="center left", bbox_to_anchor=(1, 0.5),
              fontsize=9, framealpha=0.8)
    ax.set_title("Revenue Share by Category (Top 10)", fontsize=14,
                 fontweight="bold", pad=15)

    plt.tight_layout()
    path = f"{OUTPUT_DIR}/chart2_revenue_by_category.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# -----------------------------------------------------------------------
# Chart 3: CLV Tier Distribution
# -----------------------------------------------------------------------
def chart_clv_tiers():
    print("Generating Chart 3: CLV Tier Distribution...")

    records = load_spark_json_dir("spark/output/clv_tier_summary")
    if not records:
        print("  No CLV tier data found, skipping.")
        return

    tier_order = ["Platinum", "Gold", "Silver", "Bronze", "Inactive"]
    tier_colors = ["#FFD700", "#C0C0C0", "#CD7F32", "#78909C", "#B0BEC5"]
    color_map = dict(zip(tier_order, tier_colors))

    tiers = [r["clv_tier"] for r in records]
    users = [r["num_users"] for r in records]
    avg_spent = [r["avg_total_spent"] for r in records]

    # Sort by tier order
    order = {t: i for i, t in enumerate(tier_order)}
    combined = sorted(zip(tiers, users, avg_spent), key=lambda x: order.get(x[0], 99))
    tiers, users, avg_spent = zip(*combined) if combined else ([], [], [])

    x = np.arange(len(tiers))
    width = 0.35

    fig, ax1 = plt.subplots(figsize=(9, 6))
    ax2 = ax1.twinx()

    bars1 = ax1.bar(x - width / 2, users, width,
                    label="Number of Users",
                    color=[color_map.get(t, "#90A4AE") for t in tiers],
                    edgecolor="white")
    bars2 = ax2.bar(x + width / 2, avg_spent, width,
                    label="Avg Total Spent ($)",
                    color="#2196F3", alpha=0.7, edgecolor="white")

    ax1.set_xlabel("CLV Tier")
    ax1.set_ylabel("Number of Users", color="black")
    ax2.set_ylabel("Avg Total Spent (USD)", color="#2196F3")
    ax2.tick_params(axis="y", labelcolor="#2196F3")
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.0f}"))

    ax1.set_xticks(x)
    ax1.set_xticklabels(tiers)
    ax1.set_title("Customer Lifetime Value Tier Distribution",
                  fontsize=14, fontweight="bold", pad=15)

    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper right")

    for bar in bars1:
        ax1.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 5,
                 str(int(bar.get_height())), ha="center", va="bottom", fontsize=10)

    plt.tight_layout()
    path = f"{OUTPUT_DIR}/chart3_clv_tiers.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# -----------------------------------------------------------------------
# Chart 4: Revenue by Payment Method
# -----------------------------------------------------------------------
def chart_payment_methods():
    print("Generating Chart 4: Revenue by Payment Method...")

    transactions = load_json("transactions.json")

    rev_by_method = defaultdict(float)
    count_by_method = defaultdict(int)
    for txn in transactions:
        if txn.get("status") == "completed":
            rev_by_method[txn["payment_method"]] += txn["total"]
            count_by_method[txn["payment_method"]] += 1

    methods = sorted(rev_by_method, key=rev_by_method.get, reverse=True)
    revenues = [rev_by_method[m] / 1000 for m in methods]  # $K
    counts = [count_by_method[m] for m in methods]

    fig, ax1 = plt.subplots(figsize=(9, 6))
    ax2 = ax1.twinx()

    x = np.arange(len(methods))
    width = 0.45

    bars = ax1.bar(x, revenues, width, color=COLORS[:len(methods)], edgecolor="white")
    ax2.plot(x, counts, "o--", color="#E91E63", linewidth=2,
             markersize=8, label="Transaction Count")

    ax1.set_xlabel("Payment Method")
    ax1.set_ylabel("Total Revenue (USD thousands)")
    ax2.set_ylabel("Number of Transactions", color="#E91E63")
    ax2.tick_params(axis="y", labelcolor="#E91E63")
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:.0f}K"))

    ax1.set_xticks(x)
    ax1.set_xticklabels([m.replace("_", " ").title() for m in methods])
    ax1.set_title("Revenue & Transaction Volume by Payment Method",
                  fontsize=14, fontweight="bold", pad=15)

    for bar, rev in zip(bars, revenues):
        ax1.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 20,
                 f"${rev:.0f}K", ha="center", va="bottom", fontsize=9)

    ax2.legend(loc="upper right")
    plt.tight_layout()
    path = f"{OUTPUT_DIR}/chart4_payment_methods.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# -----------------------------------------------------------------------
# Run all charts
# -----------------------------------------------------------------------
if __name__ == "__main__":
    chart_top_products()
    chart_revenue_by_category()
    chart_clv_tiers()
    chart_payment_methods()
    print(f"\n=== Part 4 Complete: 4 charts saved to {OUTPUT_DIR}/ ===")
