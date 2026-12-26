"""The made-up purchasing system: seven tables, generated the same way every time."""
import csv
import io
import random
from datetime import datetime, timedelta

TABLES = {  # column definitions for the warehouse
    "suppliers": "supplier_id varchar(10), supplier_name varchar(100), country varchar(50), lead_time_days int",
    "stores": "store_id varchar(10), store_name varchar(100), channel varchar(20), city varchar(50), region varchar(50), open_date date, floor_area_sqm int",
    "products": "product_id varchar(10), product_name varchar(200), category varchar(50), supplier_id varchar(10), unit_cost decimal(10,2), list_price decimal(10,2), modified_at datetime2(6)",
    "purchase_orders": "po_id int, supplier_id varchar(10), store_id varchar(10), order_date date, status varchar(20), modified_at datetime2(6)",
    "purchase_order_lines": "po_id int, line_number int, product_id varchar(10), quantity int, unit_cost decimal(10,2), modified_at datetime2(6)",
    "stock_movements": "movement_id int, store_id varchar(10), product_id varchar(10), movement_type varchar(20), quantity int, modified_at datetime2(6)",
    "promotions": "promotion_id int, product_id varchar(10), discount_pct decimal(5,2), valid_from date, valid_to date, modified_at datetime2(6)",
}
END = datetime(2026, 1, 5, 22, 0)
FIRST = ["Nordic", "Harbour", "Summit", "Willow", "Castle", "Bright", "Union", "Delta", "Orchard", "Pioneer"]
LAST = ["Supplies", "Trading", "Wholesale", "Imports"]
COUNTRIES = ["United Kingdom", "Germany", "Sweden", "Poland", "Netherlands"]


def money(text):
    """The product file writes some prices as text, such as £1,204.50. A purchasing system stores numbers."""
    return "".join(ch for ch in text if ch in "0123456789.") or None


def generate(products_csv, stores_csv, movements=50_000, orders=3_000, seed=11):
    """Returns {table: list of tuples} in the column order of TABLES."""
    rnd = random.Random(seed)
    products = list(csv.DictReader(io.StringIO(products_csv)))
    stores = list(csv.DictReader(io.StringIO(stores_csv)))
    store_ids = [s["store_id"] for s in stores]
    suppliers = [(f"SUP{i + 1:03}", f"{FIRST[i % 10]} {LAST[i // 10]}", COUNTRIES[i % 5], rnd.randint(3, 40)) for i in range(40)]

    def moment(days):
        return END - timedelta(seconds=rnd.randint(0, days * 86_400))
    items = [(p["product_id"], p["product_name"], p["category"] or None, rnd.choice(suppliers)[0], money(p["unit_cost"]), money(p["list_price"]),
              moment(400)) for p in products]
    cost = {i[0]: i[4] for i in items}
    heads, lines = [], []
    for po in range(1, orders + 1):
        ordered = END - timedelta(days=(orders - po) * 365 // orders, hours=6)
        done = ordered < END - timedelta(days=20)
        changed = ordered + timedelta(days=rnd.randint(4, 15)) if done else ordered
        heads.append((po, rnd.choice(suppliers)[0], rnd.choice(store_ids), str(ordered.date()), "Received" if done else "Open", changed))
        for n, product in enumerate(rnd.sample(list(cost), rnd.randint(1, 7)), 1):
            lines.append((po, n, product, rnd.randint(5, 120), cost[product], ordered))
    moves = []
    for m in range(1, movements + 1):
        kind = rnd.choices(["Sale", "Receipt", "Transfer", "Count"], [70, 18, 8, 4])[0]
        moves.append((m, rnd.choice(store_ids), rnd.choice(list(cost)), kind, rnd.randint(1, 30) * (1 if kind == "Receipt" else -1),
                      END - timedelta(seconds=(movements - m) * 600)))
    promotions = [(n, rnd.choice(list(cost)), rnd.choice(["5.00", "10.00", "15.00", "20.00"]), "2026-01-01", "2026-01-31", moment(20))
                  for n in range(1, 61)]
    shops = [(s["store_id"], s["store_name"], s["channel"], s["city"], s["region"], s["open_date"], s["floor_area_sqm"] or None) for s in stores]
    return {"suppliers": suppliers, "stores": shops, "products": items, "purchase_orders": heads,
            "purchase_order_lines": lines, "stock_movements": moves, "promotions": promotions}
