"""Source data for the final project: product reviews and returns.

Both are derived from the orders already in the operational system (SQLite), so they are
consistent with them: a review or return belongs to a product the customer actually bought
in a SHIPPED order, and it happens a few days after the order. Each product has a hidden
"quality" that drives both its ratings and its returns (bad products get low ratings and
come back as NOT_AS_DESCRIBED / DAMAGED).

Like the rest of the generator, a small share of rows is deliberately broken (~0.5–1.5 % per
rule) so the quarantine and the dbt tests have something to catch.

Uses its own random stream, so adding these files leaves the existing sources unchanged.
"""

from __future__ import annotations

import csv
import random
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta

from eshop.config import settings

# share of returned order lines per category (before the product-quality adjustment)
RETURN_RATE = {"Fashion": 0.20, "Electronics": 0.08, "Sports": 0.07,
               "Home": 0.06, "Toys": 0.05, "Books": 0.03}
REASONS = ["DAMAGED", "WRONG_SIZE", "NOT_AS_DESCRIBED", "CHANGED_MIND"]
REASON_WEIGHTS = {  # per category, in the order of REASONS
    "Fashion": [1, 6, 2, 3], "Electronics": [4, 0, 3, 3], "Sports": [2, 3, 2, 3],
    "Home": [4, 0, 2, 3], "Toys": [3, 0, 2, 4], "Books": [3, 0, 1, 5],
}
RETURN_FEE = 99.0  # CZK kept by the shop when a customer just changed their mind
REVIEW_RATE = 0.15  # share of shipped order lines that get a review

TEXTS = {
    1: ["Broke after two days.", "Complete waste of money.", "Nothing like the photos."],
    2: ["Disappointed, poor quality.", "Not worth the price.", "Arrived scratched."],
    3: ["It's okay for the price.", "Average, does the job.", "Fine, nothing special."],
    4: ["Good product, would buy again.", "Works well, fast delivery.", "Nice quality."],
    5: ["Excellent, highly recommend!", "Perfect, exactly as described.", "Love it!"],
}


def _ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _write(name: str, header: list[str], rows: list[list]) -> None:
    path = settings.raw_dir / name
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def generate_project_sources() -> dict[str, int]:
    """Write data/raw/reviews.csv and data/raw/returns.csv. Run after the core sources."""
    rng = random.Random(f"{settings.seed}-project")
    now = datetime.now()

    with (settings.raw_dir / "products.csv").open(encoding="utf-8") as f:
        category = {int(r["product_id"]): r["category"] for r in csv.DictReader(f)}
    with (settings.raw_dir / "customers.csv").open(encoding="utf-8") as f:
        email = {int(r["customer_id"]): r["email"] for r in csv.DictReader(f)}
    # hidden product quality = the mean rating; skewed positive like real shops
    quality = {pid: rng.triangular(1.8, 4.9, 4.3) for pid in sorted(category)}

    con = sqlite3.connect(settings.source_db)
    orders = {oid: (cid, datetime.fromisoformat(ts), status) for oid, cid, ts, status
              in con.execute("SELECT order_id, customer_id, order_ts, status FROM orders")}
    # one line per (order, product): the same product can appear twice in an order
    lines: dict[tuple[int, int], list[float]] = defaultdict(lambda: [0, 0.0])
    for oid, pid, qty, price in con.execute(
            "SELECT order_id, product_id, qty, unit_price FROM order_items ORDER BY rowid"):
        lines[(oid, pid)][0] += qty
        lines[(oid, pid)][1] += qty * price
    con.close()

    shipped = [(k, v) for k, v in lines.items() if orders[k[0]][2] == "SHIPPED"]
    cancelled = [(k, v) for k, v in lines.items() if orders[k[0]][2] == "CANCELLED"]
    products_in_order = defaultdict(set)
    for oid, pid in lines:
        products_in_order[oid].add(pid)

    # --- reviews -------------------------------------------------------------------------
    reviews = []
    for (oid, pid), _ in shipped:
        if rng.random() >= REVIEW_RATE:
            continue
        cid, order_ts, _status = orders[oid]
        ts = order_ts + timedelta(days=min(60.0, 2 + rng.lognormvariate(1.6, 0.6)))
        if ts > now:
            continue
        rating = min(5, max(1, round(rng.gauss(quality[pid], 0.9))))
        text = rng.choice(TEXTS[rating])
        if rng.random() < 0.03:  # PII in free text
            text += rng.choice([f" Questions? Write me at {email[cid]}",
                                f" Call me: +420 {rng.randint(601, 799)} "
                                f"{rng.randint(100, 999)} {rng.randint(100, 999)}"])
        r = [oid, pid, cid, rating, text, ts]
        roll = rng.random()
        if roll < 0.015:  # review of a product that was not in the order
            r[1] = rng.choice([p for p in category if p not in products_in_order[oid]])
        elif roll < 0.020:  # rating outside 1–5 (e.g. an old 10-point widget)
            r[3] = rng.choice([0, 6, 10])
        elif roll < 0.025:  # review written before the order
            r[5] = order_ts - timedelta(days=rng.uniform(1, 30))
        reviews.append(r)
    reviews.sort(key=lambda r: r[5])
    review_rows = []
    for i, (oid, pid, cid, rating, text, ts) in enumerate(reviews, start=1):
        row = [i, oid, pid, cid, rating, text, _ts(ts)]
        review_rows.append(row)
        if rng.random() < 0.01:  # exported twice
            review_rows.append(row)
    _write("reviews.csv", ["review_id", "order_id", "product_id", "customer_id", "rating",
                           "review_text", "review_ts"], review_rows)

    # --- returns -------------------------------------------------------------------------
    returns = []
    for (oid, pid), (qty, paid) in shipped:
        q = quality[pid]
        rate = RETURN_RATE[category[pid]] * max(0.3, 1 + 0.35 * (3.8 - q))
        if rng.random() >= rate:
            continue
        _cid, order_ts, _status = orders[oid]
        ts = order_ts + timedelta(days=rng.triangular(2, 20, 6))
        if ts > now:
            continue
        weights = list(REASON_WEIGHTS[category[pid]])
        if q < 3.5:  # bad products come back because they are bad
            weights[0] *= 1 + (3.5 - q)
            weights[2] *= 1 + 2 * (3.5 - q)
        reason = rng.choices(REASONS, weights=weights)[0]
        n = qty if rng.random() < 0.7 else rng.randint(1, qty)
        refund = paid / qty * n - (RETURN_FEE if reason == "CHANGED_MIND" else 0)
        r = [oid, pid, n, reason, round(max(refund, 0), 2), ts]
        roll = rng.random()
        if roll < 0.01:  # more pieces returned than bought
            r[2] = qty + rng.randint(1, 2)
        elif roll < 0.02:  # refund higher than paid (a typo in the portal)
            r[4] = round(paid * rng.choice([1.5, 10]), 2)
        elif roll < 0.03:  # return dated before the order
            r[5] = order_ts - timedelta(days=rng.uniform(1, 10))
        returns.append(r)
    # a few returns of cancelled (never shipped) orders
    for (oid, pid), (qty, paid) in rng.sample(cancelled, k=max(1, len(returns) // 100)):
        ts = orders[oid][1] + timedelta(days=rng.triangular(2, 20, 6))
        returns.append([oid, pid, qty, "CHANGED_MIND", round(paid, 2), min(ts, now)])
    returns.sort(key=lambda r: r[5])
    return_rows = [[i, oid, pid, n, reason, refund, _ts(ts)]
                   for i, (oid, pid, n, reason, refund, ts) in enumerate(returns, start=1)]
    _write("returns.csv", ["return_id", "order_id", "product_id", "qty", "reason",
                           "refund_amount", "return_ts"], return_rows)

    return {"reviews": len(review_rows), "returns": len(return_rows)}
