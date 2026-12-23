"""Derive data/raw_sales.csv from the original synthetic file by injecting known defects.

Deterministic (fixed seed). Each defect goes to a different record, so the expected
pipeline counts can be worked out by hand. Run from anywhere:
    python tools/add_imperfections.py
"""
import csv
import random
from datetime import datetime
from pathlib import Path

DATA = Path(__file__).resolve().parents[1] / "data"


def reformat(value: str, fmt: str) -> str:
    return datetime.strptime(value, "%Y-%m-%d").strftime(fmt)


def main() -> None:
    with open(DATA / "raw_sales_original.csv", newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    rng = random.Random(42)

    # Only touch records that are clean and unique in the original file.
    seen = [(r["Order ID"], r["Product ID"]) for r in rows]
    pool = [r for r, key in zip(rows, seen)
            if all(r.values()) and seen.count(key) == 1
            and r["Order Date"][:2] == "20" and float(r["Unit Price"]) > 0]
    rng.shuffle(pool)
    take = lambda n: [pool.pop() for _ in range(n)]

    # Defects that should be REPAIRED (valid data, inconsistent format).
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%d %b %Y", "%Y/%m/%d"):
        for r in take(12):
            r["Order Date"] = reformat(r["Order Date"], fmt)
    for r in take(20):
        r["Region"] = f"  {r['Region'].upper()} "
    for r in take(20):
        r["Sales Channel"] = r["Sales Channel"].lower()
    for r in take(10):
        r["Unit Price"] = f"₹{float(r['Unit Price']):,.2f}"
    for r in take(8):
        r["Discount Pct"] = f"{r['Discount Pct']}%"
    for r in take(10):
        r["Discount Pct"] = ""
    for r in take(8):
        r["Region"] = ""

    # Defects that should be REJECTED.
    defects = [
        ("Order Date", ["31/02/2025", "2025-13-01", "yesterday"], 6),
        ("Order Date", ["2099-01-01"], 2),
        ("Quantity", ["0", "-2"], 6),
        ("Quantity", ["2.5", "two"], 4),
        ("Quantity", ["5000"], 2),
        ("Unit Price", ["-99.0", "abc", "inf", ""], 8),
        ("Discount Pct", ["150", "-5", "ten"], 6),
        ("Customer ID", [""], 5),
        ("Product Name", [""], 3),
        ("Category", [""], 3),
        ("Region", ["Atlantis"], 2),
    ]
    for column, values, count in defects:
        for i, r in enumerate(take(count)):
            r[column] = values[i % len(values)]

    # Duplicates: exact copies, then re-sent lines with a corrected quantity.
    exact = [dict(r) for r in take(20)]
    corrected = [dict(r, Quantity=str(int(r["Quantity"]) + 1)) for r in take(8)]
    rows += exact + corrected

    with open(DATA / "raw_sales.csv", "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} records")


if __name__ == "__main__":
    main()
