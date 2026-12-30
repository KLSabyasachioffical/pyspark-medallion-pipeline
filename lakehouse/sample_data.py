"""Creates made-up order files, including deliberate mistakes.

python -m lakehouse.sample_data
"""
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from lakehouse.bronze import RAW_COLUMNS

CATEGORIES = ["Books", "Electronics", "Grocery", "Home"]
STATUSES = ["completed", "completed", "completed", "pending", "cancelled"]


def make_order(rng: random.Random, number: int, day: datetime) -> dict:
    return {
        "order_id": f"ORD-{number:06d}",
        "customer_id": f"CUST-{rng.randint(1, 200):04d}",
        "category": rng.choice(CATEGORIES),
        "quantity": rng.randint(1, 5),
        "unit_price": f"{rng.uniform(5, 500):.2f}",
        "status": rng.choice(STATUSES),
        "updated_at": (day + timedelta(seconds=rng.randint(0, 86399))).isoformat(sep=" "),
    }


def damage(rng: random.Random, row: dict) -> dict:
    field, value = rng.choice(
        [("order_id", ""), ("quantity", "-1"), ("unit_price", "abc"), ("updated_at", "not a date")]
    )
    return {**row, field: value}


def generate(folder: Path, days: int = 3, rows_per_day: int = 1000, seed: int = 42) -> None:
    rng = random.Random(seed)
    folder.mkdir(parents=True, exist_ok=True)
    start = datetime(2026, 1, 1)
    number = 0
    for offset in range(days):
        day = start + timedelta(days=offset)
        rows = []
        for _ in range(rows_per_day):
            number += 1
            row = make_order(rng, number, day)
            if rng.random() < 0.03:
                row = damage(rng, row)
            rows.append(row)
            if rng.random() < 0.02:
                rows.append(row)  # exact duplicate
        with (folder / f"orders_{day:%Y-%m-%d}.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=RAW_COLUMNS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=Path("data/landing"))
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--rows", type=int, default=1000)
    args = parser.parse_args()
    generate(args.folder, args.days, args.rows)
    print(f"Created {args.days} file(s) in {args.folder}")
