"""Runs the pipeline on sample data and saves the results as a web page.

python -m lakehouse.report
"""
import argparse
import json
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse import pipeline, silver, storage
from lakehouse.bronze import RAW_COLUMNS
from lakehouse.sample_data import generate
from lakehouse.session import get_spark

TEMPLATE = Path(__file__).with_name("report_template.html")


def label_rows(spark: SparkSession, warehouse: Path, batch_id: str) -> list[dict]:
    """Return each raw row of a batch with what the pipeline did to it."""
    raw = (
        storage.read(spark, warehouse / "bronze_orders")
        .filter(f"_batch_id = '{batch_id}'")
        .coalesce(1)
        .cache()
    )
    # Cleaning is row by row, so both results come back in the same order.
    checked = silver.add_reject_reason(silver.clean(raw)).collect()
    rows, seen = [], set()
    for source, result in zip(raw.collect(), checked, strict=True):
        if result._reject_reason:
            outcome = "rejected"
        elif result.order_id in seen:
            outcome = "duplicate"
        else:
            outcome = "silver"
            seen.add(result.order_id)
        rows.append(
            {
                **{c: source[c] or "" for c in RAW_COLUMNS},
                "outcome": outcome,
                "reason": result._reject_reason,
            }
        )
    raw.unpersist()
    return rows


def pick_examples(rows: list[dict]) -> list[dict]:
    """A few rows of each kind: good, rejected (different reasons) and duplicate."""
    rejected = list({r["reason"]: r for r in rows if r["outcome"] == "rejected"}.values())[:3]
    duplicate = next((r for r in rows if r["outcome"] == "duplicate"), None)
    good = [r for r in rows if r["outcome"] == "silver"]
    picked = good[:2]
    if duplicate:
        picked.append(next(r for r in good if r["order_id"] == duplicate["order_id"]))
        picked.append(duplicate)
    return picked + rejected


def collect_results(spark: SparkSession, folder: Path) -> dict:
    landing, warehouse = folder / "landing", folder / "warehouse"
    generate(landing)
    batches = []
    for counts in pipeline.run(spark, landing, warehouse):
        rows = label_rows(spark, warehouse, counts.batch_id)
        outcomes = Counter(r["outcome"] for r in rows)
        found = (outcomes["silver"], outcomes["rejected"], outcomes["duplicate"])
        if found != (counts.silver, counts.rejected, counts.duplicates):
            raise RuntimeError(f"{counts.batch_id}: page totals do not match the pipeline")
        batches.append(
            {
                "file": f"{counts.batch_id}.csv",
                "date": counts.batch_id.removeprefix("orders_"),
                "read": counts.bronze,
                "rejected": counts.rejected,
                "duplicates": counts.duplicates,
                "silver": counts.silver,
                "examples": pick_examples(rows),
                "reasons": Counter(r["reason"] for r in rows if r["reason"]).most_common(),
            }
        )
    daily = storage.read(spark, warehouse / "gold_daily_sales").collect()
    return {
        "generated": datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC"),
        "batches": batches,
        "rerun_new_files": len(pipeline.run(spark, landing, warehouse)),
        "gold": [
            {
                "date": row.sales_date.isoformat(),
                "category": row.category,
                "orders": row.orders,
                "revenue": float(row.revenue),
            }
            for row in daily
        ],
    }


def render(results: dict) -> str:
    # Escaping "<" keeps any data value from closing the script tag.
    data = json.dumps(results).replace("<", "\\u003c")
    return TEMPLATE.read_text(encoding="utf-8").replace("__RESULTS__", data)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("docs/index.html"))
    args = parser.parse_args()
    spark = get_spark("report")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as folder:
            results = collect_results(spark, Path(folder))
    finally:
        spark.stop()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(results), encoding="utf-8")
    print(f"Saved {args.out}")


if __name__ == "__main__":
    main()
