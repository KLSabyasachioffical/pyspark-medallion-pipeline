"""Runs the pipeline: python -m lakehouse.pipeline"""
import argparse
import logging
from dataclasses import asdict
from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse import bronze, gold, quality, silver, storage
from lakehouse.session import get_spark

log = logging.getLogger("lakehouse")


def finished_batches(spark: SparkSession, warehouse: Path) -> set[str]:
    audit = warehouse / "audit"
    if not storage.exists(audit):
        return set()
    return {row.batch_id for row in storage.read(spark, audit).collect()}


def process_file(spark: SparkSession, file: Path, warehouse: Path) -> quality.BatchCounts:
    batch_id = file.stem

    raw = bronze.load_file(spark, file, batch_id).cache()
    valid, rejected = silver.split_valid(silver.clean(raw))
    valid = valid.cache()
    latest = silver.deduplicate(valid).cache()

    valid_count, latest_count = valid.count(), latest.count()
    counts = quality.BatchCounts(
        batch_id=batch_id,
        bronze=raw.count(),
        rejected=rejected.count(),
        duplicates=valid_count - latest_count,
        silver=latest_count,
    )
    counts.check()

    storage.replace_batch(raw, warehouse / "bronze_orders", batch_id)
    storage.replace_batch(rejected, warehouse / "quarantine_orders", batch_id)
    storage.upsert(latest, warehouse / "silver_orders", "order_id", "updated_at")

    # Written last: a batch that fails part-way is safely picked up next time.
    storage.append(spark.createDataFrame([asdict(counts)]), warehouse / "audit")

    for df in (raw, valid, latest):
        df.unpersist()
    return counts


def build_gold(spark: SparkSession, warehouse: Path) -> None:
    orders = storage.read(spark, warehouse / "silver_orders").cache()
    daily = gold.daily_sales(orders).cache()
    quality.check_revenue(orders, daily)
    storage.overwrite(daily, warehouse / "gold_daily_sales")
    storage.overwrite(gold.customer_summary(orders), warehouse / "gold_customer_summary")
    daily.unpersist()
    orders.unpersist()


def run(spark: SparkSession, landing: Path, warehouse: Path) -> list[quality.BatchCounts]:
    warehouse.mkdir(parents=True, exist_ok=True)
    done = finished_batches(spark, warehouse)
    new_files = [f for f in sorted(landing.glob("*.csv")) if f.stem not in done]
    log.info("%d new file(s), %d already processed", len(new_files), len(done))

    results = []
    for file in new_files:
        counts = process_file(spark, file, warehouse)
        log.info(
            "%s: %d read, %d rejected, %d duplicates, %d to Silver",
            counts.batch_id, counts.bronze, counts.rejected, counts.duplicates, counts.silver,
        )
        results.append(counts)

    # Always rebuilt, so Gold recovers if an earlier run stopped before this step.
    if storage.exists(warehouse / "silver_orders"):
        build_gold(spark, warehouse)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--landing", type=Path, default=Path("data/landing"))
    parser.add_argument("--warehouse", type=Path, default=Path("data/warehouse"))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark, args.landing, args.warehouse)
        daily = args.warehouse / "gold_daily_sales"
        if storage.exists(daily):
            storage.read(spark, daily).orderBy("sales_date", "category").show(10)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
