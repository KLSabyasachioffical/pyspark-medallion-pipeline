"""Bronze: raw data exactly as received, plus load metadata."""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_COLUMNS = [
    "order_id",
    "customer_id",
    "category",
    "quantity",
    "unit_price",
    "status",
    "updated_at",
]

# Everything is read as text, so a bad value can never fail the load.
RAW_SCHEMA = StructType([StructField(c, StringType()) for c in RAW_COLUMNS])


def load_file(spark: SparkSession, file: Path, batch_id: str) -> DataFrame:
    with file.open(encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    if header != RAW_COLUMNS:
        raise ValueError(f"{file.name}: expected columns {RAW_COLUMNS}, found {header}")

    return (
        spark.read.csv(str(file), header=True, schema=RAW_SCHEMA)
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(file.name))
        .withColumn("_ingested_at", F.current_timestamp())
    )
