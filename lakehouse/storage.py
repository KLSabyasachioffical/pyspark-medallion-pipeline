"""Delta Lake reads and writes.

Uses the `deltalake` package, so the project runs on a laptop with no extra
Spark JARs. All storage calls live here: on Databricks, this is the only file
to swap for `DeltaTable` and `spark.read.format("delta")`.
"""
from pathlib import Path

from deltalake import DeltaTable, write_deltalake
from pyspark.sql import DataFrame, SparkSession


def exists(path: Path) -> bool:
    return DeltaTable.is_deltatable(str(path))


def read(spark: SparkSession, path: Path) -> DataFrame:
    return spark.createDataFrame(DeltaTable(str(path)).to_pyarrow_table(engine="pyarrow"))


def append(df: DataFrame, path: Path) -> None:
    write_deltalake(str(path), df.toArrow(), mode="append")


def overwrite(df: DataFrame, path: Path) -> None:
    write_deltalake(str(path), df.toArrow(), mode="overwrite")


def replace_batch(df: DataFrame, path: Path, batch_id: str) -> None:
    """Write one batch, replacing any earlier attempt at the same batch."""
    if not exists(path):
        append(df, path)
        return
    safe_id = batch_id.replace("'", "''")
    write_deltalake(
        str(path), df.toArrow(), mode="overwrite", predicate=f"_batch_id = '{safe_id}'"
    )


def upsert(df: DataFrame, path: Path, key: str, version_col: str) -> None:
    """Insert new keys. Update existing keys only when the incoming row is newer."""
    if not exists(path):
        append(df, path)
        return
    (
        DeltaTable(str(path))
        .merge(
            df.toArrow(),
            predicate=f"t.{key} = s.{key}",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all(predicate=f"s.{version_col} > t.{version_col}")
        .when_not_matched_insert_all()
        .execute()
    )
