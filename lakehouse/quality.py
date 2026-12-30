"""Checks that stop the run when the layers do not agree."""
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class ReconciliationError(Exception):
    pass


@dataclass(frozen=True)
class BatchCounts:
    batch_id: str
    bronze: int
    rejected: int
    duplicates: int
    silver: int

    def check(self) -> None:
        accounted_for = self.rejected + self.duplicates + self.silver
        if self.bronze != accounted_for:
            raise ReconciliationError(
                f"{self.batch_id}: {self.bronze} rows in Bronze, "
                f"but {accounted_for} accounted for"
            )


def check_revenue(silver: DataFrame, daily: DataFrame) -> None:
    expected = silver.filter("status = 'completed'").agg(F.sum("amount")).first()[0]
    actual = daily.agg(F.sum("revenue")).first()[0]
    if (expected or 0) != (actual or 0):
        raise ReconciliationError(f"Silver revenue {expected}, Gold revenue {actual}")
