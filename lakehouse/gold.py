"""Gold: small tables that are ready for reporting."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def daily_sales(silver: DataFrame) -> DataFrame:
    return (
        silver.filter("status = 'completed'")
        .groupBy(F.to_date("updated_at").alias("sales_date"), "category")
        .agg(
            F.count("*").alias("orders"),
            F.sum("quantity").alias("units"),
            F.sum("amount").cast("decimal(18,2)").alias("revenue"),
        )
        .orderBy("sales_date", "category")
    )


def customer_summary(silver: DataFrame) -> DataFrame:
    return (
        silver.filter("status = 'completed'")
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("orders"),
            F.sum("amount").cast("decimal(18,2)").alias("lifetime_value"),
            F.max("updated_at").alias("last_order_at"),
        )
        .orderBy(F.col("lifetime_value").desc(), "customer_id")
    )
