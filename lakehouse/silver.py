"""Silver: typed, validated and deduplicated orders."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

VALID_STATUSES = ["completed", "pending", "cancelled"]


def clean(bronze: DataFrame) -> DataFrame:
    """Trim text, standardise case and convert types. Bad values become null."""
    return bronze.select(
        F.expr("nullif(trim(order_id), '')").alias("order_id"),
        F.expr("nullif(trim(customer_id), '')").alias("customer_id"),
        F.coalesce(
            F.expr("nullif(lower(trim(category)), '')"), F.lit("unknown")
        ).alias("category"),
        F.expr("try_cast(trim(quantity) as int)").alias("quantity"),
        F.expr("try_cast(trim(unit_price) as decimal(12,2))").alias("unit_price"),
        F.lower(F.trim("status")).alias("status"),
        F.expr("try_cast(trim(updated_at) as timestamp)").alias("updated_at"),
        "_batch_id",
    )


def add_reject_reason(df: DataFrame) -> DataFrame:
    """List every rule a row breaks. An empty string means the row is valid."""
    rules = {
        "missing order_id": F.col("order_id").isNull(),
        "missing customer_id": F.col("customer_id").isNull(),
        "invalid quantity": F.col("quantity").isNull() | (F.col("quantity") <= 0),
        "invalid unit_price": F.col("unit_price").isNull() | (F.col("unit_price") < 0),
        "invalid status": F.col("status").isNull()
        | ~F.col("status").isin(VALID_STATUSES),
        "invalid updated_at": F.col("updated_at").isNull(),
    }
    reasons = [F.when(broken, F.lit(name)) for name, broken in rules.items()]
    return df.withColumn("_reject_reason", F.concat_ws("; ", *reasons))


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    checked = add_reject_reason(df)
    valid = checked.filter("_reject_reason = ''").drop("_reject_reason")
    rejected = checked.filter("_reject_reason <> ''")
    return valid, rejected


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep the latest version of each order."""
    # The extra sort columns make the choice repeatable when timestamps tie.
    newest_first = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc(), "status", "quantity", "unit_price", "customer_id"
    )
    return (
        df.withColumn("_rank", F.row_number().over(newest_first))
        .filter("_rank = 1")
        .drop("_rank")
        .withColumn("amount", F.expr("cast(quantity * unit_price as decimal(18,2))"))
    )
