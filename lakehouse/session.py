from pyspark.sql import SparkSession


def get_spark(app_name: str = "medallion-pipeline") -> SparkSession:
    return (
        SparkSession.builder.master("local[2]")
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")  # small data, few partitions
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
