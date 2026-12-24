
from pyspark.sql import SparkSession


def get_spark_session(
    app_name: str,
    master: str = "local[2]",
    driver_memory: str = "2g"
) -> SparkSession:
    """Create and return a reusable SparkSession."""

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark
