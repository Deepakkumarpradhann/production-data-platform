from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def read_silver(
    spark: SparkSession,
    dataset: str,
    base_path: str = "data/silver",
) -> DataFrame:
    """Read the current Silver dataset snapshot."""

    dataset_path = Path(base_path) / dataset

    if not dataset_path.is_dir():
        raise FileNotFoundError(
            f"Silver dataset not found: {dataset_path}"
        )

    return spark.read.parquet(str(dataset_path))