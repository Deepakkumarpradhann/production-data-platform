
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def profile_dataset(
    df: DataFrame,
    dataset_name: str,
    primary_keys: list
) -> dict:
    """Generate a source data profiling report."""

    total_records = df.count()

    null_counts = df.agg(*[
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ]).first().asDict()

    duplicate_records = (
        total_records - df.dropDuplicates().count()
    )

    duplicate_key_groups = None

    if primary_keys:
        duplicate_key_groups = (
            df.groupBy(*primary_keys)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

    report = {
        "dataset_name": dataset_name,
        "total_records": total_records,
        "total_columns": len(df.columns),
        "schema": dict(df.dtypes),
        "null_counts": null_counts,
        "duplicate_records": duplicate_records,
        "primary_keys": primary_keys,
        "duplicate_key_groups": duplicate_key_groups
    }

    return report
