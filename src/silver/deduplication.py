from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.utils.logger import get_logger


logger = get_logger(__name__)


def deduplicate_records(
    df: DataFrame,
    primary_keys: list[str],
    order_columns: list[str] | None = None
) -> DataFrame:
    """Remove duplicate records using business keys.

    When order columns are provided, retain the latest
    record based on descending order.
    """

    if not primary_keys:
        raise ValueError("Primary keys cannot be empty")

    required_columns = primary_keys + (order_columns or [])

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing deduplication columns: {missing_columns}"
        )

    logger.info(
        f"Deduplicating records using keys: {primary_keys}"
    )

    if not order_columns:
        return df.dropDuplicates(primary_keys)

    row_number_column = "_dedup_row_number"

    if row_number_column in df.columns:
        raise ValueError(
            f"Reserved column already exists: {row_number_column}"
        )

    window_spec = Window.partitionBy(
        *primary_keys
    ).orderBy(
        *[
            F.col(col).desc_nulls_last()
            for col in order_columns
        ]
    )

    result = (
        df.withColumn(
            row_number_column,
            F.row_number().over(window_spec)
        )
        .filter(F.col(row_number_column) == 1)
        .drop(row_number_column)
    )

    logger.info("Deduplication transformation prepared")

    return result