from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger

logger = get_logger(__name__)


def validate_referential_integrity(
    child_df: DataFrame,
    parent_df: DataFrame,
    foreign_keys: list[str],
    parent_keys: list[str]
) -> tuple[DataFrame, DataFrame]:
    """Separate valid records and orphan records."""

    if not foreign_keys or not parent_keys:
        raise ValueError("Key columns cannot be empty")

    if len(foreign_keys) != len(parent_keys):
        raise ValueError("Key column counts must match")

    missing_child = [
        col for col in foreign_keys
        if col not in child_df.columns
    ]

    missing_parent = [
        col for col in parent_keys
        if col not in parent_df.columns
    ]

    if missing_child or missing_parent:
        raise ValueError(
            f"Missing child keys: {missing_child}, "
            f"Missing parent keys: {missing_parent}"
        )

    error_column = "_referential_integrity_error"

    if error_column in child_df.columns:
        raise ValueError(
            f"Reserved column already exists: {error_column}"
        )

    # Select only required parent keys
    parent_lookup = parent_df.select(
        *[
            F.col(parent).alias(foreign)
            for foreign, parent
            in zip(foreign_keys, parent_keys, strict=False)
        ]
    )

    # Remove null parent keys
    for key in foreign_keys:

        parent_lookup = parent_lookup.filter(
            F.col(key).isNotNull()
        )

    # Valid records
    valid_df = child_df.join(
        parent_lookup,
        on=foreign_keys,
        how="left_semi"
    ).select(*child_df.columns)

    # Orphan records
    invalid_df = (
        child_df.join(
            parent_lookup,
            on=foreign_keys,
            how="left_anti"
        )
        .select(*child_df.columns)
        .withColumn(
            error_column,
            F.lit("FOREIGN_KEY_NOT_FOUND")
        )
    )

    logger.info(
        "Referential integrity validation prepared "
        "| foreign_keys=%s | parent_keys=%s",
        foreign_keys,
        parent_keys
    )

    return valid_df, invalid_df