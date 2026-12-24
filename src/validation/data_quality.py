from time import perf_counter

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger

logger = get_logger(__name__)


def check_nulls(
    df: DataFrame,
    columns: list[str]
) -> dict:
    """Count null values in selected columns."""

    logger.info("Null validation started | columns=%s", columns)

    if not columns:
        logger.warning("No columns provided for null validation")
        return {}

    result = df.agg(
        *[
            F.count(
                F.when(F.col(c).isNull(), 1)
            ).alias(c)
            for c in columns
        ]
    ).first()

    null_counts = result.asDict()

    if any(v > 0 for v in null_counts.values()):
        logger.warning(
            "Null values detected | counts=%s",
            null_counts
        )
    else:
        logger.info("Null validation passed")

    return null_counts


def check_duplicates(
    df: DataFrame,
    columns: list[str]
) -> DataFrame:
    """Identify duplicate key groups."""

    logger.info(
        "Duplicate validation initiated | columns=%s",
        columns
    )

    if not columns:
        logger.error("Key columns are required")
        raise ValueError("Key columns are required")

    return (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
    )


def check_primary_key(
    df: DataFrame,
    primary_keys: list[str]
) -> dict:
    """Validate primary key uniqueness and nulls."""

    start_time = perf_counter()

    logger.info(
        "Primary key validation started | keys=%s",
        primary_keys
    )

    try:
        if not primary_keys:
            raise ValueError("Primary keys are required")

        null_counts = check_nulls(df, primary_keys)

        duplicate_groups = check_duplicates(
            df, primary_keys
        ).count()

        passed = (
            all(v == 0 for v in null_counts.values())
            and duplicate_groups == 0
        )

        result = {
            "primary_keys": primary_keys,
            "null_counts": null_counts,
            "duplicate_groups": duplicate_groups,
            "passed": passed
        }

        if passed:
            logger.info(
                "Primary key validation PASSED | keys=%s",
                primary_keys
            )
        else:
            logger.warning(
                "Primary key validation FAILED | "
                "null_counts=%s | duplicate_groups=%d",
                null_counts,
                duplicate_groups
            )

        return result

    except Exception:
        logger.exception(
            "Primary key validation error | keys=%s",
            primary_keys
        )
        raise

    finally:
        duration = perf_counter() - start_time

        logger.info(
            "Validation execution time | seconds=%.2f",
            duration
        )