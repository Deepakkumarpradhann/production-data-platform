from pyspark.sql import DataFrame

from src.utils.logger import get_logger


logger = get_logger(__name__)


def write_silver(
    df: DataFrame,
    output_path: str,
    mode: str = "overwrite",
    partition_columns: list[str] | None = None
) -> None:
    """Write validated Silver records in Parquet format."""

    if not output_path or not output_path.strip():
        raise ValueError("Output path cannot be empty")

    allowed_modes = {
        "overwrite",
        "append",
        "errorifexists",
        "ignore"
    }

    if mode not in allowed_modes:
        raise ValueError(f"Invalid write mode: {mode}")

    partition_columns = partition_columns or []

    missing_columns = [
        col for col in partition_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing partition columns: {missing_columns}"
        )

    logger.info(
        f"Writing Silver data to {output_path}"
    )

    logger.info(f"Write mode: {mode}")

    try:
        writer = (
            df.write
            .format("parquet")
            .mode(mode)
            .option("compression", "snappy")
        )

        if partition_columns:
            writer = writer.partitionBy(
                *partition_columns
            )

        writer.save(output_path)

        logger.info(
            f"Silver write completed: {output_path}"
        )

    except Exception:
        logger.exception(
            f"Silver write failed: {output_path}"
        )
        raise