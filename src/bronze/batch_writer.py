import re

from pathlib import Path
from pyspark.sql import DataFrame

from src.utils.logger import get_logger


logger = get_logger(__name__)


def get_batch_path(
    dataset_name: str,
    batch_id: str,
    base_path: str = "data/bronze_batches"
) -> str:

    if not re.fullmatch(
        r"[a-zA-Z0-9_]+", dataset_name
    ):
        raise ValueError("Invalid dataset name")

    if not re.fullmatch(
        r"[a-f0-9]{64}", batch_id
    ):
        raise ValueError("Invalid SHA-256 batch ID")

    return str(
        Path(base_path)
        / dataset_name
        / f"batch_id={batch_id}"
    )


def write_batch(
    df: DataFrame,
    dataset_name: str,
    batch_id: str,
    base_path: str = "data/bronze_batches"
) -> str:

    output_path = get_batch_path(
        dataset_name,
        batch_id,
        base_path
    )

    logger.info(
        "Batch write started | dataset=%s | batch_id=%s",
        dataset_name,
        batch_id
    )

    try:

        (
            df.write
            .mode("overwrite")
            .format("parquet")
            .option("compression", "snappy")
            .partitionBy("_ingestion_date")
            .save(output_path)
        )

        logger.info(
            "Batch write completed | path=%s",
            output_path
        )

        return output_path

    except Exception:

        logger.exception(
            "Batch write failed | dataset=%s",
            dataset_name
        )

        raise