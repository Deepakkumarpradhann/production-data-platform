from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger
from src.validation.corrupt_records import (
    CORRUPT_COLUMN,
    split_corrupt_records
)
from src.bronze.batch_writer import get_batch_path


logger = get_logger(__name__)


def add_quarantine_metadata(
    df: DataFrame,
    dataset_name: str,
    run_id: str
) -> DataFrame:

    return (
        df
        .withColumn(
            "_dataset_name",
            F.lit(dataset_name)
        )
        .withColumn(
            "_quarantine_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_rejection_reason",
            F.lit("MALFORMED_CSV_RECORD")
        )
    )


def write_quarantine(
    df: DataFrame,
    dataset_name: str,
    batch_id: str,
    base_path: str = "data/quarantine"
) -> str:

    output_path = get_batch_path(
        dataset_name,
        batch_id,
        base_path
    )

    logger.info(
        "Quarantine write started | dataset=%s",
        dataset_name
    )

    try:

        (
            df.write
            .mode("overwrite")
            .format("parquet")
            .option("compression", "snappy")
            .save(output_path)
        )

        logger.info(
            "Quarantine write completed | path=%s",
            output_path
        )

        return output_path

    except Exception:

        logger.exception(
            "Quarantine write failed | dataset=%s",
            dataset_name
        )

        raise