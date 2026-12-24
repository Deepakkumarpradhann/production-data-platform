from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger


logger = get_logger(__name__)


def add_ingestion_metadata(
    df: DataFrame,
    run_id: str,
    source_system: str = "olist"
) -> DataFrame:

    logger.info(
        "Adding ingestion metadata | run_id=%s",
        run_id
    )

    df = (
        df.withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn(
            "_ingestion_date",
            F.to_date(F.col("_ingestion_timestamp"))
        )
        .withColumn(
            "_source_file",
            F.input_file_name()
        )
        .withColumn(
            "_run_id",
            F.lit(run_id)
        )
        .withColumn(
            "_source_system",
            F.lit(source_system)
        )
    )

    logger.info("Metadata transformations configured")

    return df


def write_bronze(
    df: DataFrame,
    dataset_name: str,
    base_path: str = "data/bronze",
    mode: str = "append"
) -> str:

    output_path = f"{base_path}/{dataset_name}"

    logger.info(
        "Bronze write started | dataset=%s | path=%s",
        dataset_name,
        output_path
    )

    try:
        (
            df.write
            .mode(mode)
            .format("parquet")
            .option("compression", "snappy")
            .partitionBy("_ingestion_date")
            .save(output_path)
        )

        logger.info(
            "Bronze write completed | dataset=%s",
            dataset_name
        )

        return output_path

    except Exception:

        logger.exception(
            "Bronze write failed | dataset=%s",
            dataset_name
        )

        raise