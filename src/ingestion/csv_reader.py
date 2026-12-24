from pathlib import Path

from pyspark.sql import SparkSession, DataFrame

from src.utils.logger import get_logger
from src.ingestion.schema_registry import get_schema
from src.validation.corrupt_records import (
    add_corrupt_record_field,
    CORRUPT_COLUMN
)

logger = get_logger(__name__)


def read_csv(
    spark: SparkSession,
    config: dict,
    dataset_name: str,
    capture_corrupt: bool = False
) -> DataFrame:

    logger.info("CSV ingestion started | dataset=%s", dataset_name)

    try:
        datasets = config["datasets"]

        if dataset_name not in datasets:
            raise ValueError(
                f"Dataset not configured: {dataset_name}"
            )

        dataset = datasets[dataset_name]

        file_path = (
            Path(config["base_path"])
            / dataset["file_name"]
        )

        if not file_path.is_file():
            raise FileNotFoundError(
                f"Source file not found: {file_path}"
            )

        logger.info("Source file identified | path=%s", file_path)

        read_options = config["read_options"].copy()

        schema = get_schema(dataset_name)

        logger.info("Schema loaded | dataset=%s", dataset_name)

        if capture_corrupt:
            schema = add_corrupt_record_field(schema)
            read_options["mode"] = "PERMISSIVE"
            read_options["columnNameOfCorruptRecord"] = CORRUPT_COLUMN

            logger.info(
                "Corrupt record capture enabled | dataset=%s",
                dataset_name
            )

        df = (
            spark.read
            .options(**read_options)
            .option("enforceSchema", False)
            .schema(schema)
            .csv(str(file_path))
        )

        logger.info(
            "CSV DataFrame created | dataset=%s | columns=%d",
            dataset_name,
            len(df.columns)
        )

        return df

    except Exception:
        logger.exception(
            "CSV ingestion failed | dataset=%s",
            dataset_name
        )
        raise