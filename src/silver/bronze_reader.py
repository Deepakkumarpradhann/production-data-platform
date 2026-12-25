import json
from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger


logger = get_logger(__name__)


def read_bronze(
    spark: SparkSession,
    dataset_name: str,
    manifest_path: str = (
        "data/metadata/ingestion_manifest.json"
    )
) -> DataFrame:

    path = Path(manifest_path)

    if not path.is_file():

        raise FileNotFoundError(
            f"Manifest not found: {manifest_path}"
        )

    with path.open("r", encoding="utf-8") as file:

        records = json.load(file)

    batches = [
        record
        for record in records.values()
        if record.get("dataset_name") == dataset_name
        and record.get("status") == "SUCCESS"
    ]

    if not batches:

        raise ValueError(
            f"No successful batches found: {dataset_name}"
        )

    logger.info(
        "Bronze read started | dataset=%s | batches=%d",
        dataset_name,
        len(batches)
    )

    result_df = None

    for batch in batches:

        output_path = batch["output_path"]

        batch_df = spark.read.parquet(output_path)

        batch_df = batch_df.filter(
            F.col("_run_id") == batch["run_id"]
        )

        batch_df = batch_df.withColumn(
            "_batch_id",
            F.lit(batch["file_hash"])
        )

        if "_corrupt_record" not in batch_df.columns:

            batch_df = batch_df.withColumn(
                "_corrupt_record",
                F.lit(None).cast("string")
            )

        if result_df is None:

            result_df = batch_df

        else:

            result_df = result_df.unionByName(
                batch_df,
                allowMissingColumns=True
            )

    logger.info(
        "Bronze read configured | dataset=%s",
        dataset_name
    )

    return result_df