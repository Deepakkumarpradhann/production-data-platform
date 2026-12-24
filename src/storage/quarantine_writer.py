from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def write_quarantine(
    df: DataFrame,
    dataset_name: str,
    batch_id: str,
    source_file: str,
    base_path: str = "data/quarantine",
    error_reason: str = "CSV_PARSE_ERROR"
) -> str:

    output_path = str(
        Path(base_path) / dataset_name / batch_id
    )

    quarantine_df = (
        df
        .withColumn("_dataset_name", F.lit(dataset_name))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_error_reason", F.lit(error_reason))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )

    (
        quarantine_df.write
        .mode("errorifexists")
        .parquet(output_path)
    )

    return output_path
