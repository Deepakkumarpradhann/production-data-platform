import json

from pathlib import Path
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.utils.logger import get_logger
from src.utils.file_hash import calculate_file_hash
from src.ingestion.csv_reader import read_csv
from src.metadata.ingestion_manifest import IngestionManifest


logger = get_logger(__name__)

RUN_ID = "001d9c99-0611-4fa8-8750-05899e77aa8d"


def main():

    audit_path = Path(f"logs/audit/{RUN_ID}.json")

    with audit_path.open("r", encoding="utf-8") as file:
        audit = json.load(file)

    if audit["status"] != "SUCCESS":
        raise RuntimeError("Original ingestion failed")

    config = load_config("config/sources.yaml")

    manifest = IngestionManifest()

    spark = get_spark_session(
        app_name="RegisterExistingBatch"
    )

    verified_batches = []

    try:

        for report in audit["metrics"]["dataset_reports"]:

            dataset = report["dataset"]
            expected_count = report["source_records"]
            output_path = report["output_path"]

            if report["status"] != "SUCCESS":
                raise RuntimeError(
                    f"Unsuccessful dataset: {dataset}"
                )

            source_df = read_csv(
                spark, config, dataset
            )

            source_files = source_df.inputFiles()

            if len(source_files) != 1:
                raise RuntimeError(
                    f"Expected one source file: {dataset}"
                )

            from urllib.parse import urlparse, unquote

            source_path = unquote(
                urlparse(source_files[0]).path
            )

            file_hash = calculate_file_hash(source_path)

            source_count = source_df.count()

            bronze_df = spark.read.parquet(output_path)

            batch_df = bronze_df.filter(
                F.col("_run_id") == RUN_ID
            )

            target_count = batch_df.count()

            if not (
                source_count == target_count == expected_count
            ):
                raise RuntimeError(
                    f"Count mismatch: {dataset}"
                )

            target_df = batch_df.select(
                *source_df.columns
            )

            missing_records = (
                source_df.exceptAll(target_df)
                .limit(1)
                .count()
            )

            extra_records = (
                target_df.exceptAll(source_df)
                .limit(1)
                .count()
            )

            if missing_records or extra_records:
                raise RuntimeError(
                    f"Content mismatch: {dataset}"
                )

            if calculate_file_hash(source_path) != file_hash:
                raise RuntimeError(
                    f"Source changed during verification: {dataset}"
                )

            verified_batches.append({
                "dataset_name": dataset,
                "file_hash": file_hash,
                "run_id": RUN_ID,
                "source_records": source_count,
                "output_path": output_path
            })

            logger.info(
                "Batch verified | dataset=%s | records=%s",
                dataset,
                source_count
            )

        # Register only after all datasets pass verification.

        for batch in verified_batches:

            if not manifest.is_processed(
                batch["dataset_name"],
                batch["file_hash"]
            ):
                manifest.mark_success(**batch)

        print("\n===== REGISTRATION SUMMARY =====")

        print("Verified datasets:", len(verified_batches))

        print(
            "Verified records:",
            sum(
                batch["source_records"]
                for batch in verified_batches
            )
        )

        print("EXISTING BATCH REGISTRATION SUCCESSFUL")

    except Exception:

        logger.exception("Batch registration failed")
        raise

    finally:

        spark.stop()


if __name__ == "__main__":
    main()