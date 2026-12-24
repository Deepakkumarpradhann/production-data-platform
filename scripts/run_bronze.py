from urllib.parse import urlparse, unquote

import argparse

from pyspark.sql import functions as F
from pyspark import StorageLevel

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.utils.logger import get_logger
from src.utils.file_hash import calculate_file_hash

from src.ingestion.csv_reader import read_csv
from src.audit.pipeline_audit import PipelineAudit
from src.metadata.ingestion_manifest import IngestionManifest

from src.bronze.bronze_ingestion import add_ingestion_metadata
from src.bronze.batch_writer import write_batch

from src.validation.corrupt_records import (
    CORRUPT_COLUMN,
    split_corrupt_records
)

from src.validation.quarantine import (
    add_quarantine_metadata,
    write_quarantine
)


logger = get_logger(__name__)


def parse_args():
    parser = argparse.ArgumentParser(description="Bronze Ingestion Pipeline")
    parser.add_argument("--config", default="config/sources.yaml")
    parser.add_argument("--bronze-path", default="data/bronze_batches")
    parser.add_argument("--quarantine-path", default="data/quarantine")
    parser.add_argument("--manifest-path", default="data/metadata/ingestion_manifest.json")
    parser.add_argument("--audit-dir", default=None)
    return parser.parse_args()


def main():

    args = parse_args()

    audit = PipelineAudit("bronze_ingestion", audit_dir=args.audit_dir)

    spark = None
    status = "FAILED"
    pipeline_error = None

    total_datasets = 0
    successful_datasets = 0
    skipped_datasets = 0
    failed_datasets = 0

    total_records = 0
    total_valid_records = 0
    total_corrupt_records = 0
    total_quarantine_records = 0

    dataset_reports = []

    try:

        manifest = IngestionManifest(manifest_path=args.manifest_path)

        spark = get_spark_session(
            app_name="BronzeIngestionPipeline"
        )

        spark.conf.set(
            "spark.sql.csv.parser.columnPruning.enabled",
            "false"
        )

        config = load_config(args.config)

        datasets = config["datasets"]

        total_datasets = len(datasets)

        for dataset_name in datasets:

            cached_df = None

            try:

                logger.info(
                    "Processing dataset: %s",
                    dataset_name
                )

                df = read_csv(
                    spark,
                    config,
                    dataset_name,
                    capture_corrupt=True
                )

                source_files = df.inputFiles()

                if len(source_files) != 1:

                    raise RuntimeError(
                        "Expected exactly one source file"
                    )

                source_path = unquote(
                    urlparse(source_files[0]).path
                )

                file_hash = calculate_file_hash(
                    source_path
                )

                # Check existing manifest

                if manifest.is_processed(
                    dataset_name,
                    file_hash
                ):

                    skipped_datasets += 1

                    dataset_reports.append({
                        "dataset": dataset_name,
                        "status": "SKIPPED",
                        "reason": "Already processed",
                        "file_hash": file_hash
                    })

                    logger.info(
                        "Skipping processed dataset: %s",
                        dataset_name
                    )

                    continue

                # Add metadata before caching

                cached_df = add_ingestion_metadata(
                    df,
                    run_id=audit.run_id,
                    source_system=config.get("source_system", "olist")
                ).persist(StorageLevel.MEMORY_AND_DISK)

                source_count = cached_df.count()

                # Separate valid and corrupt records

                valid_df, corrupt_df = (
                    split_corrupt_records(cached_df)
                )

                valid_count = valid_df.count()
                corrupt_count = corrupt_df.count()

                if source_count != (
                    valid_count + corrupt_count
                ):

                    raise RuntimeError(
                        f"Classification mismatch: "
                        f"{dataset_name}"
                    )

                logger.info(
                    "Record classification | "
                    "dataset=%s | source=%d | "
                    "valid=%d | corrupt=%d",
                    dataset_name,
                    source_count,
                    valid_count,
                    corrupt_count
                )

                # Preserve all parsed records in Bronze

                output_path = write_batch(
                    cached_df,
                    dataset_name=dataset_name,
                    batch_id=file_hash,
                    base_path=args.bronze_path
                )

                # Write quarantine records

                quarantine_df = add_quarantine_metadata(
                    corrupt_df,
                    dataset_name=dataset_name,
                    run_id=audit.run_id
                )

                quarantine_path = write_quarantine(
                    quarantine_df,
                    dataset_name=dataset_name,
                    batch_id=file_hash,
                    base_path=args.quarantine_path
                )

                # Bronze reconciliation

                target_df = spark.read.parquet(
                    output_path
                )

                target_count = target_df.count()

                if source_count != target_count:

                    raise RuntimeError(
                        f"Bronze count mismatch: "
                        f"{dataset_name}"
                    )

                source_data = cached_df.select(
                    *df.columns
                )

                target_data = target_df.select(
                    *df.columns
                )

                if (
                    source_data.exceptAll(
                        target_data
                    ).limit(1).count()
                    or target_data.exceptAll(
                        source_data
                    ).limit(1).count()
                ):

                    raise RuntimeError(
                        f"Bronze content mismatch: "
                        f"{dataset_name}"
                    )

                # Quarantine reconciliation

                quarantine_target = spark.read.parquet(
                    quarantine_path
                )

                quarantine_count = (
                    quarantine_target.count()
                )

                if corrupt_count != quarantine_count:

                    raise RuntimeError(
                        f"Quarantine count mismatch: "
                        f"{dataset_name}"
                    )

                rejected_source = corrupt_df.select(
                    *df.columns
                )

                rejected_target = (
                    quarantine_target.select(*df.columns)
                )

                if (
                    rejected_source.exceptAll(
                        rejected_target
                    ).limit(1).count()
                    or rejected_target.exceptAll(
                        rejected_source
                    ).limit(1).count()
                ):

                    raise RuntimeError(
                        f"Quarantine content mismatch: "
                        f"{dataset_name}"
                    )

                # Verify source file has not changed

                if calculate_file_hash(
                    source_path
                ) != file_hash:

                    raise RuntimeError(
                        f"Source changed: {dataset_name}"
                    )

                # Calculate rejection percentage

                rejection_percentage = round(
                    (corrupt_count / source_count) * 100,
                    2
                ) if source_count else 0.0

                # Register only after validation

                manifest.mark_success(
                    dataset_name=dataset_name,
                    file_hash=file_hash,
                    run_id=audit.run_id,
                    source_records=source_count,
                    output_path=output_path
                )

                successful_datasets += 1

                total_records += source_count
                total_valid_records += valid_count
                total_corrupt_records += corrupt_count

                total_quarantine_records += (
                    quarantine_count
                )

                dataset_reports.append({
                    "dataset": dataset_name,
                    "status": "SUCCESS",
                    "source_records": source_count,
                    "valid_records": valid_count,
                    "corrupt_records": corrupt_count,
                    "target_records": target_count,
                    "quarantine_records": quarantine_count,
                    "rejection_percentage":
                        rejection_percentage,
                    "file_hash": file_hash,
                    "output_path": output_path,
                    "quarantine_path": quarantine_path
                })

                logger.info(
                    "Dataset completed | dataset=%s",
                    dataset_name
                )

            except Exception as exc:

                failed_datasets += 1

                dataset_reports.append({
                    "dataset": dataset_name,
                    "status": "FAILED",
                    "error": str(exc)
                })

                logger.exception(
                    "Dataset failed: %s",
                    dataset_name
                )

            finally:

                if cached_df is not None:

                    cached_df.unpersist()

        if failed_datasets > 0:

            raise RuntimeError(
                f"{failed_datasets} datasets failed"
            )

        status = "SUCCESS"

    except Exception as exc:

        pipeline_error = str(exc)

        logger.exception("Bronze pipeline failed")

        raise

    finally:

        try:

            if spark is not None:

                spark.stop()

        except Exception as exc:

            status = "FAILED"
            pipeline_error = pipeline_error or str(exc)

            logger.exception("Spark shutdown failed")

            raise

        finally:

            metrics = {
                "total_datasets": total_datasets,
                "successful_datasets": successful_datasets,
                "skipped_datasets": skipped_datasets,
                "failed_datasets": failed_datasets,
                "total_records": total_records,
                "total_valid_records": total_valid_records,
                "total_corrupt_records": total_corrupt_records,
                "total_quarantine_records":
                    total_quarantine_records,
                "dataset_reports": dataset_reports
            }

            for name, value in metrics.items():

                audit.add_metric(name, value)

            audit.finish(
                status=status,
                error=pipeline_error
            )

            print("\n===== BRONZE PIPELINE SUMMARY =====")

            print("Total datasets:", total_datasets)
            print("Successful:", successful_datasets)
            print("Skipped:", skipped_datasets)
            print("Failed:", failed_datasets)
            print("New records:", total_records)
            print("Valid records:", total_valid_records)
            print("Corrupt records:", total_corrupt_records)

            print(
                "Quarantine records:",
                total_quarantine_records
            )

            print("Pipeline status:", status)


if __name__ == "__main__":
    main()
