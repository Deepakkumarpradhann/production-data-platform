from pathlib import Path

from pyspark import StorageLevel

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.utils.logger import get_logger
from src.audit.pipeline_audit import PipelineAudit

from src.silver.bronze_reader import read_bronze
from src.silver.dataset_processor import process_dataset
from src.silver.relationship_processor import process_relationships
from src.silver.quarantine_writer import write_quarantine
from src.silver.silver_writer import write_silver


logger = get_logger(__name__)


def main():

    spark = None
    audit = None
    status = "FAILED"
    pipeline_error = None

    total_input = 0
    total_valid = 0
    total_quarantined = 0
    total_duplicates = 0
    successful_datasets = 0

    try:

        # 1. Load configurations
        env_config = load_config("config/dev.yaml")
        source_config = load_config("config/sources.yaml")
        silver_config = load_config("config/silver.yaml")

        paths = env_config["paths"]
        spark_config = env_config["spark"]

        processing_order = silver_config["processing_order"]

        # 2. Initialize audit
        audit = PipelineAudit(
            pipeline_name=silver_config["pipeline_name"],
            audit_dir=paths["audit"]
        )

        audit.add_metric(
            "total_datasets",
            len(processing_order)
        )

        # 3. Validate manifest
        if not Path(paths["manifest"]).is_file():
            raise FileNotFoundError(
                f"Bronze manifest not found: "
                f"{paths['manifest']}"
            )

        # 4. Validate dataset configurations
        for dataset_name in processing_order:

            if dataset_name not in source_config["datasets"]:
                raise ValueError(
                    f"Missing source config: {dataset_name}"
                )

            if dataset_name not in silver_config["datasets"]:
                raise ValueError(
                    f"Missing Silver config: {dataset_name}"
                )

        # 5. Initialize Spark
        spark = get_spark_session(
            app_name=spark_config["app_name"],
            master=spark_config["master"],
            driver_memory=spark_config["driver_memory"]
        )

        parent_datasets = {}

        logger.info("Silver pipeline initialized")

        # 6. Process datasets
        for dataset_name in processing_order:

            bronze_df = None

            try:

                logger.info(
                    "Processing dataset: %s",
                    dataset_name
                )

                dataset_source = source_config["datasets"][
                    dataset_name
                ]

                dataset_silver = silver_config["datasets"][
                    dataset_name
                ]

                # Read Bronze
                bronze_df = read_bronze(
                    spark=spark,
                    dataset_name=dataset_name,
                    manifest_path=paths["manifest"]
                )

                # Persist Bronze DataFrame
                bronze_df.persist(
                    StorageLevel.MEMORY_AND_DISK
                )

                logger.info(
                    "Persistence registered | dataset=%s",
                    dataset_name
                )

                # Clean and validate
                valid_df, quarantine, metrics = process_dataset(
                    bronze_df,
                    dataset_name,
                    dataset_source,
                    dataset_silver
                )

                # Validate relationships
                valid_df, fk_quarantine, fk_metrics = (
                    process_relationships(
                        valid_df,
                        dataset_name,
                        dataset_silver,
                        parent_datasets
                    )
                )

                quarantine.update(fk_quarantine)

                # Calculate metrics
                input_count = metrics["input_records"]
                valid_count = fk_metrics["valid_records"]
                duplicate_count = metrics["duplicate_records"]

                quarantine_count = (
                    metrics["quarantined_records"]
                    + fk_metrics["referential_integrity_failures"]
                )

                # Record reconciliation
                if input_count != (
                    valid_count
                    + duplicate_count
                    + quarantine_count
                ):
                    raise RuntimeError(
                        f"Reconciliation failed: {dataset_name}"
                    )

                # Write quarantine
                written_quarantine = write_quarantine(
                    quarantine=quarantine,
                    dataset_name=dataset_name,
                    base_path=paths["quarantine"],
                    run_id=str(audit.run_id)
                )

                if sum(written_quarantine.values()) != quarantine_count:
                    raise RuntimeError(
                        f"Quarantine count mismatch: {dataset_name}"
                    )

                # Write Silver
                output_path = str(
                    Path(paths["silver"]) / dataset_name
                )

                write_silver(
                    df=valid_df,
                    output_path=output_path,
                    mode=silver_config["write_mode"]
                )

                # Register parent from stored Silver output
                parent_datasets[dataset_name] = (
                    spark.read.parquet(output_path)
                )

                # Dataset-level audit metrics
                dataset_metrics = {
                    "input_records": input_count,
                    "valid_records": valid_count,
                    "quarantined_records": quarantine_count,
                    "duplicate_records": duplicate_count
                }

                for metric_name, value in dataset_metrics.items():

                    audit.add_metric(
                        f"{dataset_name}_{metric_name}",
                        value
                    )

                total_input += input_count
                total_valid += valid_count
                total_quarantined += quarantine_count
                total_duplicates += duplicate_count

                successful_datasets += 1

                logger.info(
                    "Dataset completed | dataset=%s | metrics=%s",
                    dataset_name,
                    dataset_metrics
                )

            finally:

                # Release cached Bronze resources
                if bronze_df is not None:

                    bronze_df.unpersist(blocking=True)

                    logger.info(
                        "Cache released | dataset=%s",
                        dataset_name
                    )

        # 7. Pipeline-level reconciliation
        if total_input != (
            total_valid
            + total_quarantined
            + total_duplicates
        ):
            raise RuntimeError(
                "Pipeline reconciliation failed"
            )

        status = "SUCCESS"

        logger.info(
            "Silver pipeline completed successfully"
        )

    except Exception as exc:

        pipeline_error = str(exc)

        logger.exception("Silver pipeline failed")

        raise

    finally:

        try:

            if audit is not None:

                audit.add_metric(
                    "successful_datasets",
                    successful_datasets
                )

                audit.add_metric(
                    "total_input_records",
                    total_input
                )

                audit.add_metric(
                    "total_valid_records",
                    total_valid
                )

                audit.add_metric(
                    "total_quarantined_records",
                    total_quarantined
                )

                audit.add_metric(
                    "total_duplicate_records",
                    total_duplicates
                )

                audit.finish(
                    status=status,
                    error=pipeline_error
                )

        finally:

            if spark is not None:
                spark.stop()


if __name__ == "__main__":
    main()