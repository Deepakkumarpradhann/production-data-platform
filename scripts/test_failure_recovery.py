from pathlib import Path
from tempfile import TemporaryDirectory

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.utils.file_hash import calculate_file_hash

from src.ingestion.csv_reader import read_csv
from src.metadata.ingestion_manifest import IngestionManifest
from src.bronze.bronze_ingestion import add_ingestion_metadata
from src.bronze.batch_writer import write_batch


class SimulatedPipelineFailure(Exception):
    pass


def main():

    spark = get_spark_session(
        app_name="FailureRecoveryTest"
    )

    try:

        config = load_config("config/sources.yaml")

        source_path = (
            "data/source/olist/olist_sellers_dataset.csv"
        )

        batch_id = calculate_file_hash(source_path)

        df = read_csv(spark, config, "sellers")

        source_count = df.count()

        print("Source records:", source_count)

        with TemporaryDirectory() as temp_dir:

            manifest_path = str(
                Path(temp_dir) / "manifest.json"
            )

            base_path = str(
                Path(temp_dir) / "bronze"
            )

            manifest = IngestionManifest(
                manifest_path=manifest_path
            )

            # FIRST EXECUTION

            print("\n===== FIRST EXECUTION =====")

            try:

                bronze_df = add_ingestion_metadata(
                    df,
                    run_id="FAILED_RUN_001"
                )

                output_path = write_batch(
                    bronze_df,
                    dataset_name="sellers",
                    batch_id=batch_id,
                    base_path=base_path
                )

                print("Parquet write successful")

                # Simulate failure before manifest update

                raise SimulatedPipelineFailure(
                    "Application crashed before manifest update"
                )

            except SimulatedPipelineFailure as exc:

                print("Simulated failure:", str(exc))

            # VERIFY FAILED EXECUTION

            manifest = IngestionManifest(
                manifest_path=manifest_path
            )

            assert not manifest.is_processed(
                "sellers", batch_id
            )

            print("Manifest status: NOT REGISTERED")

            first_count = spark.read.parquet(
                output_path
            ).count()

            assert first_count == source_count

            print("Existing target records:", first_count)

            # RETRY EXECUTION

            print("\n===== RETRY EXECUTION =====")

            bronze_df = add_ingestion_metadata(
                df,
                run_id="RETRY_RUN_002"
            )

            retry_path = write_batch(
                bronze_df,
                dataset_name="sellers",
                batch_id=batch_id,
                base_path=base_path
            )

            assert output_path == retry_path

            target_df = spark.read.parquet(
                retry_path
            )

            target_count = target_df.count()

            assert target_count == source_count

            # CONTENT RECONCILIATION

            target_data = target_df.select(
                *df.columns
            )

            assert df.exceptAll(
                target_data
            ).limit(1).count() == 0

            assert target_data.exceptAll(
                df
            ).limit(1).count() == 0

            # VERIFY RUN METADATA

            run_ids = {
                row["_run_id"]
                for row in target_df.select(
                    "_run_id"
                ).distinct().collect()
            }

            assert run_ids == {"RETRY_RUN_002"}

            # REGISTER SUCCESSFUL RETRY

            manifest.mark_success(
                dataset_name="sellers",
                file_hash=batch_id,
                run_id="RETRY_RUN_002",
                source_records=source_count,
                output_path=retry_path
            )

            # VERIFY PERSISTED MANIFEST

            reloaded_manifest = IngestionManifest(
                manifest_path=manifest_path
            )

            assert reloaded_manifest.is_processed(
                "sellers", batch_id
            )

            print("Retry target records:", target_count)
            print("Content reconciliation: PASSED")
            print("Run metadata validation: PASSED")
            print("Manifest status: SUCCESS")

            print("\nFAILURE RECOVERY TEST PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()