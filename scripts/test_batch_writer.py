from src.bronze.batch_writer import write_batch
from src.bronze.bronze_ingestion import add_ingestion_metadata
from src.ingestion.csv_reader import read_csv
from src.utils.config_reader import load_config
from src.utils.file_hash import calculate_file_hash
from src.utils.spark_session import get_spark_session


def main():

    spark = get_spark_session(
        app_name="BatchIdempotencyTest"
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
        print("Batch ID:", batch_id)

        for attempt in range(1, 4):

            bronze_df = add_ingestion_metadata(
                df,
                run_id=f"TEST_RUN_{attempt}"
            )

            output_path = write_batch(
                bronze_df,
                dataset_name="sellers",
                batch_id=batch_id,
                base_path="data/test_bronze_batches"
            )

            target_df = spark.read.parquet(output_path)

            target_count = target_df.count()

            print(
                f"Attempt {attempt}: "
                f"Target records = {target_count}"
            )

            assert target_count == source_count, (
                "Record count mismatch"
            )

            target_run_ids = {
                row["_run_id"]
                for row in target_df.select(
                    "_run_id"
                ).distinct().collect()
            }

            assert target_run_ids == {
                f"TEST_RUN_{attempt}"
            }, "Previous execution records found"

        print("\nBATCH IDEMPOTENCY TEST PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()