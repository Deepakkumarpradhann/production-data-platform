from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.ingestion.csv_reader import read_csv

from src.bronze.bronze_ingestion import (
    add_ingestion_metadata,
    write_bronze
)


def main():

    spark = get_spark_session(
        app_name="BronzeWriterTest"
    )

    try:

        config = load_config("config/sources.yaml")

        df = read_csv(spark, config, "sellers")

        source_count = df.count()

        bronze_df = add_ingestion_metadata(
            df,
            run_id="TEST_RUN_001"
        )

        output_path = write_bronze(
            bronze_df,
            dataset_name="sellers",
            base_path="data/test_bronze",
            mode="overwrite"
        )

        saved_df = spark.read.parquet(output_path)

        target_count = saved_df.count()

        print("\n========== BRONZE TEST ==========")

        print("Output path:", output_path)
        print("Source records:", source_count)
        print("Target records:", target_count)

        assert source_count == target_count, (
            "Source and target record count mismatch"
        )

        saved_df.printSchema()

        saved_df.show(5, truncate=False)

        print("BRONZE TEST PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()