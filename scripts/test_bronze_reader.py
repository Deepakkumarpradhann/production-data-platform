from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.silver.bronze_reader import read_bronze


def main():

    spark = get_spark_session(
        app_name="BronzeReaderTest"
    )

    try:

        # Test 1: Historical Bronze data

        sellers_df = read_bronze(
            spark,
            dataset_name="sellers"
        )

        sellers_count = sellers_df.count()

        print("\n===== HISTORICAL BRONZE TEST =====")
        print("Seller records:", sellers_count)

        assert sellers_count == 3095
        assert "_batch_id" in sellers_df.columns
        assert "_corrupt_record" in sellers_df.columns

        sellers_df.printSchema()
        sellers_df.show(5, truncate=False)

        # Test 2: New hash-based Bronze data

        payments_df = read_bronze(
            spark,
            dataset_name="payments",
            manifest_path="data/e2e_test/manifest.json"
        )

        total_count = payments_df.count()

        valid_count = payments_df.filter(
            F.col("_corrupt_record").isNull()
        ).count()

        corrupt_count = payments_df.filter(
            F.col("_corrupt_record").isNotNull()
        ).count()

        print("\n===== HASH-BASED BRONZE TEST =====")
        print("Payment records:", total_count)
        print("Valid records:", valid_count)
        print("Corrupt records:", corrupt_count)

        assert total_count == 5
        assert valid_count == 3
        assert corrupt_count == 2

        payments_df.show(truncate=False)

        print("\nBRONZE READER TEST PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()