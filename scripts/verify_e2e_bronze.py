from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session


def main():

    spark = get_spark_session(
        app_name="BronzeE2EVerification"
    )

    try:

        bronze_df = spark.read.parquet(
            "data/e2e_test/bronze/payments"
        )

        quarantine_df = spark.read.parquet(
            "data/e2e_test/quarantine/payments"
        )

        bronze_count = bronze_df.count()

        valid_count = bronze_df.filter(
            F.col("_corrupt_record").isNull()
        ).count()

        corrupt_count = bronze_df.filter(
            F.col("_corrupt_record").isNotNull()
        ).count()

        quarantine_count = quarantine_df.count()

        print("\n===== PHYSICAL DATA VERIFICATION =====")

        print("Bronze records:", bronze_count)
        print("Valid records:", valid_count)
        print("Corrupt records:", corrupt_count)
        print("Quarantine records:", quarantine_count)

        print("\n===== BRONZE DATA =====")

        bronze_df.show(truncate=False)

        print("\n===== QUARANTINE DATA =====")

        quarantine_df.select(
            "_corrupt_record",
            "_rejection_reason"
        ).show(truncate=False)

        assert bronze_count == 5
        assert valid_count == 3
        assert corrupt_count == 2
        assert quarantine_count == 2

        assert bronze_count == valid_count + corrupt_count

        rejected_records = {
            row["_corrupt_record"]
            for row in quarantine_df.select(
                "_corrupt_record"
            ).collect()
        }

        assert rejected_records == {
            "ORD003,abc,credit_card,3,350.00",
            "ORD005,1,credit_card,2,xyz"
        }

        print("\nE2E DATA VERIFICATION PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()