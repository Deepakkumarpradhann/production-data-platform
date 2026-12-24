from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType
)

from src.validation.corrupt_records import (
    CORRUPT_COLUMN,
    add_corrupt_record_field,
    split_corrupt_records
)

from src.validation.quarantine import (
    add_quarantine_metadata,
    write_quarantine
)


def test_malformed_csv_quarantine(spark, tmp_path):

    csv_path = tmp_path / "transactions.csv"

    csv_path.write_text(
        "id,amount\n"
        "101,500\n"
        "102,800\n"
        "103,abc\n"
        "104,1200\n"
        "105,xyz\n",
        encoding="utf-8"
    )

    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("amount", IntegerType(), True)
    ])

    schema = add_corrupt_record_field(schema)

    config_key = (
        "spark.sql.csv.parser.columnPruning.enabled"
    )

    previous_value = spark.conf.get(config_key)

    spark.conf.set(config_key, "false")

    df = None

    try:

        df = (
            spark.read
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .option(
                "columnNameOfCorruptRecord",
                CORRUPT_COLUMN
            )
            .schema(schema)
            .csv(str(csv_path))
            .cache()
        )

        source_count = df.count()

        valid_df, corrupt_df = split_corrupt_records(df)

        valid_count = valid_df.count()
        corrupt_count = corrupt_df.count()

        assert source_count == 5
        assert valid_count == 3
        assert corrupt_count == 2

        assert source_count == (
            valid_count + corrupt_count
        )

        quarantine_df = add_quarantine_metadata(
            corrupt_df,
            dataset_name="transactions",
            run_id="INTEGRATION_TEST_001"
        )

        output_path = write_quarantine(
            quarantine_df,
            dataset_name="transactions",
            batch_id="c" * 64,
            base_path=str(tmp_path / "quarantine")
        )

        result = spark.read.parquet(output_path)

        assert result.count() == 2

        rejected_records = {
            row[CORRUPT_COLUMN]
            for row in result.select(
                CORRUPT_COLUMN
            ).collect()
        }

        assert rejected_records == {
            "103,abc",
            "105,xyz"
        }

        print("Source records:", source_count)
        print("Valid records:", valid_count)
        print("Corrupt records:", corrupt_count)
        print("Reconciliation: PASSED")

    finally:

        if df is not None:
            df.unpersist()

        spark.conf.set(
            config_key,
            previous_value
        )
