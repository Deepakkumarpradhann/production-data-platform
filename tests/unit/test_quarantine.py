import pytest

from src.validation.corrupt_records import (
    CORRUPT_COLUMN,
    split_corrupt_records
)

from src.validation.quarantine import (
    add_quarantine_metadata,
    write_quarantine
)


def test_split_corrupt_records(spark):

    df = spark.createDataFrame(
        [
            (101, "500", None),
            (102, "800", None),
            (103, None, "103,abc")
        ],
        ["id", "amount", CORRUPT_COLUMN]
    )

    valid_df, corrupt_df = split_corrupt_records(df)

    assert valid_df.count() == 2
    assert corrupt_df.count() == 1

    assert CORRUPT_COLUMN not in valid_df.columns
    assert CORRUPT_COLUMN in corrupt_df.columns


def test_missing_corrupt_column(spark):

    df = spark.createDataFrame(
        [(101, "500")],
        ["id", "amount"]
    )

    with pytest.raises(ValueError):
        split_corrupt_records(df)


def test_quarantine_metadata(spark):

    df = spark.createDataFrame(
        [(103, "103,abc")],
        ["id", CORRUPT_COLUMN]
    )

    result = add_quarantine_metadata(
        df,
        dataset_name="orders",
        run_id="TEST_RUN_001"
    )

    row = result.first()

    assert row["_dataset_name"] == "orders"

    assert row["_quarantine_run_id"] == "TEST_RUN_001"

    assert row["_rejection_reason"] == (
        "MALFORMED_CSV_RECORD"
    )

    assert row["_quarantine_timestamp"] is not None


def test_quarantine_writer(spark, tmp_path):

    df = spark.createDataFrame(
        [(103, "103,abc")],
        ["id", CORRUPT_COLUMN]
    )

    output_path = write_quarantine(
        df,
        dataset_name="orders",
        batch_id="a" * 64,
        base_path=str(tmp_path)
    )

    result = spark.read.parquet(output_path)

    assert result.count() == 1

    assert result.first()[CORRUPT_COLUMN] == "103,abc"


def test_quarantine_retry(spark, tmp_path):

    df = spark.createDataFrame(
        [(103, "103,abc")],
        ["id", CORRUPT_COLUMN]
    )

    for attempt in range(2):

        output_path = write_quarantine(
            df,
            dataset_name="orders",
            batch_id="b" * 64,
            base_path=str(tmp_path)
        )

    result = spark.read.parquet(output_path)

    assert result.count() == 1
