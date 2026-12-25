import pytest

from src.silver.deduplication import deduplicate_records


def test_single_primary_key(spark):

    df = spark.createDataFrame(
        [(1, "A"), (1, "A"), (2, "B")],
        ["id", "name"]
    )

    result = deduplicate_records(df, ["id"])

    assert result.count() == 2


def test_composite_primary_key(spark):

    df = spark.createDataFrame(
        [(1, 1), (1, 1), (1, 2), (2, 1)],
        ["order_id", "item_id"]
    )

    result = deduplicate_records(
        df, ["order_id", "item_id"]
    )

    assert result.count() == 3


def test_latest_record(spark):

    df = spark.createDataFrame(
        [
            (1, "Created", 100),
            (1, "Shipped", 200),
            (1, "Delivered", 300)
        ],
        ["order_id", "status", "updated_at"]
    )

    result = deduplicate_records(
        df,
        ["order_id"],
        ["updated_at"]
    )

    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["status"] == "Delivered"


def test_missing_primary_key(spark):

    df = spark.createDataFrame(
        [(1, "A")],
        ["id", "name"]
    )

    with pytest.raises(ValueError):
        deduplicate_records(df, ["customer_id"])


def test_empty_primary_keys(spark):

    df = spark.createDataFrame(
        [(1, "A")],
        ["id", "name"]
    )

    with pytest.raises(ValueError):
        deduplicate_records(df, [])


def test_missing_order_column(spark):

    df = spark.createDataFrame(
        [(1, "A")],
        ["id", "name"]
    )

    with pytest.raises(ValueError):
        deduplicate_records(
            df, ["id"], ["updated_at"]
        )


def test_null_order_value(spark):

    df = spark.createDataFrame(
        [(1, "Old", None), (1, "New", 100)],
        ["id", "status", "updated_at"]
    )

    result = deduplicate_records(
        df, ["id"], ["updated_at"]
    )

    assert result.collect()[0]["status"] == "New"


def test_empty_dataframe(spark):

    df = spark.createDataFrame(
        [], "id INT, name STRING"
    )

    result = deduplicate_records(df, ["id"])

    assert result.count() == 0


def test_schema_preservation(spark):

    df = spark.createDataFrame(
        [(1, "A", 100), (1, "B", 200)],
        ["id", "name", "updated_at"]
    )

    result = deduplicate_records(
        df, ["id"], ["updated_at"]
    )

    assert result.schema == df.schema


def test_multiple_order_columns(spark):

    df = spark.createDataFrame(
        [
            (1, "A", 100, 1),
            (1, "B", 100, 2)
        ],
        ["id", "name", "updated_at", "version"]
    )

    result = deduplicate_records(
        df,
        ["id"],
        ["updated_at", "version"]
    )

    assert result.collect()[0]["name"] == "B"