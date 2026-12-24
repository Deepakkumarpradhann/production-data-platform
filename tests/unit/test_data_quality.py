from src.validation.data_quality import (
    check_nulls,
    check_duplicates,
    check_primary_key
)


def test_null_check(spark):

    df = spark.createDataFrame(
        [(1, "Deepak"), (2, None)],
        ["id", "name"]
    )

    result = check_nulls(df, ["name"])

    assert result["name"] == 1


def test_duplicate_check(spark):

    df = spark.createDataFrame(
        [(1, "A"), (1, "B"), (2, "C")],
        ["id", "name"]
    )

    result = check_duplicates(df, ["id"])

    assert result.count() == 1


def test_valid_primary_key(spark):

    df = spark.createDataFrame(
        [(1,), (2,), (3,)],
        ["id"]
    )

    result = check_primary_key(df, ["id"])

    assert result["passed"] is True


def test_invalid_primary_key(spark):

    df = spark.createDataFrame(
        [(1,), (1,), (None,)],
        ["id"]
    )

    result = check_primary_key(df, ["id"])

    assert result["passed"] is False
    assert result["null_counts"]["id"] == 1
    assert result["duplicate_groups"] == 1


def test_composite_primary_key(spark):

    df = spark.createDataFrame(
        [(1, 1), (1, 2), (2, 1)],
        ["order_id", "item_id"]
    )

    result = check_primary_key(
        df, ["order_id", "item_id"]
    )

    assert result["passed"] is True
