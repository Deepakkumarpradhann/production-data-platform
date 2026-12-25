import pytest

from src.silver.referential_integrity import (
    validate_referential_integrity
)


def test_valid_foreign_keys(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"]
    )

    child = spark.createDataFrame(
        [(101, 1), (102, 2)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 2
    assert invalid.count() == 0


def test_orphan_records(spark):

    parent = spark.createDataFrame(
        [(1,)],
        ["customer_id"]
    )

    child = spark.createDataFrame(
        [(101, 1), (102, 999)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 1
    assert invalid.count() == 1

    row = invalid.collect()[0]

    assert row["customer_id"] == 999
    assert row["_referential_integrity_error"] == (
        "FOREIGN_KEY_NOT_FOUND"
    )


def test_different_key_names(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)],
        ["id"]
    )

    child = spark.createDataFrame(
        [(101, 1)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["id"]
    )

    assert valid.count() == 1
    assert invalid.count() == 0


def test_composite_keys(spark):

    parent = spark.createDataFrame(
        [(1, 1), (1, 2)],
        ["order_id", "item_id"]
    )

    child = spark.createDataFrame(
        [(1, 1), (1, 3)],
        ["order_id", "item_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["order_id", "item_id"],
        ["order_id", "item_id"]
    )

    assert valid.count() == 1
    assert invalid.count() == 1


def test_duplicate_parent_keys(spark):

    parent = spark.createDataFrame(
        [(1,), (1,), (1,)],
        ["customer_id"]
    )

    child = spark.createDataFrame(
        [(101, 1)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 1
    assert invalid.count() == 0


def test_null_foreign_key(spark):

    parent = spark.createDataFrame(
        [(1,)],
        "customer_id INT"
    )

    child = spark.createDataFrame(
        [(101, None)],
        "order_id INT, customer_id INT"
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 0
    assert invalid.count() == 1


def test_empty_parent(spark):

    parent = spark.createDataFrame(
        [], "customer_id INT"
    )

    child = spark.createDataFrame(
        [(101, 1)],
        "order_id INT, customer_id INT"
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 0
    assert invalid.count() == 1


def test_empty_child(spark):

    parent = spark.createDataFrame(
        [(1,)], "customer_id INT"
    )

    child = spark.createDataFrame(
        [], "order_id INT, customer_id INT"
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() == 0
    assert invalid.count() == 0


def test_missing_key(spark):

    df = spark.createDataFrame(
        [(1,)], ["id"]
    )

    with pytest.raises(ValueError):
        validate_referential_integrity(
            df, df, ["customer_id"], ["id"]
        )


def test_key_count_mismatch(spark):

    df = spark.createDataFrame(
        [(1, 2)], ["id", "item_id"]
    )

    with pytest.raises(ValueError):
        validate_referential_integrity(
            df, df, ["id", "item_id"], ["id"]
        )


def test_schema_preservation(spark):

    parent = spark.createDataFrame(
        [(1,)], ["customer_id"]
    )

    child = spark.createDataFrame(
        [(101, 1)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.schema == child.schema

    assert "_referential_integrity_error" in invalid.columns


def test_record_count_preservation(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)], ["customer_id"]
    )

    child = spark.createDataFrame(
        [(101, 1), (102, 2), (103, 999)],
        ["order_id", "customer_id"]
    )

    valid, invalid = validate_referential_integrity(
        child, parent,
        ["customer_id"], ["customer_id"]
    )

    assert valid.count() + invalid.count() == child.count()