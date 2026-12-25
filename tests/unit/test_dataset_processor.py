import pytest

from src.silver.dataset_processor import process_dataset


def test_successful_processing(spark):

    df = spark.createDataFrame(
        [(1, " Rahul "), (2, " Amit ")],
        ["id", "name"]
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "customers",
        {"primary_keys": ["id"]},
        {"required_columns": ["name"]}
    )

    assert valid.count() == 2
    assert metrics["input_records"] == 2
    assert metrics["quarantined_records"] == 0

    assert {
        row["name"] for row in valid.collect()
    } == {"Rahul", "Amit"}


def test_duplicate_records(spark):

    df = spark.createDataFrame(
        [(1, "A"), (1, "A"), (2, "B")],
        ["id", "name"]
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "customers",
        {"primary_keys": ["id"]},
        {}
    )

    assert valid.count() == 2
    assert metrics["duplicate_records"] == 1


def test_missing_required_values(spark):

    df = spark.createDataFrame(
        [(1, None), (2, "A")],
        "id INT, name STRING"
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "customers",
        {"primary_keys": ["id"]},
        {"required_columns": ["name"]}
    )

    assert valid.count() == 1
    assert metrics["missing_required"] == 1
    assert metrics["quarantined_records"] == 1


def test_business_rule_failure(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, -50)],
        ["id", "price"]
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "order_items",
        {"primary_keys": ["id"]},
        {
            "business_rules": {
                "invalid_price": "price > 0"
            }
        }
    )

    assert valid.count() == 1
    assert metrics["business_rule_failures"] == 1


def test_corrupt_records(spark):

    df = spark.createDataFrame(
        [(1, None), (2, "invalid csv")],
        "id INT, _corrupt_record STRING"
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "customers",
        {"primary_keys": ["id"]},
        {}
    )

    assert valid.count() == 1
    assert metrics["corrupt_records"] == 1


def test_case_standardization(spark):

    df = spark.createDataFrame(
        [(1, "BANGALORE", "ka")],
        ["id", "city", "state"]
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "customers",
        {"primary_keys": ["id"]},
        {
            "lowercase_columns": ["city"],
            "uppercase_columns": ["state"]
        }
    )

    row = valid.collect()[0]

    assert row["city"] == "bangalore"
    assert row["state"] == "KA"


def test_without_primary_keys(spark):

    df = spark.createDataFrame(
        [(1, "A"), (1, "A")],
        ["id", "name"]
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "geolocation",
        {"primary_keys": []},
        {}
    )

    assert valid.count() == 2
    assert metrics["duplicate_records"] == 0


def test_record_reconciliation(spark):

    df = spark.createDataFrame(
        [
            (1, 100),
            (1, 100),
            (2, -50),
            (3, None),
            (4, 200)
        ],
        "id INT, price INT"
    )

    valid, quarantine, metrics = process_dataset(
        df,
        "order_items",
        {"primary_keys": ["id"]},
        {
            "required_columns": ["price"],
            "business_rules": {
                "invalid_price": "price > 0"
            }
        }
    )

    assert metrics["input_records"] == 5
    assert metrics["processed_records"] == 2
    assert metrics["duplicate_records"] == 1
    assert metrics["quarantined_records"] == 2

    assert metrics["input_records"] == (
        metrics["processed_records"]
        + metrics["duplicate_records"]
        + metrics["quarantined_records"]
    )