import pytest

from src.silver.business_rules import validate_business_rules


def test_valid_records(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "price"]
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 2
    assert invalid.count() == 0


def test_invalid_records(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, -50)],
        ["id", "price"]
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 1
    assert invalid.count() == 1

    assert invalid.collect()[0]["_business_rule_errors"] == [
        "invalid_price"
    ]


def test_multiple_rule_failures(spark):

    df = spark.createDataFrame(
        [(1, -100, -20)],
        ["id", "price", "freight"]
    )

    rules = {
        "invalid_price": "price > 0",
        "invalid_freight": "freight >= 0"
    }

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 0

    errors = invalid.collect()[0]["_business_rule_errors"]

    assert set(errors) == {
        "invalid_price",
        "invalid_freight"
    }


def test_null_values(spark):

    df = spark.createDataFrame(
        [(1, None), (2, 100)],
        "id INT, price INT"
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 1
    assert invalid.count() == 1


def test_empty_rules(spark):

    df = spark.createDataFrame(
        [(1, 100)],
        ["id", "price"]
    )

    valid, invalid = validate_business_rules(df, {})

    assert valid.count() == 1
    assert invalid.count() == 0
    assert "_business_rule_errors" in invalid.columns


def test_empty_dataframe(spark):

    df = spark.createDataFrame(
        [], "id INT, price INT"
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 0
    assert invalid.count() == 0


def test_schema_preservation(spark):

    df = spark.createDataFrame(
        [(1, 100)],
        ["id", "price"]
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.schema == df.schema
    assert "_business_rule_errors" in invalid.columns


def test_reserved_column(spark):

    df = spark.createDataFrame(
        [(1, "existing")],
        ["id", "_business_rule_errors"]
    )

    with pytest.raises(ValueError):
        validate_business_rules(df, {"valid_id": "id > 0"})


def test_review_score_boundary(spark):

    df = spark.createDataFrame(
        [(1,), (5,), (0,), (6,)],
        ["review_score"]
    )

    rules = {
        "invalid_review_score":
            "review_score BETWEEN 1 AND 5"
    }

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() == 2
    assert invalid.count() == 2


def test_record_count_preservation(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, -20), (3, 300)],
        ["id", "price"]
    )

    rules = {"invalid_price": "price > 0"}

    valid, invalid = validate_business_rules(df, rules)

    assert valid.count() + invalid.count() == df.count()