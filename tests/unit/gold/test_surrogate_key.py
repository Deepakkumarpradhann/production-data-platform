import pytest

from src.gold.surrogate_key import generate_surrogate_key


def test_surrogate_key_generation(spark):

    df = spark.createDataFrame(
        [("C001",), ("C002",)],
        ["customer_id"]
    )

    result = generate_surrogate_key(
        df, ["customer_id"], "customer_key"
    )

    assert "customer_key" in result.columns
    assert result.count() == 2
    assert result.select("customer_key").distinct().count() == 2


def test_surrogate_key_deterministic(spark):

    df = spark.createDataFrame(
        [("C001",), ("C002",)],
        ["customer_id"]
    )

    first = generate_surrogate_key(
        df, ["customer_id"], "customer_key"
    )

    second = generate_surrogate_key(
        df, ["customer_id"], "customer_key"
    )

    assert first.collect() == second.collect()


def test_same_business_key_same_hash(spark):

    df = spark.createDataFrame(
        [("C001",), ("C001",)],
        ["customer_id"]
    )

    result = generate_surrogate_key(
        df, ["customer_id"], "customer_key"
    )

    assert result.select("customer_key").distinct().count() == 1


def test_composite_business_key(spark):

    df = spark.createDataFrame(
        [("O001", 1), ("O001", 2)],
        ["order_id", "item_id"]
    )

    result = generate_surrogate_key(
        df,
        ["order_id", "item_id"],
        "item_key"
    )

    assert result.select("item_key").distinct().count() == 2


def test_missing_business_key(spark):

    df = spark.createDataFrame(
        [("C001",)],
        ["customer_id"]
    )

    with pytest.raises(ValueError):

        generate_surrogate_key(
            df, ["invalid_column"], "customer_key"
        )


def test_empty_business_keys(spark):

    df = spark.createDataFrame(
        [("C001",)],
        ["customer_id"]
    )

    with pytest.raises(ValueError):

        generate_surrogate_key(
            df, [], "customer_key"
        )


def test_sha256_key_length(spark):

    df = spark.createDataFrame(
        [("C001",)],
        ["customer_id"]
    )

    result = generate_surrogate_key(
        df, ["customer_id"], "customer_key"
    )

    assert len(result.first()["customer_key"]) == 64


def test_duplicate_business_key_columns(spark):

    df = spark.createDataFrame(
        [("C001",)],
        ["customer_id"]
    )

    with pytest.raises(ValueError):

        generate_surrogate_key(
            df,
            ["customer_id", "customer_id"],
            "customer_key"
        )
