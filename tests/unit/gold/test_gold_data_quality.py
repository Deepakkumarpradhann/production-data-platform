from decimal import Decimal

from src.gold.data_quality import (
    validate_primary_key,
    validate_foreign_key,
    validate_business_rules,
    validate_financial_reconciliation
)


# PRIMARY KEY TESTS

def test_primary_key_valid(spark):

    df = spark.createDataFrame(
        [(1,), (2,), (3,)], ["id"]
    )

    result = validate_primary_key(df, "customers", ["id"])

    assert result["passed"] is True


def test_primary_key_duplicate(spark):

    df = spark.createDataFrame(
        [(1,), (1,), (2,)], ["id"]
    )

    result = validate_primary_key(df, "customers", ["id"])

    assert result["passed"] is False
    assert result["duplicate_key_groups"] == 1
    assert result["duplicate_records"] == 1


def test_primary_key_null(spark):

    df = spark.createDataFrame(
        [(1,), (None,)], "id long"
    )

    result = validate_primary_key(df, "customers", ["id"])

    assert result["passed"] is False
    assert result["null_key_records"] == 1


def test_composite_primary_key(spark):

    df = spark.createDataFrame(
        [("O001", 1), ("O001", 2)],
        ["order_id", "item_id"]
    )

    result = validate_primary_key(
        df, "order_items", ["order_id", "item_id"]
    )

    assert result["passed"] is True


def test_primary_key_empty_dataset(spark):

    df = spark.createDataFrame([], "id long")

    result = validate_primary_key(df, "customers", ["id"])

    assert result["passed"] is False


# FOREIGN KEY TESTS

def test_foreign_key_valid(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)], ["id"]
    )

    child = spark.createDataFrame(
        [(1,), (2,), (1,)], ["customer_id"]
    )

    result = validate_foreign_key(
        child, parent,
        "orders", "customers",
        "customer_id", "id"
    )

    assert result["passed"] is True
    assert result["orphan_records"] == 0


def test_foreign_key_orphan(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)], ["id"]
    )

    child = spark.createDataFrame(
        [(1,), (99,)], ["customer_id"]
    )

    result = validate_foreign_key(
        child, parent,
        "orders", "customers",
        "customer_id", "id"
    )

    assert result["passed"] is False
    assert result["orphan_records"] == 1


def test_foreign_key_null(spark):

    parent = spark.createDataFrame(
        [(1,), (2,)], ["id"]
    )

    child = spark.createDataFrame(
        [(1,), (None,)], "customer_id long"
    )

    result = validate_foreign_key(
        child, parent,
        "orders", "customers",
        "customer_id", "id"
    )

    assert result["passed"] is False
    assert result["null_foreign_keys"] == 1


# BUSINESS RULE TESTS

def test_business_rules_valid(spark):

    df = spark.createDataFrame(
        [(100, 10), (200, 20)],
        ["price", "freight"]
    )

    result = validate_business_rules(
        df,
        "order_items",
        {
            "positive_price": "price >= 0",
            "positive_freight": "freight >= 0"
        }
    )

    assert result["passed"] is True
    assert result["failed_rules"] == 0


def test_business_rules_negative_price(spark):

    df = spark.createDataFrame(
        [(100,), (-50,)], ["price"]
    )

    result = validate_business_rules(
        df,
        "order_items",
        {"positive_price": "price >= 0"}
    )

    assert result["passed"] is False
    assert result["failed_rules"] == 1


def test_business_rules_null_value(spark):

    df = spark.createDataFrame(
        [(100,), (None,)], "price long"
    )

    result = validate_business_rules(
        df,
        "order_items",
        {"positive_price": "price >= 0"}
    )

    assert result["passed"] is False


# FINANCIAL RECONCILIATION TESTS

def test_financial_reconciliation_exact_match(spark):

    source = spark.createDataFrame(
        [(Decimal("100.00"),), (Decimal("200.00"),)],
        ["amount"]
    )

    target = spark.createDataFrame(
        [(Decimal("300.00"),)], ["total"]
    )

    result = validate_financial_reconciliation(
        source, target,
        "source", "target",
        "amount", "total"
    )

    assert result["passed"] is True


def test_financial_reconciliation_mismatch(spark):

    source = spark.createDataFrame(
        [(Decimal("300.00"),)], ["amount"]
    )

    target = spark.createDataFrame(
        [(Decimal("299.00"),)], ["total"]
    )

    result = validate_financial_reconciliation(
        source, target,
        "source", "target",
        "amount", "total"
    )

    assert result["passed"] is False


def test_financial_reconciliation_tolerance(spark):

    source = spark.createDataFrame(
        [(Decimal("300.00"),)], ["amount"]
    )

    target = spark.createDataFrame(
        [(Decimal("299.99"),)], ["total"]
    )

    result = validate_financial_reconciliation(
        source, target,
        "source", "target",
        "amount", "total",
        tolerance="0.01"
    )

    assert result["passed"] is True


def test_financial_reconciliation_null(spark):

    source = spark.createDataFrame(
        [(100,), (None,)], "amount long"
    )

    target = spark.createDataFrame(
        [(100,)], ["total"]
    )

    result = validate_financial_reconciliation(
        source, target,
        "source", "target",
        "amount", "total"
    )

    assert result["passed"] is False
