import pytest

from src.silver.relationship_processor import (
    process_relationships
)


def test_valid_foreign_keys(spark):

    customers = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"]
    )

    orders = spark.createDataFrame(
        [(101, 1), (102, 2)],
        ["order_id", "customer_id"]
    )

    config = {
        "foreign_keys": [
            {
                "parent_dataset": "customers",
                "child_columns": ["customer_id"],
                "parent_columns": ["customer_id"]
            }
        ]
    }

    valid, quarantine, metrics = process_relationships(
        orders,
        "orders",
        config,
        {"customers": customers}
    )

    assert valid.count() == 2
    assert metrics["referential_integrity_failures"] == 0


def test_orphan_records(spark):

    customers = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"]
    )

    orders = spark.createDataFrame(
        [(101, 1), (102, 999)],
        ["order_id", "customer_id"]
    )

    config = {
        "foreign_keys": [
            {
                "parent_dataset": "customers",
                "child_columns": ["customer_id"],
                "parent_columns": ["customer_id"]
            }
        ]
    }

    valid, quarantine, metrics = process_relationships(
        orders,
        "orders",
        config,
        {"customers": customers}
    )

    assert valid.count() == 1
    assert metrics["referential_integrity_failures"] == 1
    assert quarantine["foreign_key_customers_0"].count() == 1


def test_missing_parent_dataset(spark):

    orders = spark.createDataFrame(
        [(101, 1)],
        ["order_id", "customer_id"]
    )

    config = {
        "foreign_keys": [
            {
                "parent_dataset": "customers",
                "child_columns": ["customer_id"],
                "parent_columns": ["customer_id"]
            }
        ]
    }

    with pytest.raises(
        ValueError,
        match="Parent dataset unavailable"
    ):

        process_relationships(
            orders,
            "orders",
            config,
            {}
        )


def test_no_foreign_keys(spark):

    customers = spark.createDataFrame(
        [(1,), (2,)],
        ["customer_id"]
    )

    valid, quarantine, metrics = process_relationships(
        customers,
        "customers",
        {},
        {}
    )

    assert valid.count() == 2
    assert quarantine == {}
    assert metrics["referential_integrity_failures"] == 0


def test_multiple_foreign_keys(spark):

    orders = spark.createDataFrame(
        [(101,), (102,)],
        ["order_id"]
    )

    products = spark.createDataFrame(
        [(1,), (2,)],
        ["product_id"]
    )

    items = spark.createDataFrame(
        [(101, 1), (999, 1), (102, 999), (999, 999)],
        ["order_id", "product_id"]
    )

    config = {
        "foreign_keys": [
            {
                "parent_dataset": "orders",
                "child_columns": ["order_id"],
                "parent_columns": ["order_id"]
            },
            {
                "parent_dataset": "products",
                "child_columns": ["product_id"],
                "parent_columns": ["product_id"]
            }
        ]
    }

    valid, quarantine, metrics = process_relationships(
        items,
        "order_items",
        config,
        {
            "orders": orders,
            "products": products
        }
    )

    assert valid.count() == 1
    assert metrics["referential_integrity_failures"] == 3

    assert metrics["foreign_key_orders_0"] == 2
    assert metrics["foreign_key_products_1"] == 1

    assert metrics["relationship_input_records"] == (
        metrics["valid_records"]
        + metrics["referential_integrity_failures"]
    )
    