from decimal import Decimal

import pytest

from src.gold.aggregations.daily_sales import build_daily_sales
from src.gold.aggregations.monthly_sales import build_monthly_sales
from src.gold.aggregations.category_performance import build_category_performance
from src.gold.aggregations.seller_performance import build_seller_performance


@pytest.fixture
def aggregation_inputs(spark):

    items = spark.createDataFrame(
        [
            ("O001", "CK1", "PK1", "SK1", 20240101,
             Decimal("100.00"), Decimal("10.00"), Decimal("110.00")),

            ("O002", "CK2", "PK2", "SK2", 20240102,
             Decimal("200.00"), Decimal("20.00"), Decimal("220.00")),

            ("O003", "CK3", "PK1", "SK1", 20240102,
             Decimal("500.00"), Decimal("50.00"), Decimal("550.00"))
        ],
        [
            "order_id",
            "customer_key",
            "product_key",
            "seller_key",
            "date_key",
            "price",
            "freight_value",
            "total_item_amount"
        ]
    )

    orders = spark.createDataFrame(
        [
            ("O001", True),
            ("O002", True),
            ("O003", False)
        ],
        ["order_id", "is_delivered"]
    )

    customers = spark.createDataFrame(
        [
            ("CK1", "U001"),
            ("CK2", "U001"),
            ("CK3", "U002")
        ],
        ["customer_key", "customer_unique_id"]
    )

    products = spark.createDataFrame(
        [
            ("PK1", "electronics"),
            ("PK2", "furniture")
        ],
        ["product_key", "product_category_name_english"]
    )

    sellers = spark.createDataFrame(
        [
            ("SK1", "S001", "sao paulo", "SP"),
            ("SK2", "S002", "rio de janeiro", "RJ")
        ],
        [
            "seller_key",
            "seller_id",
            "seller_city",
            "seller_state"
        ]
    )

    dates = spark.createDataFrame(
        [
            (20240101, 2024, 1, "2024-01"),
            (20240102, 2024, 1, "2024-01")
        ],
        ["date_key", "year", "month", "year_month"]
    )

    return {
        "items": items,
        "orders": orders,
        "customers": customers,
        "products": products,
        "sellers": sellers,
        "dates": dates
    }


def test_daily_sales_amount(aggregation_inputs):

    d = aggregation_inputs

    result = build_daily_sales(
        d["items"], d["orders"], d["customers"]
    )

    total = sum(
        row["total_sales_amount"]
        for row in result.collect()
    )

    assert total == Decimal("330.00")


def test_daily_sales_delivered_orders(aggregation_inputs):

    d = aggregation_inputs

    result = build_daily_sales(
        d["items"], d["orders"], d["customers"]
    )

    assert sum(
        row["total_orders"]
        for row in result.collect()
    ) == 2


def test_daily_sales_average_order_value(aggregation_inputs):

    d = aggregation_inputs

    result = build_daily_sales(
        d["items"], d["orders"], d["customers"]
    )

    rows = {
        row["date_key"]: row
        for row in result.collect()
    }

    assert rows[20240101]["average_order_value"] == Decimal("110.00")
    assert rows[20240102]["average_order_value"] == Decimal("220.00")


def test_monthly_sales_amount(aggregation_inputs):

    d = aggregation_inputs

    result = build_monthly_sales(
        d["items"],
        d["orders"],
        d["customers"],
        d["dates"]
    )

    assert result.count() == 1

    row = result.first()

    assert row["total_sales_amount"] == Decimal("330.00")
    assert row["total_orders"] == 2
    assert row["average_order_value"] == Decimal("165.00")


def test_monthly_unique_customers(aggregation_inputs):

    d = aggregation_inputs

    row = build_monthly_sales(
        d["items"],
        d["orders"],
        d["customers"],
        d["dates"]
    ).first()

    assert row["unique_customers"] == 1


def test_category_sales(aggregation_inputs):

    d = aggregation_inputs

    result = build_category_performance(
        d["items"], d["orders"], d["products"]
    )

    rows = {
        row["product_category_name_english"]: row
        for row in result.collect()
    }

    assert len(rows) == 2

    assert rows["electronics"]["total_sales_amount"] == Decimal("110.00")
    assert rows["furniture"]["total_sales_amount"] == Decimal("220.00")


def test_category_sales_contribution(aggregation_inputs):

    d = aggregation_inputs

    result = build_category_performance(
        d["items"], d["orders"], d["products"]
    )

    total = sum(
        row["sales_contribution_pct"]
        for row in result.collect()
    )

    assert abs(total - Decimal("100")) <= Decimal("0.001")


def test_seller_ranking(aggregation_inputs):

    d = aggregation_inputs

    result = build_seller_performance(
        d["items"], d["orders"], d["sellers"]
    )

    rows = {
        row["seller_id"]: row
        for row in result.collect()
    }

    assert rows["S002"]["seller_rank"] == 1
    assert rows["S001"]["seller_rank"] == 2


def test_seller_sales_amount(aggregation_inputs):

    d = aggregation_inputs

    result = build_seller_performance(
        d["items"], d["orders"], d["sellers"]
    )

    total = sum(
        row["total_sales_amount"]
        for row in result.collect()
    )

    assert total == Decimal("330.00")


def test_cross_aggregation_reconciliation(aggregation_inputs):

    d = aggregation_inputs

    tables = [
        build_daily_sales(
            d["items"], d["orders"], d["customers"]
        ),
        build_monthly_sales(
            d["items"], d["orders"], d["customers"], d["dates"]
        ),
        build_category_performance(
            d["items"], d["orders"], d["products"]
        ),
        build_seller_performance(
            d["items"], d["orders"], d["sellers"]
        )
    ]

    for table in tables:

        total = sum(
            row["total_sales_amount"]
            for row in table.collect()
        )

        assert total == Decimal("330.00")
