from datetime import datetime
from decimal import Decimal

import pytest

from src.gold.facts.fact_orders import build_fact_orders
from src.gold.facts.fact_order_items import build_fact_order_items
from src.gold.facts.fact_payments import build_fact_payments
from src.gold.dimensions.dim_date import build_dim_date


@pytest.fixture
def fact_inputs(spark):

    orders = spark.createDataFrame(
        [
            (
                "O001", "C001", "delivered",
                datetime(2024, 1, 1),
                datetime(2024, 1, 2),
                datetime(2024, 1, 3),
                datetime(2024, 1, 10),
                datetime(2024, 1, 8)
            )
        ],
        [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]
    )

    customers = spark.createDataFrame(
        [("C001", "CK001")],
        ["customer_id", "customer_key"]
    )

    products = spark.createDataFrame(
        [("P001", "PK001")],
        ["product_id", "product_key"]
    )

    sellers = spark.createDataFrame(
        [("S001", "SK001")],
        ["seller_id", "seller_key"]
    )

    dates = build_dim_date(orders)

    items = spark.createDataFrame(
        [
            (
                "O001", 1, "P001", "S001",
                datetime(2024, 1, 5),
                Decimal("100.00"),
                Decimal("15.00")
            ),
            (
                "O001", 2, "P001", "S001",
                datetime(2024, 1, 5),
                Decimal("200.00"),
                Decimal("20.00")
            )
        ],
        [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value"
        ]
    )

    payments = spark.createDataFrame(
        [
            ("O001", 1, "credit_card", 2, Decimal("300.00")),
            ("O001", 2, "voucher", 1, Decimal("35.00"))
        ],
        [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value"
        ]
    )

    return {
        "orders": orders,
        "customers": customers,
        "products": products,
        "sellers": sellers,
        "dates": dates,
        "items": items,
        "payments": payments
    }


def test_fact_orders_grain(fact_inputs):

    d = fact_inputs

    result = build_fact_orders(
        d["orders"], d["customers"], d["dates"]
    )

    assert result.count() == 1
    assert result.first()["order_id"] == "O001"


def test_fact_orders_delivery_metrics(fact_inputs):

    d = fact_inputs

    row = build_fact_orders(
        d["orders"], d["customers"], d["dates"]
    ).first()

    assert row["delivery_days"] == 9
    assert row["estimated_delivery_days"] == 7
    assert row["delivery_delay_days"] == 2
    assert row["is_delivered"] is True
    assert row["is_late_delivery"] is True
    assert row["is_cancelled"] is False


def test_fact_orders_dimension_mapping(fact_inputs):

    d = fact_inputs

    row = build_fact_orders(
        d["orders"], d["customers"], d["dates"]
    ).first()

    assert row["customer_key"] == "CK001"
    assert row["date_key"] == 20240101


def test_fact_order_items_grain(fact_inputs):

    d = fact_inputs

    result = build_fact_order_items(
        d["items"],
        d["orders"],
        d["customers"],
        d["products"],
        d["sellers"],
        d["dates"]
    )

    assert result.count() == 2

    assert result.select(
        "order_id", "order_item_id"
    ).distinct().count() == 2


def test_fact_order_items_amount(fact_inputs):

    d = fact_inputs

    result = build_fact_order_items(
        d["items"],
        d["orders"],
        d["customers"],
        d["products"],
        d["sellers"],
        d["dates"]
    )

    rows = {
        row["order_item_id"]: row
        for row in result.collect()
    }

    assert rows[1]["total_item_amount"] == Decimal("115.00")
    assert rows[2]["total_item_amount"] == Decimal("220.00")


def test_fact_order_items_dimension_mapping(fact_inputs):

    d = fact_inputs

    result = build_fact_order_items(
        d["items"],
        d["orders"],
        d["customers"],
        d["products"],
        d["sellers"],
        d["dates"]
    )

    for row in result.collect():

        assert row["customer_key"] == "CK001"
        assert row["product_key"] == "PK001"
        assert row["seller_key"] == "SK001"
        assert row["date_key"] == 20240101


def test_fact_payments_grain(fact_inputs):

    d = fact_inputs

    result = build_fact_payments(
        d["payments"],
        d["orders"],
        d["customers"],
        d["dates"]
    )

    assert result.count() == 2

    assert result.select(
        "order_id", "payment_sequential"
    ).distinct().count() == 2


def test_fact_payments_amount(fact_inputs):

    d = fact_inputs

    result = build_fact_payments(
        d["payments"],
        d["orders"],
        d["customers"],
        d["dates"]
    )

    total = sum(
        row["payment_value"]
        for row in result.collect()
    )

    assert total == Decimal("335.00")


def test_fact_payments_dimension_mapping(fact_inputs):

    d = fact_inputs

    result = build_fact_payments(
        d["payments"],
        d["orders"],
        d["customers"],
        d["dates"]
    )

    for row in result.collect():

        assert row["customer_key"] == "CK001"
        assert row["date_key"] == 20240101
