from pyspark.sql import DataFrame

from src.gold.dimensions.dim_customers import build_dim_customers
from src.gold.dimensions.dim_products import build_dim_products
from src.gold.dimensions.dim_sellers import build_dim_sellers
from src.gold.dimensions.dim_date import build_dim_date

from src.gold.facts.fact_orders import build_fact_orders
from src.gold.facts.fact_order_items import build_fact_order_items
from src.gold.facts.fact_payments import build_fact_payments

from src.gold.aggregations.daily_sales import build_daily_sales
from src.gold.aggregations.monthly_sales import build_monthly_sales
from src.gold.aggregations.category_performance import build_category_performance
from src.gold.aggregations.seller_performance import build_seller_performance


REQUIRED_SILVER_TABLES = (
    "customers",
    "products",
    "sellers",
    "category_translation",
    "orders",
    "order_items",
    "payments"
)

EXPECTED_GOLD_TABLES = (
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "dim_date",
    "fact_orders",
    "fact_order_items",
    "fact_payments",
    "daily_sales",
    "monthly_sales",
    "category_performance",
    "seller_performance"
)


def build_gold_tables(
    silver: dict[str, DataFrame]
) -> dict[str, DataFrame]:

    missing = set(REQUIRED_SILVER_TABLES) - set(silver)

    if missing:
        raise ValueError(
            f"Missing Silver tables: {sorted(missing)}"
        )

    gold = {}

    gold["dim_customers"] = build_dim_customers(
        silver["customers"]
    )

    gold["dim_products"] = build_dim_products(
        silver["products"],
        silver["category_translation"]
    )

    gold["dim_sellers"] = build_dim_sellers(
        silver["sellers"]
    )

    gold["dim_date"] = build_dim_date(
        silver["orders"]
    )

    gold["fact_orders"] = build_fact_orders(
        silver["orders"],
        gold["dim_customers"],
        gold["dim_date"]
    )

    gold["fact_order_items"] = build_fact_order_items(
        silver["order_items"],
        silver["orders"],
        gold["dim_customers"],
        gold["dim_products"],
        gold["dim_sellers"],
        gold["dim_date"]
    )

    gold["fact_payments"] = build_fact_payments(
        silver["payments"],
        silver["orders"],
        gold["dim_customers"],
        gold["dim_date"]
    )

    gold["daily_sales"] = build_daily_sales(
        gold["fact_order_items"],
        gold["fact_orders"],
        gold["dim_customers"]
    )

    gold["monthly_sales"] = build_monthly_sales(
        gold["fact_order_items"],
        gold["fact_orders"],
        gold["dim_customers"],
        gold["dim_date"]
    )

    gold["category_performance"] = build_category_performance(
        gold["fact_order_items"],
        gold["fact_orders"],
        gold["dim_products"]
    )

    gold["seller_performance"] = build_seller_performance(
        gold["fact_order_items"],
        gold["fact_orders"],
        gold["dim_sellers"]
    )

    if set(gold) != set(EXPECTED_GOLD_TABLES):
        raise RuntimeError(
            "Gold table completeness check failed"
        )

    return gold
