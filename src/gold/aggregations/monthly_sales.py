from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_monthly_sales(
    fact_order_items: DataFrame,
    fact_orders: DataFrame,
    dim_customers: DataFrame,
    dim_date: DataFrame
) -> DataFrame:
    """Build monthly sales KPIs for delivered orders."""

    delivered_orders = fact_orders.filter(
        F.col("is_delivered")
    ).select("order_id")

    sales = fact_order_items.join(
        delivered_orders,
        on="order_id",
        how="inner"
    )

    sales = sales.join(
        dim_customers.select(
            "customer_key",
            "customer_unique_id"
        ),
        on="customer_key",
        how="left"
    )

    sales = sales.join(
        dim_date.select(
            "date_key",
            "year",
            "month",
            "year_month"
        ),
        on="date_key",
        how="left"
    )

    result = sales.groupBy(
        "year",
        "month",
        "year_month"
    ).agg(
        F.countDistinct("order_id")
        .alias("total_orders"),

        F.count("*")
        .alias("total_items_sold"),

        F.countDistinct("customer_unique_id")
        .alias("unique_customers"),

        F.sum("price")
        .alias("gross_merchandise_value"),

        F.sum("freight_value")
        .alias("total_freight"),

        F.sum("total_item_amount")
        .alias("total_sales_amount")
    )

    return result.withColumn(
        "average_order_value",
        F.round(
            F.col("total_sales_amount") /
            F.col("total_orders"),
            2
        ).cast("decimal(18,2)")
    )