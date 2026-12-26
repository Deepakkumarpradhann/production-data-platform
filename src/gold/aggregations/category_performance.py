from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_category_performance(
    fact_order_items: DataFrame,
    fact_orders: DataFrame,
    dim_products: DataFrame
) -> DataFrame:
    """Build category-level KPIs for delivered orders."""

    delivered_orders = fact_orders.filter(
        F.col("is_delivered")
    ).select("order_id")

    sales = fact_order_items.join(
        delivered_orders,
        on="order_id",
        how="inner"
    )

    sales = sales.join(
        dim_products.select(
            "product_key",
            "product_category_name_english"
        ),
        on="product_key",
        how="left"
    )

    sales = sales.withColumn(
        "product_category_name_english",
        F.coalesce(
            F.col("product_category_name_english"),
            F.lit("unknown")
        )
    )

    result = sales.groupBy(
        "product_category_name_english"
    ).agg(
        F.countDistinct("product_key")
        .alias("total_products_sold"),

        F.count("*")
        .alias("total_items_sold"),

        F.countDistinct("order_id")
        .alias("total_orders"),

        F.sum("price")
        .alias("gross_merchandise_value"),

        F.sum("freight_value")
        .alias("total_freight"),

        F.sum("total_item_amount")
        .alias("total_sales_amount")
    )

    result = result.withColumn(
        "average_item_price",
        F.round(
            F.col("gross_merchandise_value") /
            F.col("total_items_sold"),
            2
        ).cast("decimal(18,2)")
    )

    overall_sales = result.agg(
        F.sum("total_sales_amount")
        .alias("overall_sales")
    )

    result = result.crossJoin(
        F.broadcast(overall_sales)
    )

    result = result.withColumn(
        "sales_contribution_pct",
        F.when(
            F.col("overall_sales") > 0,
            F.round(
                F.col("total_sales_amount") /
                F.col("overall_sales") * 100,
                4
            )
        ).cast("decimal(10,4)")
    )

    return result.drop("overall_sales")