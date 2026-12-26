from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def build_seller_performance(
    fact_order_items: DataFrame,
    fact_orders: DataFrame,
    dim_sellers: DataFrame
) -> DataFrame:
    """Build seller-level KPIs for delivered orders."""

    delivered_orders = fact_orders.filter(
        F.col("is_delivered")
    ).select("order_id")

    sales = fact_order_items.join(
        delivered_orders,
        on="order_id",
        how="inner"
    )

    result = sales.groupBy("seller_key").agg(
        F.countDistinct("order_id")
        .alias("total_orders"),

        F.count("*")
        .alias("total_items_sold"),

        F.countDistinct("product_key")
        .alias("unique_products_sold"),

        F.sum("price")
        .alias("gross_merchandise_value"),

        F.sum("freight_value")
        .alias("total_freight"),

        F.sum("total_item_amount")
        .alias("total_sales_amount")
    )

    result = result.join(
        dim_sellers.select(
            "seller_key",
            "seller_id",
            "seller_city",
            "seller_state"
        ),
        on="seller_key",
        how="left"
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
                6
            )
        ).cast("decimal(12,6)")
    )

    rank_window = Window.orderBy(
        F.desc("total_sales_amount")
    )

    result = result.withColumn(
        "seller_rank",
        F.dense_rank().over(rank_window)
    )

    return result.drop("overall_sales").select(
        "seller_key",
        "seller_id",
        "seller_city",
        "seller_state",
        "total_orders",
        "total_items_sold",
        "unique_products_sold",
        "gross_merchandise_value",
        "total_freight",
        "total_sales_amount",
        "average_item_price",
        "sales_contribution_pct",
        "seller_rank"
    )