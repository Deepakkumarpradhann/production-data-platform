from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fact_order_items(
    order_items: DataFrame,
    orders: DataFrame,
    dim_customers: DataFrame,
    dim_products: DataFrame,
    dim_sellers: DataFrame,
    dim_date: DataFrame,
) -> DataFrame:
    """Build item-level sales fact table."""

    order_lookup = orders.select(
        "order_id",
        "customer_id",
        F.to_date("order_purchase_timestamp")
        .alias("full_date")
    )

    result = order_items.join(
        order_lookup,
        on="order_id",
        how="left"
    )

    result = result.join(
        dim_customers.select(
            "customer_id",
            "customer_key"
        ),
        on="customer_id",
        how="left"
    )

    result = result.join(
        dim_products.select(
            "product_id",
            "product_key"
        ),
        on="product_id",
        how="left"
    )

    result = result.join(
        dim_sellers.select(
            "seller_id",
            "seller_key"
        ),
        on="seller_id",
        how="left"
    )

    result = result.join(
        dim_date.select(
            "full_date",
            "date_key"
        ),
        on="full_date",
        how="left"
    )

    result = (
        result
        .withColumn(
            "price",
            F.col("price").cast("decimal(18,2)")
        )
        .withColumn(
            "freight_value",
            F.col("freight_value").cast("decimal(18,2)")
        )
        .withColumn(
            "total_item_amount",
            F.col("price") + F.col("freight_value")
        )
    )

    return result.select(
        "order_id",
        "order_item_id",
        "customer_key",
        "product_key",
        "seller_key",
        "date_key",
        "shipping_limit_date",
        "price",
        "freight_value",
        "total_item_amount"
    )