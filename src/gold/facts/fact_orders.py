from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fact_orders(
    orders: DataFrame,
    dim_customers: DataFrame,
    dim_date: DataFrame
) -> DataFrame:
    """Build order-level fact with delivery metrics."""

    result = orders.withColumn(
        "full_date",
        F.to_date("order_purchase_timestamp")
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
            "delivery_days",
            F.datediff(
                "order_delivered_customer_date",
                "order_purchase_timestamp"
            )
        )
        .withColumn(
            "estimated_delivery_days",
            F.datediff(
                "order_estimated_delivery_date",
                "order_purchase_timestamp"
            )
        )
        .withColumn(
            "delivery_delay_days",
            F.datediff(
                "order_delivered_customer_date",
                "order_estimated_delivery_date"
            )
        )
        .withColumn(
            "is_delivered",
            F.col("order_status") == "delivered"
        )
        .withColumn(
            "is_cancelled",
            F.col("order_status") == "canceled"
        )
        .withColumn(
            "is_late_delivery",
            F.when(
                F.col("is_delivered") &
                F.col("delivery_delay_days").isNotNull(),
                F.col("delivery_delay_days") > 0
            ).otherwise(
                F.lit(None).cast("boolean")
            )
        )
    )

    return result.select(
        "order_id",
        "customer_key",
        "date_key",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "delivery_days",
        "estimated_delivery_days",
        "delivery_delay_days",
        "is_delivered",
        "is_cancelled",
        "is_late_delivery"
    )