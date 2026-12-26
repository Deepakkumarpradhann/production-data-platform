from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_fact_payments(
    payments: DataFrame,
    orders: DataFrame,
    dim_customers: DataFrame,
    dim_date: DataFrame
) -> DataFrame:
    """Build payment-level fact table."""

    order_lookup = orders.select(
        "order_id",
        "customer_id",
        F.to_date("order_purchase_timestamp")
        .alias("full_date")
    )

    result = payments.join(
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
        dim_date.select(
            "full_date",
            "date_key"
        ),
        on="full_date",
        how="left"
    )

    result = result.withColumn(
        "payment_value",
        F.col("payment_value").cast("decimal(18,2)")
    )

    return result.select(
        "order_id",
        "payment_sequential",
        "customer_key",
        "date_key",
        "payment_type",
        "payment_installments",
        "payment_value"
    )