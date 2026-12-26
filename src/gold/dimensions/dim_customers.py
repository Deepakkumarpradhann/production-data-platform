from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold.surrogate_key import generate_surrogate_key


def build_dim_customers(df: DataFrame) -> DataFrame:
    """Build the customer dimension from Silver data."""

    customers = df.select(
        F.col("customer_id"),
        F.col("customer_unique_id"),
        F.col("customer_zip_code_prefix").cast("string"),
        F.col("customer_city"),
        F.col("customer_state")
    )

    customers = generate_surrogate_key(
        df=customers,
        business_keys=["customer_id"],
        target_column="customer_key"
    )

    return customers.select(
        "customer_key",
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )