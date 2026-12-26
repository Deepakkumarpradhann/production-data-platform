from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold.surrogate_key import generate_surrogate_key


def build_dim_sellers(df: DataFrame) -> DataFrame:
    """Build the seller dimension from Silver data."""

    sellers = df.select(
        F.col("seller_id"),
        F.col("seller_zip_code_prefix").cast("string"),
        F.col("seller_city"),
        F.col("seller_state")
    )

    sellers = generate_surrogate_key(
        df=sellers,
        business_keys=["seller_id"],
        target_column="seller_key"
    )

    return sellers.select(
        "seller_key",
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    )