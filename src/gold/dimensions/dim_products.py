from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold.surrogate_key import generate_surrogate_key


def build_dim_products(
    products: DataFrame,
    categories: DataFrame
) -> DataFrame:
    """Build the product dimension from Silver datasets."""

    translation = categories.select(
        "product_category_name",
        "product_category_name_english"
    )

    result = products.join(
        translation,
        on="product_category_name",
        how="left"
    )

    result = result.withColumn(
        "product_category_name_english",
        F.coalesce(
            F.col("product_category_name_english"),
            F.col("product_category_name"),
            F.lit("unknown")
        )
    )

    result = generate_surrogate_key(
        df=result,
        business_keys=["product_id"],
        target_column="product_key"
    )

    return result.select(
        "product_key",
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )