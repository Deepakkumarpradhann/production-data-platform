from datetime import datetime

from src.gold.dimensions.dim_customers import build_dim_customers
from src.gold.dimensions.dim_products import build_dim_products
from src.gold.dimensions.dim_sellers import build_dim_sellers
from src.gold.dimensions.dim_date import build_dim_date


def test_dim_customers(spark):

    df = spark.createDataFrame(
        [
            ("C001", "U001", 12345, "sao paulo", "SP"),
            ("C002", "U001", 12346, "sao paulo", "SP")
        ],
        [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
        ]
    )

    result = build_dim_customers(df)

    assert result.count() == 2
    assert result.select("customer_key").distinct().count() == 2
    assert result.select("customer_unique_id").distinct().count() == 1


def test_dim_sellers(spark):

    df = spark.createDataFrame(
        [
            ("S001", 12345, "sao paulo", "SP"),
            ("S002", 54321, "rio de janeiro", "RJ")
        ],
        [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        ]
    )

    result = build_dim_sellers(df)

    assert result.count() == 2
    assert result.select("seller_key").distinct().count() == 2


def test_dim_products_category_translation(spark):

    products = spark.createDataFrame(
        [
            ("P001", "beleza", 10, 20, 2, 500, 10, 5, 8),
            ("P002", "unknown_category", 12, 25, 3, 600, 12, 6, 9)
        ],
        [
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm"
        ]
    )

    categories = spark.createDataFrame(
        [("beleza", "beauty")],
        [
            "product_category_name",
            "product_category_name_english"
        ]
    )

    result = build_dim_products(products, categories)

    rows = {
        row["product_id"]: row
        for row in result.collect()
    }

    assert len(rows) == 2

    assert rows["P001"]["product_category_name_english"] == "beauty"

    assert (
        rows["P002"]["product_category_name_english"]
        == "unknown_category"
    )


def test_dim_date_continuous_calendar(spark):

    orders = spark.createDataFrame(
        [
            (datetime(2024, 1, 1),),
            (datetime(2024, 1, 7),)
        ],
        ["order_purchase_timestamp"]
    )

    result = build_dim_date(orders)

    assert result.count() == 7
    assert result.select("date_key").distinct().count() == 7

    keys = [
        row["date_key"]
        for row in result.orderBy("date_key").collect()
    ]

    assert keys[0] == 20240101
    assert keys[-1] == 20240107


def test_dim_date_weekend(spark):

    orders = spark.createDataFrame(
        [
            (datetime(2024, 1, 1),),
            (datetime(2024, 1, 7),)
        ],
        ["order_purchase_timestamp"]
    )

    result = build_dim_date(orders)

    assert result.filter("is_weekend = true").count() == 2
    assert result.filter("is_weekend = false").count() == 5
