from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_dim_date(orders: DataFrame) -> DataFrame:
    """Build a continuous calendar from order purchase dates."""

    dates = orders.select(
        F.to_date("order_purchase_timestamp").alias("order_date")
    )

    bounds = dates.agg(
        F.min("order_date").alias("start_date"),
        F.max("order_date").alias("end_date")
    )

    calendar = bounds.select(
        F.explode(
            F.sequence(
                F.col("start_date"),
                F.col("end_date"),
                F.expr("INTERVAL 1 DAY")
            )
        ).alias("full_date")
    )

    return calendar.select(
        F.date_format("full_date", "yyyyMMdd")
        .cast("int").alias("date_key"),

        F.col("full_date"),

        F.year("full_date").alias("year"),

        F.quarter("full_date").alias("quarter"),

        F.month("full_date").alias("month"),

        F.date_format("full_date", "MMMM")
        .alias("month_name"),

        F.weekofyear("full_date").alias("week_of_year"),

        F.dayofmonth("full_date").alias("day_of_month"),

        F.dayofweek("full_date").alias("day_of_week"),

        F.date_format("full_date", "EEEE")
        .alias("day_name"),

        F.dayofweek("full_date").isin(1, 7)
        .alias("is_weekend"),

        F.date_format("full_date", "yyyy-MM")
        .alias("year_month")
    )
