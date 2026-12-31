from src.gold.gold_reader import GoldReader
from src.utils.spark_session import get_spark_session


def main():

    spark = get_spark_session("GoldBusinessKPIs")

    try:

        reader = GoldReader(spark)

        print(f"Gold Run ID: {reader.run_id}")

        for table in reader.list_tables():

            reader.read(table).createOrReplaceTempView(table)

        queries = {

            "1. OVERALL SALES PERFORMANCE": """
                SELECT
                    SUM(total_orders) AS total_orders,
                    SUM(total_items_sold) AS total_items,
                    ROUND(SUM(gross_merchandise_value), 2) AS gmv,
                    ROUND(SUM(total_freight), 2) AS freight,
                    ROUND(SUM(total_sales_amount), 2) AS total_sales,
                    ROUND(
                        SUM(total_sales_amount) /
                        NULLIF(SUM(total_orders), 0), 2
                    ) AS average_order_value
                FROM daily_sales
            """,

            "2. MONTHLY SALES TREND": """
                SELECT
                    year_month,
                    total_orders,
                    unique_customers,
                    total_sales_amount,
                    average_order_value
                FROM monthly_sales
                ORDER BY year_month
            """,

            "3. TOP 10 PRODUCT CATEGORIES": """
                SELECT
                    product_category_name_english AS category,
                    total_items_sold,
                    total_sales_amount,
                    sales_contribution_pct
                FROM category_performance
                ORDER BY total_sales_amount DESC, category
                LIMIT 10
            """,

            "4. TOP 10 SELLERS": """
                SELECT
                    seller_rank,
                    seller_id,
                    seller_state,
                    total_orders,
                    total_sales_amount
                FROM seller_performance
                ORDER BY seller_rank, seller_id
                LIMIT 10
            """,

            "5. CUSTOMER PERFORMANCE": """
                WITH customer_orders AS (
                    SELECT
                        c.customer_unique_id,
                        COUNT(DISTINCT o.order_id) AS orders
                    FROM fact_orders o
                    JOIN dim_customers c
                        ON o.customer_key = c.customer_key
                    WHERE o.is_delivered = true
                    GROUP BY c.customer_unique_id
                )
                SELECT
                    COUNT(*) AS unique_customers,
                    SUM(
                        CASE WHEN orders > 1 THEN 1 ELSE 0 END
                    ) AS repeat_customers,
                    ROUND(
                        100.0 * SUM(
                            CASE WHEN orders > 1 THEN 1 ELSE 0 END
                        ) / NULLIF(COUNT(*), 0), 2
                    ) AS repeat_customer_pct
                FROM customer_orders
            """,

            "6. PAYMENT METHOD ANALYSIS": """
                SELECT
                    payment_type,
                    COUNT(*) AS payment_transactions,
                    COUNT(DISTINCT order_id) AS total_orders,
                    ROUND(SUM(payment_value), 2) AS payment_amount
                FROM fact_payments
                GROUP BY payment_type
                ORDER BY payment_amount DESC
            """,

            "7. DELIVERY PERFORMANCE": """
                SELECT
                    COUNT(*) AS delivered_orders,
                    ROUND(AVG(delivery_days), 2)
                        AS avg_delivery_days,
                    COUNT(is_late_delivery)
                        AS orders_with_known_delivery_status,
                    SUM(
                        CASE WHEN is_late_delivery
                        THEN 1 ELSE 0 END
                    ) AS late_orders,
                    ROUND(
                        100.0 * SUM(
                            CASE WHEN is_late_delivery
                            THEN 1 ELSE 0 END
                        ) / NULLIF(COUNT(is_late_delivery), 0), 2
                    ) AS late_delivery_pct
                FROM fact_orders
                WHERE is_delivered = true
            """,

            "8. ORDER STATUS DISTRIBUTION": """
                SELECT
                    order_status,
                    COUNT(*) AS total_orders,
                    ROUND(
                        100.0 * COUNT(*) /
                        SUM(COUNT(*)) OVER (), 2
                    ) AS order_percentage
                FROM fact_orders
                GROUP BY order_status
                ORDER BY total_orders DESC
            """,

            "9. MONTHLY SALES GROWTH": """
                WITH monthly_growth AS (
                    SELECT
                        year_month,
                        total_sales_amount,
                        LAG(total_sales_amount) OVER (
                            ORDER BY year_month
                        ) AS previous_sales
                    FROM monthly_sales
                )
                SELECT
                    year_month,
                    total_sales_amount,
                    previous_sales,
                    ROUND(
                        100.0 *
                        (total_sales_amount - previous_sales) /
                        NULLIF(previous_sales, 0), 2
                    ) AS growth_pct
                FROM monthly_growth
                ORDER BY year_month
            """
        }

        for title, query in queries.items():

            print(f"\n===== {title} =====")

            spark.sql(query).show(50, truncate=False)

        print("\nALL BUSINESS KPI QUERIES EXECUTED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
