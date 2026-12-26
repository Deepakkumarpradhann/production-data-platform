import json

from pathlib import Path

from pyspark import StorageLevel

from src.utils.spark_session import get_spark_session
from src.gold.silver_reader import read_silver

from src.gold.dimensions.dim_customers import build_dim_customers
from src.gold.dimensions.dim_products import build_dim_products
from src.gold.dimensions.dim_sellers import build_dim_sellers
from src.gold.dimensions.dim_date import build_dim_date

from src.gold.facts.fact_orders import build_fact_orders
from src.gold.facts.fact_order_items import build_fact_order_items
from src.gold.facts.fact_payments import build_fact_payments

from src.gold.aggregations.daily_sales import build_daily_sales
from src.gold.aggregations.monthly_sales import build_monthly_sales
from src.gold.aggregations.category_performance import build_category_performance
from src.gold.aggregations.seller_performance import build_seller_performance

from src.gold.validation_engine import run_gold_validations


def main():

    spark = get_spark_session("GoldValidationEngineTest")

    gold = {}
    silver = {}

    try:

        print("\n===== READING SILVER TABLES =====")

        datasets = [
            "customers",
            "products",
            "sellers",
            "category_translation",
            "orders",
            "order_items",
            "payments"
        ]

        for dataset in datasets:
            silver[dataset] = read_silver(
                spark, dataset
            )

            print(f"LOADED | {dataset}")

        def register(name, df):

            gold[name] = df.persist(
                StorageLevel.MEMORY_AND_DISK
            )

            count = gold[name].count()

            print(f"BUILT | {name} | records={count}")

        print("\n===== BUILDING DIMENSIONS =====")

        register(
            "dim_customers",
            build_dim_customers(silver["customers"])
        )

        register(
            "dim_products",
            build_dim_products(
                silver["products"],
                silver["category_translation"]
            )
        )

        register(
            "dim_sellers",
            build_dim_sellers(silver["sellers"])
        )

        register(
            "dim_date",
            build_dim_date(silver["orders"])
        )

        print("\n===== BUILDING FACTS =====")

        register(
            "fact_orders",
            build_fact_orders(
                silver["orders"],
                gold["dim_customers"],
                gold["dim_date"]
            )
        )

        register(
            "fact_order_items",
            build_fact_order_items(
                silver["order_items"],
                silver["orders"],
                gold["dim_customers"],
                gold["dim_products"],
                gold["dim_sellers"],
                gold["dim_date"]
            )
        )

        register(
            "fact_payments",
            build_fact_payments(
                silver["payments"],
                silver["orders"],
                gold["dim_customers"],
                gold["dim_date"]
            )
        )

        print("\n===== BUILDING AGGREGATIONS =====")

        register(
            "daily_sales",
            build_daily_sales(
                gold["fact_order_items"],
                gold["fact_orders"],
                gold["dim_customers"]
            )
        )

        register(
            "monthly_sales",
            build_monthly_sales(
                gold["fact_order_items"],
                gold["fact_orders"],
                gold["dim_customers"],
                gold["dim_date"]
            )
        )

        register(
            "category_performance",
            build_category_performance(
                gold["fact_order_items"],
                gold["fact_orders"],
                gold["dim_products"]
            )
        )

        register(
            "seller_performance",
            build_seller_performance(
                gold["fact_order_items"],
                gold["fact_orders"],
                gold["dim_sellers"]
            )
        )

        print("\n===== RUNNING GOLD VALIDATIONS =====")

        report = run_gold_validations(
            gold_tables=gold,
            silver_tables=silver
        )

        report_path = Path(
            "data/audit/gold_validation_test.json"
        )

        report_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        with report_path.open("w", encoding="utf-8") as file:
            json.dump(report, file, indent=4)

        print("\n===== VALIDATION SUMMARY =====")

        for key in [
            "total_tables",
            "total_checks",
            "passed_checks",
            "failed_checks",
            "validation_groups",
            "failed_validation_groups",
            "duration_seconds",
            "status"
        ]:
            print(f"{key}: {report[key]}")

        print(f"Report: {report_path}")

        if not report["passed"]:

            print("\n===== FAILED VALIDATIONS =====")

            for result in report["results"]:
                if not result["passed"]:
                    print(json.dumps(result, indent=4))

            raise RuntimeError(
                "Gold data quality validation failed"
            )

        print("\nALL GOLD VALIDATIONS PASSED")

    finally:

        for df in gold.values():
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
