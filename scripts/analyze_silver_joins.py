from pathlib import Path

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.silver.referential_integrity import (
    validate_referential_integrity
)


def main():

    config = load_config("config/dev.yaml")

    spark_config = config["spark"]
    silver_path = Path(config["paths"]["silver"])

    spark = get_spark_session(
        app_name="silver-join-analysis",
        master=spark_config["master"],
        driver_memory=spark_config["driver_memory"]
    )

    try:

        order_items = spark.read.parquet(
            str(silver_path / "order_items")
        )

        sellers = spark.read.parquet(
            str(silver_path / "sellers")
        )

        valid_df, invalid_df = (
            validate_referential_integrity(
                child_df=order_items,
                parent_df=sellers,
                foreign_keys=["seller_id"],
                parent_keys=["seller_id"]
            )
        )

        print("\n=== SPARK CONFIGURATION ===")

        print(
            "AQE:",
            spark.conf.get("spark.sql.adaptive.enabled")
        )

        print(
            "Broadcast threshold:",
            spark.conf.get(
                "spark.sql.autoBroadcastJoinThreshold"
            )
        )

        print("\n=== VALID RECORDS EXECUTION PLAN ===")

        valid_df.explain(mode="formatted")

        print("\n=== INVALID RECORDS EXECUTION PLAN ===")

        invalid_df.explain(mode="formatted")

        print("\n=== EXECUTION RESULTS ===")

        print("Valid records:", valid_df.count())
        print("Invalid records:", invalid_df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()