from pathlib import Path

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config

from src.silver.business_rules import validate_business_rules
from src.silver.referential_integrity import (
    validate_referential_integrity
)


def main():

    env = load_config("config/dev.yaml")
    config = load_config("config/silver.yaml")

    spark = get_spark_session(
        app_name="silver-rules-validation"
    )

    datasets = {}
    failed = []

    try:

        for name in config["processing_order"]:

            path = str(
                Path(env["paths"]["silver"]) / name
            )

            datasets[name] = spark.read.parquet(path)

        for name in config["processing_order"]:

            df = datasets[name]
            rules = config["datasets"][name]

            # 1. Business rule validation
            _, invalid = validate_business_rules(
                df,
                rules.get("business_rules", {})
            )

            invalid_count = invalid.count()

            print(
                f"{name} | "
                f"business_rule_failures={invalid_count}"
            )

            if invalid_count > 0:
                failed.append(f"{name}: business rules")

            # 2. Foreign key validation
            for relationship in rules.get(
                "foreign_keys", []
            ):

                parent = relationship["parent_dataset"]

                _, orphan_df = (
                    validate_referential_integrity(
                        child_df=df,
                        parent_df=datasets[parent],
                        foreign_keys=relationship[
                            "child_columns"
                        ],
                        parent_keys=relationship[
                            "parent_columns"
                        ]
                    )
                )

                orphan_count = orphan_df.count()

                print(
                    f"{name} -> {parent} | "
                    f"orphan_records={orphan_count}"
                )

                if orphan_count > 0:
                    failed.append(f"{name} -> {parent}")

        if failed:
            raise RuntimeError(
                f"Silver validation failed: {failed}"
            )

        print("All Silver business rules and FK checks passed")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
    