from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F

from src.utils.config_reader import load_config
from src.utils.spark_session import get_spark_session


def main():

    env = load_config("config/dev.yaml")
    sources = load_config("config/sources.yaml")
    silver = load_config("config/silver.yaml")

    spark = get_spark_session(
        app_name="silver-data-validation"
    )

    failed = []

    try:

        for dataset in silver["processing_order"]:

            path = str(
                Path(env["paths"]["silver"]) / dataset
            )

            df = spark.read.parquet(path)

            total = df.count()

            keys = sources["datasets"][dataset].get(
                "primary_keys", []
            )

            null_keys = 0
            duplicate_keys = 0

            if keys:

                null_condition = reduce(
                    lambda a, b: a | b,
                    [F.col(key).isNull() for key in keys]
                )

                null_keys = df.filter(
                    null_condition
                ).count()

                duplicate_keys = (
                    df.groupBy(*keys)
                    .count()
                    .filter(F.col("count") > 1)
                    .count()
                )

            status = (
                "PASS"
                if null_keys == 0 and duplicate_keys == 0
                else "FAIL"
            )

            print(
                f"{status} | {dataset} | "
                f"records={total} | "
                f"null_keys={null_keys} | "
                f"duplicate_key_groups={duplicate_keys}"
            )

            if status == "FAIL":
                failed.append(dataset)

        if failed:
            raise RuntimeError(
                f"Validation failed: {failed}"
            )

        print("Silver primary key validation successful")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
    