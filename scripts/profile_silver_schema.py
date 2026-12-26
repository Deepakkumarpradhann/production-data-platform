from pathlib import Path

from src.utils.spark_session import get_spark_session


def main():
    spark = get_spark_session(
        app_name="SilverSchemaProfiling"
    )

    silver_path = Path("data/silver")

    try:
        for dataset in sorted(silver_path.iterdir()):
            if not dataset.is_dir():
                continue

            df = spark.read.parquet(str(dataset))

            print("\n" + "=" * 70)
            print(f"DATASET: {dataset.name}")
            print(f"TOTAL COLUMNS: {len(df.columns)}")
            print("=" * 70)

            df.printSchema()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()