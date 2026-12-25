import hashlib
import json

from pathlib import Path
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config


def main():

    env = load_config("config/dev.yaml")
    config = load_config("config/silver.yaml")

    spark = get_spark_session(
        app_name="silver-fingerprint"
    )

    try:

        for dataset in config["processing_order"]:

            path = str(
                Path(env["paths"]["silver"]) / dataset
            )

            df = spark.read.parquet(path)

            # Exclude technical metadata
            columns = sorted(
                col for col in df.columns
                if not col.startswith("_")
            )

            # Generate SHA-256 hash for each record
            hashes = df.select(
                F.sha2(
                    F.to_json(
                        F.struct(
                            *[F.col(col) for col in columns]
                        ),
                        {"ignoreNullFields": "false"}
                    ),
                    256
                ).alias("row_hash")
            )

            # Generate dataset-level fingerprint
            fingerprint = hashlib.sha256()

            schema = df.select(*columns).schema.jsonValue()

            fingerprint.update(
                json.dumps(
                    schema,
                    sort_keys=True
                ).encode("utf-8")
            )

            record_count = 0

            for row in hashes.orderBy(
                "row_hash"
            ).toLocalIterator():

                fingerprint.update(
                    row["row_hash"].encode("utf-8")
                )

                record_count += 1

            print(
                f"FINGERPRINT | {dataset} | "
                f"records={record_count} | "
                f"sha256={fingerprint.hexdigest()}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()