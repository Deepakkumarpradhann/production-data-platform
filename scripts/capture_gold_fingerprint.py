import argparse
import json

from pathlib import Path
from datetime import datetime, timezone

from src.utils.spark_session import get_spark_session
from src.gold.gold_reader import GoldReader
from src.gold.gold_fingerprint import generate_fingerprint


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--label",
        required=True,
        choices=["baseline", "rerun"]
    )

    args = parser.parse_args()

    spark = get_spark_session("GoldFingerprintCapture")

    try:

        reader = GoldReader(spark)

        report = {
            "label": args.label,
            "run_id": reader.run_id,
            "silver_run_id": reader.silver_run_id,
            "captured_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "total_tables": len(reader.list_tables()),
            "tables": {}
        }

        print(f"Gold Run ID: {reader.run_id}")
        print(f"Silver Run ID: {reader.silver_run_id}")

        for table in reader.list_tables():

            fingerprint = generate_fingerprint(
                reader.read(table)
            )

            report["tables"][table] = fingerprint

            print(
                f'CAPTURED | {table} | '
                f'records={fingerprint["record_count"]} | '
                f'sha256={fingerprint["data_hash"][:16]}...'
            )

        assert report["total_tables"] == 11

        output_path = Path(
            f"data/audit/gold_fingerprint_{args.label}.json"
        )

        output_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        with output_path.open("x", encoding="utf-8") as file:

            json.dump(report, file, indent=4)

        print(f"\nFingerprint report: {output_path}")
        print("FINGERPRINT CAPTURE SUCCESSFUL")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
