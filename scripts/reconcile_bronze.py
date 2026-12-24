import json

from pathlib import Path
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger


logger = get_logger(__name__)

RUN_ID = "001d9c99-0611-4fa8-8750-05899e77aa8d"


def main():

    audit_path = Path(
        f"logs/audit/{RUN_ID}.json"
    )

    with audit_path.open("r", encoding="utf-8") as file:
        audit = json.load(file)

    if audit["status"] != "SUCCESS":
        raise RuntimeError("Source audit was not successful")

    spark = get_spark_session(
        app_name="BronzeReconciliation"
    )

    total_source = 0
    total_target = 0
    failed_datasets = 0

    try:

        reports = audit["metrics"]["dataset_reports"]

        for report in reports:

            dataset = report["dataset"]
            source_count = report["source_records"]
            output_path = report["output_path"]

            bronze_df = spark.read.parquet(
                output_path
            )

            target_count = bronze_df.filter(
                F.col("_run_id") == RUN_ID
            ).count()

            difference = target_count - source_count

            status = (
                "PASSED"
                if difference == 0
                else "FAILED"
            )

            if status == "FAILED":
                failed_datasets += 1

            total_source += source_count
            total_target += target_count

            logger.info(
                "Reconciliation | dataset=%s | "
                "source=%s | target=%s | "
                "difference=%s | status=%s",
                dataset,
                source_count,
                target_count,
                difference,
                status
            )

        print("\n===== RECONCILIATION SUMMARY =====")

        print("Total source records:", total_source)
        print("Total target records:", total_target)
        print("Failed datasets:", failed_datasets)

        if failed_datasets > 0:
            raise RuntimeError(
                "Bronze reconciliation failed"
            )

        print("BRONZE RECONCILIATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()