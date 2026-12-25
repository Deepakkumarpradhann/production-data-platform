from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger


logger = get_logger(__name__)


def write_quarantine(
    quarantine: dict[str, DataFrame],
    dataset_name: str,
    base_path: str,
    run_id: str
) -> dict[str, int]:

    metrics = {}

    for reason, df in quarantine.items():

        record_count = df.count()

        metrics[reason] = record_count

        if record_count == 0:
            continue

        output_path = str(
            Path(base_path)
            / dataset_name
            / f"run_id={run_id}"
            / f"reason={reason}"
        )

        quarantine_df = (
            df
            .withColumn(
                "_quarantine_reason",
                F.lit(reason)
            )
            .withColumn(
                "_quarantine_run_id",
                F.lit(run_id)
            )
            .withColumn(
                "_quarantine_timestamp",
                F.current_timestamp()
            )
        )

        (
            quarantine_df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(output_path)
        )

        logger.info(
            "Quarantine written | dataset=%s | "
            "reason=%s | records=%s | path=%s",
            dataset_name,
            reason,
            record_count,
            output_path
        )

    return metrics