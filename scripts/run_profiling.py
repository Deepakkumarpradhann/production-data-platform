
import json
import logging
from pathlib import Path

from src.utils.spark_session import get_spark_session
from src.utils.config_reader import load_config
from src.ingestion.csv_reader import read_csv
from src.validation.data_profiler import profile_dataset


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


def main():

    config = load_config("config/sources.yaml")

    report_dir = Path("data/profiling")
    report_dir.mkdir(parents=True, exist_ok=True)

    spark = get_spark_session("SourceDataProfiling")

    try:
        for name, dataset in config["datasets"].items():

            logger.info("Profiling started: %s", name)

            df = read_csv(spark, config, name)

            report = profile_dataset(
                df,
                name,
                dataset.get("primary_keys", [])
            )

            report_path = report_dir / f"{name}_profile.json"

            with report_path.open("w", encoding="utf-8") as file:
                json.dump(report, file, indent=4)

            logger.info(
                "Profiling completed: %s | Records: %s",
                name,
                report["total_records"]
            )

    except Exception:
        logger.exception("Profiling job failed")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
