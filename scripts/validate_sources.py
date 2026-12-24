import json

from src.ingestion.csv_reader import read_csv
from src.utils.config_reader import load_config
from src.validation.data_quality import check_primary_key
from src.utils.spark_session import get_spark_session
from src.utils.logger import get_logger
from src.audit.pipeline_audit import PipelineAudit


logger = get_logger(__name__)


def main():

    audit = PipelineAudit("source_validation")

    spark = None

    total_datasets = 0
    successful_datasets = 0
    failed_datasets = 0
    skipped_datasets = 0
    total_records = 0

    dataset_reports = {}

    status = "FAILED"
    pipeline_error = None

    try:
        logger.info("Source validation pipeline started")

        spark = get_spark_session(
            app_name="SourceDataQualityValidation"
        )

        config = load_config("config/sources.yaml")

        total_datasets = len(config["datasets"])

        for dataset_name, settings in config["datasets"].items():

            logger.info(
                "Processing dataset | dataset=%s",
                dataset_name
            )

            primary_keys = settings.get("primary_keys", [])

            if not primary_keys:

                skipped_datasets += 1

                logger.warning(
                    "Dataset skipped | dataset=%s | reason=No primary key",
                    dataset_name
                )

                dataset_reports[dataset_name] = {
                    "status": "SKIPPED"
                }

                continue

            try:
                df = read_csv(spark, config, dataset_name)

                record_count = df.count()
                total_records += record_count

                report = check_primary_key(
                    df,
                    primary_keys
                )

                report["record_count"] = record_count

                if report["passed"]:

                    successful_datasets += 1
                    report["status"] = "SUCCESS"

                else:

                    failed_datasets += 1
                    report["status"] = "FAILED"

                dataset_reports[dataset_name] = report

                logger.info(
                    "Dataset validation completed | "
                    "dataset=%s | records=%d | status=%s",
                    dataset_name,
                    record_count,
                    report["status"]
                )

                print(json.dumps(report, indent=4))

            except Exception as error:

                failed_datasets += 1

                dataset_reports[dataset_name] = {
                    "status": "FAILED",
                    "error": str(error)
                }

                logger.exception(
                    "Dataset processing failed | dataset=%s",
                    dataset_name
                )

        if failed_datasets > 0:
            raise RuntimeError(
                f"{failed_datasets} dataset(s) failed validation"
            )

        status = "SUCCESS"

    except Exception as error:

        pipeline_error = error

        logger.exception("Source validation pipeline failed")

        raise

    finally:

        try:
            if spark is not None:
                spark.stop()
                logger.info("Spark session stopped")

        except Exception as error:
            status = "FAILED"
            logger.exception("Spark shutdown failed")

            if pipeline_error is None:
                pipeline_error = error
                raise

        finally:
            audit.add_metric("total_datasets", total_datasets)
            audit.add_metric("successful_datasets", successful_datasets)
            audit.add_metric("failed_datasets", failed_datasets)
            audit.add_metric("skipped_datasets", skipped_datasets)
            audit.add_metric("total_records", total_records)
            audit.add_metric("dataset_reports", dataset_reports)

            audit_report = audit.finish(
                status=status,
                error=pipeline_error
            )

            print("\n========== PIPELINE AUDIT ==========")
            print(json.dumps(audit_report, indent=4))


if __name__ == "__main__":
    main()