from pyspark import StorageLevel

from src.utils.spark_session import get_spark_session

from src.gold.audit_reader import (
    get_latest_successful_silver_run
)

from src.gold.silver_reader import read_silver

from src.gold.gold_builder import (
    REQUIRED_SILVER_TABLES,
    EXPECTED_GOLD_TABLES,
    build_gold_tables
)

from src.gold.gold_writer import write_gold
from src.gold.gold_publisher import publish_gold
from src.gold.gold_audit import GoldPipelineAudit
from src.gold.validation_engine import run_gold_validations


def main():

    spark = None
    audit = None
    gold = {}
    silver = {}
    staged = {}

    try:

        print("\n===== GOLD PIPELINE STARTED =====")

        # 1. Identify upstream Silver run

        silver_run = get_latest_successful_silver_run()

        silver_run_id = (
            silver_run["run_id"]
            if isinstance(silver_run, dict)
            else silver_run
        )

        if not isinstance(silver_run_id, str) or not silver_run_id:
            raise ValueError("Invalid Silver run ID")

        print(f"Silver run ID: {silver_run_id}")

        # 2. Initialize audit

        audit = GoldPipelineAudit(silver_run_id)

        print(f"Gold run ID: {audit.run_id}")

        # 3. Initialize Spark

        spark = get_spark_session("GoldPipeline")

        # 4. Read Silver datasets

        print("\n===== READING SILVER =====")

        for dataset in REQUIRED_SILVER_TABLES:

            silver[dataset] = read_silver(
                spark, dataset
            )

            print(f"LOADED | {dataset}")

        # 5. Build Gold tables

        print("\n===== BUILDING GOLD =====")

        gold = build_gold_tables(silver)

        # 6. Write staging tables

        print("\n===== WRITING GOLD STAGING =====")

        for table in EXPECTED_GOLD_TABLES:

            df = gold[table].persist(
                StorageLevel.MEMORY_AND_DISK
            )

            record_count = df.count()

            result = write_gold(
                df=df,
                table_name=table,
                run_id=audit.run_id
            )

            audit.record_table(
                table_name=table,
                record_count=record_count,
                output_path=result["output_path"]
            )

            audit.save()

            print(
                f"STAGED | {table} | "
                f"records={record_count}"
            )

        # 7. Read persisted staging tables

        print("\n===== READING STAGED GOLD =====")

        for table in EXPECTED_GOLD_TABLES:

            output_path = (
                audit.report["tables"][table]["output_path"]
            )

            staged[table] = spark.read.parquet(
                output_path
            )

            expected_count = (
                audit.report["tables"][table]["record_count"]
            )

            actual_count = staged[table].count()

            if actual_count != expected_count:
                raise RuntimeError(
                    f"Staging record count mismatch: {table}"
                )

            print(
                f"VERIFIED | {table} | "
                f"records={actual_count}"
            )

        # Release transformation cache

        for df in gold.values():
            df.unpersist()

        # 8. Validate persisted data

        print("\n===== GOLD DATA QUALITY =====")

        validation = run_gold_validations(
            gold_tables=staged,
            silver_tables=silver
        )

        audit.record_validation(validation)
        audit.save()

        if not validation["passed"]:

            raise RuntimeError(
                "Gold validation failed: "
                f'{validation["failed_checks"]} checks'
            )

        # 9. Publish validated Gold tables

        print("\n===== PUBLISHING GOLD =====")

        manifest = publish_gold(
            run_id=audit.run_id,
            silver_run_id=silver_run_id,
            expected_tables=EXPECTED_GOLD_TABLES,
            validation_passed=validation["passed"]
        )

        audit.record_publication(manifest)

        # 10. Finalize audit

        audit_file = audit.finish("SUCCESS")

        print("\n===== GOLD PIPELINE SUMMARY =====")

        print(f"Run ID: {audit.run_id}")
        print(f"Silver run ID: {silver_run_id}")
        print(f"Total tables: {len(staged)}")
        print(f'Total checks: {validation["total_checks"]}')
        print(f'Passed checks: {validation["passed_checks"]}')
        print(f'Failed checks: {validation["failed_checks"]}')
        print(
            f'Duration: {audit.report["duration_seconds"]}s'
        )
        print(f"Audit file: {audit_file}")
        print("Status: SUCCESS")

    except Exception as error:

        print(f"\nGOLD PIPELINE ERROR: {error}")

        if audit is not None:

            if audit.report["status"] == "RUNNING":

                audit_file = audit.finish(
                    "FAILED", error
                )

                print(f"Failure audit: {audit_file}")

        raise

    finally:

        for df in gold.values():
            df.unpersist()

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
