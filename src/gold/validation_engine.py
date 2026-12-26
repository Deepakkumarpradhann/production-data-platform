from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter

import yaml

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.gold.data_quality import (
    validate_primary_key,
    validate_foreign_key,
    validate_business_rules,
    validate_financial_reconciliation
)


def run_gold_validations(
    gold_tables: dict[str, DataFrame],
    silver_tables: dict[str, DataFrame],
    config_path: str = "config/gold_quality.yaml"
) -> dict:
    """Execute centralized Gold data quality checks."""

    start_time = perf_counter()

    with Path(config_path).open(encoding="utf-8") as file:
        config = yaml.safe_load(file)["gold_quality"]

    results = []

    expected_tables = set(config["primary_keys"])

    missing_tables = expected_tables - set(gold_tables)

    if missing_tables:
        raise ValueError(
            f"Missing Gold tables: {sorted(missing_tables)}"
        )

    # 1. Primary key validation

    for table, keys in config["primary_keys"].items():

        result = validate_primary_key(
            gold_tables[table],
            table,
            keys
        )

        results.append(result)

        print(
            f'{result["status"]} | PRIMARY_KEY | {table}'
        )

    # 2. Foreign key validation

    for rule in config["foreign_keys"]:

        child = rule["child"]
        parent = rule["parent"]

        result = validate_foreign_key(
            child_df=gold_tables[child],
            parent_df=gold_tables[parent],
            child_table=child,
            parent_table=parent,
            foreign_key=rule["foreign_key"],
            parent_key=rule["parent_key"]
        )

        results.append(result)

        print(
            f'{result["status"]} | FOREIGN_KEY | '
            f'{child}.{rule["foreign_key"]} -> {parent}'
        )

    # 3. Business rule validation

    for table, rules in config["business_rules"].items():

        result = validate_business_rules(
            gold_tables[table],
            table,
            rules
        )

        results.append(result)

        print(
            f'{result["status"]} | BUSINESS_RULES | '
            f'{table} | '
            f'failed_rules={result["failed_rules"]}'
        )

    # 4. Prepare delivered order items

    delivered_orders = (
        gold_tables["fact_orders"]
        .filter(F.col("is_delivered") == True)
        .select("order_id")
    )

    delivered_fact_items = (
        gold_tables["fact_order_items"]
        .join(
            delivered_orders,
            on="order_id",
            how="left_semi"
        )
    )

    reconciliation_sources = {
        "silver_payments": silver_tables["payments"],
        "silver_order_items": silver_tables["order_items"],
        "delivered_fact_items": delivered_fact_items
    }

    # 5. Financial reconciliation

    reconciliation = config["reconciliation"]

    for rule in reconciliation["checks"]:

        source = rule["source"]
        target = rule["target"]

        result = validate_financial_reconciliation(
            source_df=reconciliation_sources[source],
            target_df=gold_tables[target],
            source_table=source,
            target_table=target,
            source_column=rule["source_column"],
            target_column=rule["target_column"],
            tolerance=reconciliation["tolerance"]
        )

        results.append(result)

        print(
            f'{result["status"]} | RECONCILIATION | '
            f'{source} -> {target} | '
            f'difference={result["difference"]}'
        )

    # 6. Calculate individual check metrics

    total_checks = 0
    passed_checks = 0

    for result in results:

        if result["check_type"] == "BUSINESS_RULES":

            total_checks += result["total_rules"]
            passed_checks += result["passed_rules"]

        else:

            total_checks += 1
            passed_checks += int(result["passed"])

    failed_checks = total_checks - passed_checks

    passed = bool(results) and all(
        result["passed"] for result in results
    )

    report = {
        "validation_type": "GOLD_DATA_QUALITY",
        "validated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "total_tables": len(expected_tables),
        "total_checks": total_checks,
        "passed_checks": passed_checks,
        "failed_checks": failed_checks,
        "validation_groups": len(results),
        "failed_validation_groups": sum(
            not result["passed"] for result in results
        ),
        "duration_seconds": round(
            perf_counter() - start_time, 2
        ),
        "passed": passed,
        "status": "PASS" if passed else "FAIL",
        "results": results
    }

    return report
