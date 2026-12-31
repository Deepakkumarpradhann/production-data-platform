from collections.abc import Sequence
from functools import reduce
from operator import or_

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def validate_primary_key(
    df: DataFrame,
    table_name: str,
    primary_keys: Sequence[str]
) -> dict:
    """Validate primary key uniqueness and completeness."""

    if not primary_keys:
        raise ValueError(
            "Primary keys cannot be empty"
        )

    if len(primary_keys) != len(set(primary_keys)):
        raise ValueError(
            "Duplicate primary key definitions"
        )

    missing_columns = [
        key for key in primary_keys
        if key not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    null_condition = reduce(
        or_,
        [F.col(key).isNull() for key in primary_keys]
    )

    total_records = df.count()

    null_key_records = df.filter(
        null_condition
    ).count()

    duplicate_groups = (
        df.groupBy(*primary_keys)
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_metrics = duplicate_groups.agg(
        F.count("*").alias("duplicate_key_groups"),

        F.coalesce(
            F.sum(F.col("count") - 1),
            F.lit(0)
        ).alias("duplicate_records")
    ).first()

    duplicate_key_groups = duplicate_metrics[
        "duplicate_key_groups"
    ]

    duplicate_records = duplicate_metrics[
        "duplicate_records"
    ]

    passed = (
        total_records > 0
        and null_key_records == 0
        and duplicate_key_groups == 0
    )

    return {
        "table_name": table_name,
        "check_type": "PRIMARY_KEY",
        "primary_keys": list(primary_keys),
        "total_records": total_records,
        "null_key_records": null_key_records,
        "duplicate_key_groups": duplicate_key_groups,
        "duplicate_records": duplicate_records,
        "passed": passed,
        "status": "PASS" if passed else "FAIL"
    }

def validate_foreign_key(
    child_df: DataFrame,
    parent_df: DataFrame,
    child_table: str,
    parent_table: str,
    foreign_key: str,
    parent_key: str
) -> dict:
    """Validate referential integrity between two tables."""

    if foreign_key not in child_df.columns:
        raise ValueError(
            f"Missing foreign key: {child_table}.{foreign_key}"
        )

    if parent_key not in parent_df.columns:
        raise ValueError(
            f"Missing parent key: {parent_table}.{parent_key}"
        )

    if (
        child_df.schema[foreign_key].dataType
        != parent_df.schema[parent_key].dataType
    ):
        raise ValueError(
            "Foreign key and parent key data types do not match"
        )

    child_keys = child_df.select(foreign_key)

    total_records = child_keys.count()

    null_foreign_keys = child_keys.filter(
        F.col(foreign_key).isNull()
    ).count()

    non_null_keys = child_keys.filter(
        F.col(foreign_key).isNotNull()
    )

    parent_keys = (
        parent_df
        .select(F.col(parent_key).alias(foreign_key))
        .filter(F.col(foreign_key).isNotNull())
        .distinct()
    )

    orphan_records = non_null_keys.join(
        parent_keys,
        on=foreign_key,
        how="left_anti"
    ).count()

    passed = (
        null_foreign_keys == 0
        and orphan_records == 0
    )

    return {
        "check_type": "FOREIGN_KEY",
        "child_table": child_table,
        "parent_table": parent_table,
        "foreign_key": foreign_key,
        "parent_key": parent_key,
        "total_records": total_records,
        "null_foreign_keys": null_foreign_keys,
        "orphan_records": orphan_records,
        "passed": passed,
        "status": "PASS" if passed else "FAIL"
    }


def validate_business_rules(
    df: DataFrame,
    table_name: str,
    rules: dict[str, str]
) -> dict:
    """Validate dynamic SQL-based business rules."""

    if not rules:
        raise ValueError("Business rules cannot be empty")

    expressions = [
        F.count("*").alias("total_records")
    ]

    for index, (rule_name, condition) in enumerate(
        rules.items()
    ):
        if not rule_name.strip() or not condition.strip():
            raise ValueError("Invalid business rule")

        valid_condition = F.coalesce(
            F.expr(condition),
            F.lit(False)
        )

        expressions.append(
            F.count(
                F.when(~valid_condition, 1)
            ).alias(f"rule_{index}")
        )

    metrics = df.agg(*expressions).first()

    rule_results = []

    for index, (rule_name, condition) in enumerate(
        rules.items()
    ):
        failed_records = metrics[f"rule_{index}"]

        rule_results.append({
            "rule_name": rule_name,
            "condition": condition,
            "failed_records": failed_records,
            "passed": failed_records == 0,
            "status": "PASS" if failed_records == 0 else "FAIL"
        })

    failed_rules = sum(
        not rule["passed"]
        for rule in rule_results
    )

    passed = (
        metrics["total_records"] > 0
        and failed_rules == 0
    )

    return {
        "table_name": table_name,
        "check_type": "BUSINESS_RULES",
        "total_records": metrics["total_records"],
        "total_rules": len(rules),
        "passed_rules": len(rules) - failed_rules,
        "failed_rules": failed_rules,
        "rule_results": rule_results,
        "passed": passed,
        "status": "PASS" if passed else "FAIL"
    }


def validate_financial_reconciliation(
    source_df: DataFrame,
    target_df: DataFrame,
    source_table: str,
    target_table: str,
    source_column: str,
    target_column: str,
    tolerance: str = "0.00"
) -> dict:
    """Reconcile financial totals using decimal precision."""

    from decimal import Decimal

    tolerance_value = Decimal(tolerance)

    if not tolerance_value.is_finite() or tolerance_value < 0:
        raise ValueError("Invalid reconciliation tolerance")

    def calculate_metrics(df, column):

        if column not in df.columns:
            raise ValueError(
                f"Missing reconciliation column: {column}"
            )

        amount = F.col(column).cast("decimal(28,2)")

        metrics = df.agg(
            F.count("*").alias("total_records"),

            F.count(
                F.when(amount.isNull(), 1)
            ).alias("invalid_records"),

            F.sum(amount).alias("total_amount")
        ).first()

        return metrics

    source = calculate_metrics(
        source_df, source_column
    )

    target = calculate_metrics(
        target_df, target_column
    )

    source_total = source["total_amount"]
    target_total = target["total_amount"]

    difference = (
        abs(source_total - target_total)
        if source_total is not None
        and target_total is not None
        else None
    )

    passed = (
        source["total_records"] > 0
        and target["total_records"] > 0
        and source["invalid_records"] == 0
        and target["invalid_records"] == 0
        and difference is not None
        and difference <= tolerance_value
    )

    return {
        "check_type": "FINANCIAL_RECONCILIATION",
        "source_table": source_table,
        "target_table": target_table,
        "source_column": source_column,
        "target_column": target_column,
        "source_records": source["total_records"],
        "target_records": target["total_records"],
        "source_invalid_records": source["invalid_records"],
        "target_invalid_records": target["invalid_records"],
        "source_total": str(source_total)
            if source_total is not None else None,
        "target_total": str(target_total)
            if target_total is not None else None,
        "difference": str(difference)
            if difference is not None else None,
        "tolerance": str(tolerance_value),
        "passed": passed,
        "status": "PASS" if passed else "FAIL"
    }
