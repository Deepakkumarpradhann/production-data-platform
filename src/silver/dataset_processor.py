from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger

from src.silver.data_cleaning import (
    clean_strings,
    standardize_case,
    split_missing_required
)

from src.silver.deduplication import deduplicate_records
from src.silver.business_rules import validate_business_rules


logger = get_logger(__name__)


def process_dataset(
    df: DataFrame,
    dataset_name: str,
    source_config: dict,
    silver_config: dict
) -> tuple[DataFrame, dict[str, DataFrame], dict]:

    logger.info(
        "Silver processing started | dataset=%s",
        dataset_name
    )

    metrics = {}
    quarantine = {}

    metrics["input_records"] = df.count()

    # 1. Separate corrupt records
    if "_corrupt_record" in df.columns:

        quarantine["corrupt_records"] = df.filter(
            F.col("_corrupt_record").isNotNull()
        )

        df = df.filter(
            F.col("_corrupt_record").isNull()
        )

    # 2. Clean strings
    df = clean_strings(df)

    # 3. Standardize lowercase columns
    lowercase_columns = silver_config.get(
        "lowercase_columns", []
    )

    if lowercase_columns:
        df = standardize_case(
            df, lowercase_columns, "lower"
        )

    # 4. Standardize uppercase columns
    uppercase_columns = silver_config.get(
        "uppercase_columns", []
    )

    if uppercase_columns:
        df = standardize_case(
            df, uppercase_columns, "upper"
        )

    # 5. Required column validation
    primary_keys = source_config.get(
        "primary_keys", []
    )

    required_columns = list(dict.fromkeys(
        silver_config.get("required_columns", [])
        + primary_keys
    ))

    if required_columns:

        df, invalid_required = split_missing_required(
            df, required_columns
        )

        quarantine["missing_required"] = invalid_required

    # 6. Business rule validation
    rules = silver_config.get("business_rules", {})

    df, invalid_business = validate_business_rules(
        df, rules
    )

    quarantine["business_rule_failures"] = invalid_business

    # 7. Optimized deduplication
    if primary_keys:

        before_dedup = df.count()

        order_columns = silver_config.get(
            "deduplication_order_columns", []
        )

        df = deduplicate_records(
            df,
            primary_keys,
            order_columns
        )

        after_dedup = df.count()

        duplicate_records = before_dedup - after_dedup

    else:

        after_dedup = df.count()

        duplicate_records = 0

    metrics["duplicate_records"] = duplicate_records

    # 8. Calculate quarantine metrics
    total_quarantined = 0

    for reason, invalid_df in quarantine.items():

        if reason == "business_rule_failures" and not rules:
            record_count = 0
        else:
            record_count = invalid_df.count()

        metrics[reason] = record_count

        total_quarantined += record_count

    metrics["quarantined_records"] = total_quarantined
    metrics["processed_records"] = after_dedup

    # 9. Record reconciliation
    reconciled_records = (
        after_dedup
        + total_quarantined
        + duplicate_records
    )

    if metrics["input_records"] != reconciled_records:

        raise RuntimeError(
            f"Record reconciliation failed: {dataset_name}"
        )

    logger.info(
        "Silver processing completed | dataset=%s | metrics=%s",
        dataset_name,
        metrics
    )

    return df, quarantine, metrics