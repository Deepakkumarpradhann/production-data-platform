from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.utils.logger import get_logger


logger = get_logger(__name__)


def validate_business_rules(
    df: DataFrame,
    rules: dict[str, str]
) -> tuple[DataFrame, DataFrame]:
    """Separate valid and invalid business records."""

    error_column = "_business_rule_errors"

    if error_column in df.columns:
        raise ValueError(
            f"Reserved column already exists: {error_column}"
        )

    if not rules:
        return df, df.limit(0).withColumn(
            error_column,
            F.array().cast("array<string>")
        )

    error_conditions = [
        F.when(
            ~F.coalesce(F.expr(condition), F.lit(False)),
            F.lit(rule_name)
        )
        for rule_name, condition in rules.items()
    ]

    validated_df = df.withColumn(
        error_column,
        F.filter(
            F.array(*error_conditions),
            lambda error: error.isNotNull()
        )
    )

    valid_df = (
        validated_df
        .filter(F.size(F.col(error_column)) == 0)
        .drop(error_column)
    )

    invalid_df = validated_df.filter(
        F.size(F.col(error_column)) > 0
    )

    logger.info(
        f"Business validation prepared for {len(rules)} rules"
    )

    return valid_df, invalid_df