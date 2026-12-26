from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def generate_surrogate_key(
    df: DataFrame,
    business_keys: List[str],
    target_column: str,
) -> DataFrame:
    """Generate a deterministic SHA-256 surrogate key."""

    if not business_keys:
        raise ValueError("Business keys cannot be empty")

    if len(set(business_keys)) != len(business_keys):
        raise ValueError("Business keys must be unique")

    missing_columns = [
        key for key in business_keys
        if key not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing business keys: {missing_columns}"
        )

    key_struct = F.struct(
        *[
            F.col(key).cast("string").alias(key)
            for key in business_keys
        ]
    )

    return df.withColumn(
        target_column,
        F.sha2(
            F.to_json(
                key_struct,
                options={"ignoreNullFields": "false"}
            ),
            256
        )
    )