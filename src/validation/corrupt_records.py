from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


CORRUPT_COLUMN = "_corrupt_record"


def add_corrupt_record_field(
    schema: StructType
) -> StructType:
    """Extend schema to capture malformed records."""

    if CORRUPT_COLUMN in schema.fieldNames():
        return schema

    return StructType(
        schema.fields + [
            StructField(
                CORRUPT_COLUMN,
                StringType(),
                True
            )
        ]
    )


def split_corrupt_records(
    df: DataFrame
) -> Tuple[DataFrame, DataFrame]:
    """Separate valid and malformed records."""

    if CORRUPT_COLUMN not in df.columns:
        raise ValueError(
            "Corrupt record column is missing"
        )

    valid_df = (
        df.filter(col(CORRUPT_COLUMN).isNull())
        .drop(CORRUPT_COLUMN)
    )

    corrupt_df = df.filter(
        col(CORRUPT_COLUMN).isNotNull()
    )

    return valid_df, corrupt_df
