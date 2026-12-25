from typing import List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.utils.logger import get_logger
from src.validation.corrupt_records import (
    split_corrupt_records
)


logger = get_logger(__name__)


def trim_string_columns(df: DataFrame) -> DataFrame:

    logger.info("Trimming business string columns")

    return df.select(
        *[
            F.trim(F.col(field.name)).alias(field.name)
            if isinstance(field.dataType, StringType)
            and not field.name.startswith("_")
            else F.col(field.name)
            for field in df.schema.fields
        ]
    )


def replace_empty_strings(df: DataFrame) -> DataFrame:

    logger.info("Converting empty strings to NULL")

    return df.select(
        *[
            F.when(
                F.col(field.name) == "",
                F.lit(None).cast("string")
            ).otherwise(
                F.col(field.name)
            ).alias(field.name)
            if isinstance(field.dataType, StringType)
            and not field.name.startswith("_")
            else F.col(field.name)
            for field in df.schema.fields
        ]
    )


def standardize_case(
    df: DataFrame,
    columns: List[str],
    case: str = "lower"
) -> DataFrame:

    if case not in ("lower", "upper"):

        raise ValueError(
            "Case must be lower or upper"
        )

    string_columns = {
        field.name
        for field in df.schema.fields
        if isinstance(field.dataType, StringType)
    }

    for column in columns:

        if column not in string_columns:

            raise ValueError(
                f"Invalid string column: {column}"
            )

        if column.startswith("_"):

            raise ValueError(
                f"Cannot modify metadata: {column}"
            )

        expression = (
            F.lower(F.col(column))
            if case == "lower"
            else F.upper(F.col(column))
        )

        df = df.withColumn(column, expression)

    return df


def split_missing_required(
    df: DataFrame,
    required_columns: List[str]
) -> Tuple[DataFrame, DataFrame]:

    missing_columns = set(
        required_columns
    ) - set(df.columns)

    if missing_columns:

        raise ValueError(
            f"Missing columns: {missing_columns}"
        )

    invalid_condition = F.lit(False)

    for column in required_columns:

        invalid_condition = (
            invalid_condition
            | F.col(column).isNull()
        )

    valid_df = df.filter(
        ~invalid_condition
    )

    rejected_df = df.filter(
        invalid_condition
    )

    return valid_df, rejected_df


def clean_strings(df: DataFrame) -> DataFrame:

    df = trim_string_columns(df)

    df = replace_empty_strings(df)

    return df