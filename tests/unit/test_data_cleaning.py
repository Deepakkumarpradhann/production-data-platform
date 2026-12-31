import pytest

from src.silver.data_cleaning import (
    clean_strings,
    replace_empty_strings,
    split_missing_required,
    standardize_case,
    trim_string_columns,
)


def test_trim_string_columns(spark):

    df = spark.createDataFrame(
        [(" C001 ", " Bangalore ")],
        ["customer_id", "city"]
    )

    result = trim_string_columns(df).first()

    assert result.customer_id == "C001"
    assert result.city == "Bangalore"


def test_replace_empty_strings(spark):

    df = spark.createDataFrame(
        [("C001", "")],
        ["customer_id", "city"]
    )

    result = replace_empty_strings(df).first()

    assert result.city is None


def test_standardize_lowercase(spark):

    df = spark.createDataFrame(
        [("BANGALORE",)],
        ["city"]
    )

    result = standardize_case(
        df, ["city"], "lower"
    ).first()

    assert result.city == "bangalore"


def test_standardize_uppercase(spark):

    df = spark.createDataFrame(
        [("ka",)],
        ["state"]
    )

    result = standardize_case(
        df, ["state"], "upper"
    ).first()

    assert result.state == "KA"


def test_missing_required_values(spark):

    df = spark.createDataFrame(
        [
            ("C001", "Bangalore"),
            (None, "Mumbai"),
            ("C003", None)
        ],
        ["customer_id", "city"]
    )

    valid_df, rejected_df = split_missing_required(
        df, ["customer_id"]
    )

    assert valid_df.count() == 2
    assert rejected_df.count() == 1


def test_metadata_preservation(spark):

    df = spark.createDataFrame(
        [(" C001 ", " RUN001 ")],
        ["customer_id", "_run_id"]
    )

    result = clean_strings(df).first()

    assert result.customer_id == "C001"
    assert result["_run_id"] == " RUN001 "


def test_invalid_column(spark):

    df = spark.createDataFrame(
        [("C001",)],
        ["customer_id"]
    )

    with pytest.raises(ValueError):

        split_missing_required(
            df, ["invalid_column"]
        )


def test_combined_cleaning(spark):

    df = spark.createDataFrame(
        [(" C001 ", "   ")],
        ["customer_id", "city"]
    )

    result = clean_strings(df).first()

    assert result.customer_id == "C001"
    assert result.city is None


def test_invalid_case(spark):

    df = spark.createDataFrame(
        [("Bangalore",)],
        ["city"]
    )

    with pytest.raises(ValueError):

        standardize_case(
            df, ["city"], "invalid"
        )