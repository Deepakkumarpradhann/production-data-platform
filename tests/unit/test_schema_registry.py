import pytest

from pyspark.sql.types import (
    StructType,
    StringType,
    DecimalType,
    TimestampType,
    IntegerType
)

from src.ingestion.schema_registry import (
    get_schema,
    SCHEMA_REGISTRY
)


def test_total_registered_schemas():
    assert len(SCHEMA_REGISTRY) == 9


@pytest.mark.parametrize(
    "dataset_name",
    list(SCHEMA_REGISTRY.keys())
)
def test_valid_schema(dataset_name):
    assert isinstance(
        get_schema(dataset_name), StructType
    )


def test_customer_id_type():
    schema = get_schema("customers")
    assert schema["customer_id"].dataType == StringType()


def test_order_timestamp_type():
    schema = get_schema("orders")
    assert (
        schema["order_purchase_timestamp"].dataType
        == TimestampType()
    )


def test_payment_decimal_type():
    schema = get_schema("payments")
    assert (
        schema["payment_value"].dataType
        == DecimalType(12, 2)
    )


def test_review_score_type():
    schema = get_schema("reviews")
    assert (
        schema["review_score"].dataType
        == IntegerType()
    )


def test_invalid_dataset_schema():
    with pytest.raises(ValueError):
        get_schema("invalid_dataset")
