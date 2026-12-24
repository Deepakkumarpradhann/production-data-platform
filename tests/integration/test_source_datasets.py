import pytest

from src.ingestion.csv_reader import read_csv
from src.ingestion.schema_registry import get_schema
from src.utils.config_reader import load_config


DATASETS = [
    "customers",
    "orders",
    "order_items",
    "payments",
    "products",
    "sellers",
    "reviews",
    "geolocation",
    "category_translation"
]


@pytest.mark.parametrize("dataset_name", DATASETS)
def test_source_dataset(spark, dataset_name):

    config = load_config("config/sources.yaml")

    df = read_csv(spark, config, dataset_name)

    expected_schema = get_schema(dataset_name)

    assert df.schema == expected_schema

    row_count = df.rdd.count()

    assert row_count > 0

    print(f"\nDataset: {dataset_name}")
    print(f"Total records: {row_count}")
    print(f"Total columns: {len(df.columns)}")
