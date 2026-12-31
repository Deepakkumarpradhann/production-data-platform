from pathlib import Path

import pytest
from pyspark.errors import AnalysisException

from src.gold.gold_writer import write_gold


@pytest.fixture
def sample_data(spark):

    return spark.createDataFrame(
        [
            (1, "Customer A"),
            (2, "Customer B"),
            (3, "Customer C")
        ],
        ["customer_id", "customer_name"]
    )


def test_gold_writer_success(sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    assert result["status"] == "STAGED"
    assert result["table_name"] == "dim_customers"
    assert result["run_id"] == "run_001"


def test_gold_writer_staging_path(sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    expected_path = (
        tmp_path / "_staging" / "run_001" / "dim_customers"
    )

    assert Path(result["output_path"]) == expected_path
    assert expected_path.is_dir()


def test_gold_writer_record_count(spark, sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    stored = spark.read.parquet(result["output_path"])

    assert stored.count() == 3


def test_gold_writer_data_integrity(spark, sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    stored = spark.read.parquet(result["output_path"])

    assert (
        stored.orderBy("customer_id").collect()
        == sample_data.orderBy("customer_id").collect()
    )


def test_gold_writer_schema(spark, sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    stored = spark.read.parquet(result["output_path"])

    assert stored.schema == sample_data.schema


def test_gold_writer_format(sample_data, tmp_path):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    assert result["format"] == "parquet"
    assert result["compression"] == "snappy"

    files = list(
        Path(result["output_path"]).glob("*.parquet")
    )

    assert len(files) > 0


def test_gold_writer_overwrite_protection(
    spark, sample_data, tmp_path
):

    result = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    modified = sample_data.limit(1)

    with pytest.raises(AnalysisException, match="PATH_ALREADY_EXISTS"):

        write_gold(
            modified,
            "dim_customers",
            "run_001",
            str(tmp_path)
        )

    stored = spark.read.parquet(result["output_path"])

    assert stored.count() == 3


def test_gold_writer_invalid_table_name(sample_data, tmp_path):

    with pytest.raises(ValueError):

        write_gold(
            sample_data,
            "../invalid_table",
            "run_001",
            str(tmp_path)
        )


def test_gold_writer_invalid_run_id(sample_data, tmp_path):

    with pytest.raises(ValueError):

        write_gold(
            sample_data,
            "dim_customers",
            "../invalid_run",
            str(tmp_path)
        )


def test_gold_writer_version_isolation(
    spark, sample_data, tmp_path
):

    first = write_gold(
        sample_data,
        "dim_customers",
        "run_001",
        str(tmp_path)
    )

    second = write_gold(
        sample_data.limit(1),
        "dim_customers",
        "run_002",
        str(tmp_path)
    )

    assert first["output_path"] != second["output_path"]

    assert spark.read.parquet(first["output_path"]).count() == 3
    assert spark.read.parquet(second["output_path"]).count() == 1
