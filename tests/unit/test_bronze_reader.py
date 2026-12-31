import json

import pytest

from src.silver.bronze_reader import read_bronze


def create_manifest(tmp_path, records):

    manifest_path = tmp_path / "manifest.json"

    manifest_path.write_text(
        json.dumps(records),
        encoding="utf-8"
    )

    return str(manifest_path)


def test_missing_manifest(spark, tmp_path):

    with pytest.raises(FileNotFoundError):

        read_bronze(
            spark,
            "customers",
            str(tmp_path / "missing.json")
        )


def test_empty_manifest(spark, tmp_path):

    manifest_path = create_manifest(tmp_path, {})

    with pytest.raises(ValueError):

        read_bronze(
            spark,
            "customers",
            manifest_path
        )


def test_failed_batch_ignored(spark, tmp_path):

    records = {
        "batch1": {
            "dataset_name": "customers",
            "status": "FAILED"
        }
    }

    manifest_path = create_manifest(
        tmp_path, records
    )

    with pytest.raises(ValueError):

        read_bronze(
            spark,
            "customers",
            manifest_path
        )


def test_successful_batch(spark, tmp_path):

    output_path = str(tmp_path / "bronze")

    df = spark.createDataFrame(
        [
            ("C001", "RUN001"),
            ("C002", "RUN001"),
            ("C003", "RUN002")
        ],
        ["customer_id", "_run_id"]
    )

    df.write.mode("overwrite").parquet(output_path)

    records = {
        "batch1": {
            "dataset_name": "customers",
            "status": "SUCCESS",
            "run_id": "RUN001",
            "file_hash": "a" * 64,
            "output_path": output_path
        }
    }

    manifest_path = create_manifest(
        tmp_path, records
    )

    result = read_bronze(
        spark,
        "customers",
        manifest_path
    )

    assert result.count() == 2
    assert "_batch_id" in result.columns
    assert "_corrupt_record" in result.columns

    assert {
        row.customer_id
        for row in result.collect()
    } == {"C001", "C002"}


def test_multiple_batches(spark, tmp_path):

    path1 = str(tmp_path / "batch1")
    path2 = str(tmp_path / "batch2")

    df1 = spark.createDataFrame(
        [("C001", "RUN001")],
        ["customer_id", "_run_id"]
    )

    df2 = spark.createDataFrame(
        [("C002", "RUN002")],
        ["customer_id", "_run_id"]
    )

    df1.write.parquet(path1)
    df2.write.parquet(path2)

    records = {
        "batch1": {
            "dataset_name": "customers",
            "status": "SUCCESS",
            "run_id": "RUN001",
            "file_hash": "a" * 64,
            "output_path": path1
        },
        "batch2": {
            "dataset_name": "customers",
            "status": "SUCCESS",
            "run_id": "RUN002",
            "file_hash": "b" * 64,
            "output_path": path2
        }
    }

    manifest_path = create_manifest(
        tmp_path, records
    )

    result = read_bronze(
        spark,
        "customers",
        manifest_path
    )

    assert result.count() == 2

    assert result.select(
        "_batch_id"
    ).distinct().count() == 2

    assert {
        row.customer_id
        for row in result.collect()
    } == {"C001", "C002"}