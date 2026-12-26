import json

import pytest

from src.gold.gold_reader import GoldReader


@pytest.fixture
def published_gold(spark, tmp_path):

    base = tmp_path / "gold"

    run_id = "test_run_001"

    table_path = (
        base / "versions" / run_id / "dim_customers"
    )

    df = spark.createDataFrame(
        [("C001",), ("C002",)],
        ["customer_id"]
    )

    df.write.parquet(str(table_path))

    manifest = {
        "run_id": run_id,
        "silver_run_id": "silver_run_001",
        "status": "SUCCESS",
        "published_at": "2026-12-26T10:00:00+00:00",
        "total_tables": 1,
        "tables": {
            "dim_customers": str(table_path)
        }
    }

    manifest_path = base / "current_manifest.json"

    manifest_path.write_text(json.dumps(manifest))

    return base, manifest


def test_reader_initialization(spark, published_gold):

    base, manifest = published_gold

    reader = GoldReader(spark, str(base))

    assert reader.run_id == manifest["run_id"]
    assert reader.silver_run_id == manifest["silver_run_id"]


def test_reader_list_tables(spark, published_gold):

    base, _ = published_gold

    reader = GoldReader(spark, str(base))

    assert reader.list_tables() == ["dim_customers"]


def test_reader_read_table(spark, published_gold):

    base, _ = published_gold

    reader = GoldReader(spark, str(base))

    result = reader.read("dim_customers")

    assert result.count() == 2

    assert {
        row["customer_id"]
        for row in result.collect()
    } == {"C001", "C002"}


def test_reader_metadata(spark, published_gold):

    base, manifest = published_gold

    reader = GoldReader(spark, str(base))

    metadata = reader.get_metadata()

    assert metadata["total_tables"] == 1
    assert metadata["run_id"] == manifest["run_id"]
    assert metadata["tables"] == ["dim_customers"]


def test_reader_missing_manifest(spark, tmp_path):

    with pytest.raises(FileNotFoundError):

        GoldReader(spark, str(tmp_path))


def test_reader_unknown_table(spark, published_gold):

    base, _ = published_gold

    reader = GoldReader(spark, str(base))

    with pytest.raises(ValueError):

        reader.read("invalid_table")


def test_reader_failed_manifest(spark, published_gold):

    base, manifest = published_gold

    manifest["status"] = "FAILED"

    (base / "current_manifest.json").write_text(
        json.dumps(manifest)
    )

    with pytest.raises(RuntimeError):

        GoldReader(spark, str(base))


def test_reader_table_count_mismatch(spark, published_gold):

    base, manifest = published_gold

    manifest["total_tables"] = 5

    (base / "current_manifest.json").write_text(
        json.dumps(manifest)
    )

    with pytest.raises(RuntimeError):

        GoldReader(spark, str(base))


def test_reader_invalid_table_path(spark, published_gold):

    base, manifest = published_gold

    manifest["tables"]["dim_customers"] = str(
        base / "unauthorized_path"
    )

    (base / "current_manifest.json").write_text(
        json.dumps(manifest)
    )

    reader = GoldReader(spark, str(base))

    with pytest.raises(ValueError):

        reader.read("dim_customers")


def test_reader_snapshot_consistency(spark, published_gold):

    base, manifest = published_gold

    old_reader = GoldReader(spark, str(base))

    new_run_id = "test_run_002"

    new_path = (
        base / "versions" / new_run_id / "dim_customers"
    )

    spark.createDataFrame(
        [("C003",)],
        ["customer_id"]
    ).write.parquet(str(new_path))

    manifest["run_id"] = new_run_id

    manifest["tables"]["dim_customers"] = str(new_path)

    (base / "current_manifest.json").write_text(
        json.dumps(manifest)
    )

    new_reader = GoldReader(spark, str(base))

    assert old_reader.run_id == "test_run_001"
    assert new_reader.run_id == "test_run_002"

    assert old_reader.read("dim_customers").count() == 2
    assert new_reader.read("dim_customers").count() == 1
