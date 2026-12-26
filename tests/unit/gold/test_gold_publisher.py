import json

import pytest

from src.gold.gold_publisher import publish_gold


TABLES = ["dim_customers", "fact_orders"]


def create_staging(base, run_id, tables=TABLES):

    for table in tables:

        path = base / "_staging" / run_id / table

        path.mkdir(parents=True, exist_ok=True)


def publish(base, run_id, passed=True, tables=TABLES):

    return publish_gold(
        run_id=run_id,
        silver_run_id="silver_001",
        expected_tables=tables,
        validation_passed=passed,
        base_path=str(base)
    )


def test_successful_publication(tmp_path):

    create_staging(tmp_path, "run_001")

    result = publish(tmp_path, "run_001")

    assert result["status"] == "SUCCESS"
    assert result["run_id"] == "run_001"
    assert result["total_tables"] == 2


def test_manifest_creation(tmp_path):

    create_staging(tmp_path, "run_001")

    publish(tmp_path, "run_001")

    path = tmp_path / "current_manifest.json"

    assert path.is_file()

    manifest = json.loads(path.read_text())

    assert manifest["run_id"] == "run_001"
    assert manifest["silver_run_id"] == "silver_001"
    assert set(manifest["tables"]) == set(TABLES)


def test_staging_moved_to_version(tmp_path):

    create_staging(tmp_path, "run_001")

    publish(tmp_path, "run_001")

    assert not (
        tmp_path / "_staging" / "run_001"
    ).exists()

    for table in TABLES:

        assert (
            tmp_path / "versions" / "run_001" / table
        ).is_dir()


def test_failed_validation_blocks_publication(tmp_path):

    create_staging(tmp_path, "run_001")

    with pytest.raises((ValueError, RuntimeError)):

        publish(tmp_path, "run_001", passed=False)

    assert not (
        tmp_path / "current_manifest.json"
    ).exists()


def test_missing_staging(tmp_path):

    with pytest.raises((FileNotFoundError, RuntimeError, ValueError)):

        publish(tmp_path, "run_001")


def test_incomplete_staging(tmp_path):

    create_staging(
        tmp_path, "run_001", ["dim_customers"]
    )

    with pytest.raises((FileNotFoundError, RuntimeError, ValueError)):

        publish(tmp_path, "run_001")

    assert not (
        tmp_path / "current_manifest.json"
    ).exists()


def test_duplicate_version_blocked(tmp_path):

    create_staging(tmp_path, "run_001")

    publish(tmp_path, "run_001")

    create_staging(tmp_path, "run_001")

    with pytest.raises((FileExistsError, RuntimeError, ValueError)):

        publish(tmp_path, "run_001")


def test_previous_version_preserved(tmp_path):

    create_staging(tmp_path, "run_001")
    publish(tmp_path, "run_001")

    create_staging(tmp_path, "run_002")
    publish(tmp_path, "run_002")

    for run_id in ["run_001", "run_002"]:

        for table in TABLES:

            assert (
                tmp_path / "versions" / run_id / table
            ).is_dir()

    manifest = json.loads(
        (tmp_path / "current_manifest.json").read_text()
    )

    assert manifest["run_id"] == "run_002"


def test_failed_run_preserves_manifest(tmp_path):

    create_staging(tmp_path, "run_001")
    publish(tmp_path, "run_001")

    manifest_path = tmp_path / "current_manifest.json"

    original = manifest_path.read_bytes()

    create_staging(tmp_path, "run_002")

    with pytest.raises((ValueError, RuntimeError)):

        publish(tmp_path, "run_002", passed=False)

    assert manifest_path.read_bytes() == original


def test_invalid_run_id(tmp_path):

    with pytest.raises(ValueError):

        publish(tmp_path, "../invalid_run")


def test_invalid_table_name(tmp_path):

    with pytest.raises(ValueError):

        publish(
            tmp_path,
            "run_001",
            tables=["../invalid_table"]
        )


def test_empty_expected_tables(tmp_path):

    with pytest.raises(ValueError):

        publish(tmp_path, "run_001", tables=[])


def test_duplicate_expected_tables(tmp_path):

    with pytest.raises(ValueError):

        publish(
            tmp_path,
            "run_001",
            tables=["dim_customers", "dim_customers"]
        )


def test_manifest_temp_file_cleanup(tmp_path):

    create_staging(tmp_path, "run_001")

    publish(tmp_path, "run_001")

    assert not list(tmp_path.glob(".manifest_*.tmp"))
