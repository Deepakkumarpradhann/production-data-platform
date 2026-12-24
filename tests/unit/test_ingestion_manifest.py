from src.metadata.ingestion_manifest import IngestionManifest


def test_empty_manifest(tmp_path):

    manifest = IngestionManifest(
        tmp_path / "manifest.json"
    )

    assert manifest.records == {}


def test_unprocessed_file(tmp_path):

    manifest = IngestionManifest(
        tmp_path / "manifest.json"
    )

    assert not manifest.is_processed(
        "sellers", "hash001"
    )


def test_mark_success(tmp_path):

    manifest = IngestionManifest(
        tmp_path / "manifest.json"
    )

    manifest.mark_success(
        dataset_name="sellers",
        file_hash="hash001",
        run_id="RUN001",
        source_records=3095,
        output_path="data/bronze/sellers"
    )

    assert manifest.is_processed(
        "sellers", "hash001"
    )


def test_manifest_persistence(tmp_path):

    path = tmp_path / "manifest.json"

    manifest = IngestionManifest(path)

    manifest.mark_success(
        dataset_name="sellers",
        file_hash="hash001",
        run_id="RUN001",
        source_records=3095,
        output_path="data/bronze/sellers"
    )

    new_manifest = IngestionManifest(path)

    assert new_manifest.is_processed(
        "sellers", "hash001"
    )


def test_changed_file_hash(tmp_path):

    manifest = IngestionManifest(
        tmp_path / "manifest.json"
    )

    manifest.mark_success(
        dataset_name="sellers",
        file_hash="hash001",
        run_id="RUN001",
        source_records=3095,
        output_path="data/bronze/sellers"
    )

    assert not manifest.is_processed(
        "sellers", "hash002"
    )


def test_dataset_isolation(tmp_path):

    manifest = IngestionManifest(
        tmp_path / "manifest.json"
    )

    manifest.mark_success(
        dataset_name="sellers",
        file_hash="hash001",
        run_id="RUN001",
        source_records=3095,
        output_path="data/bronze/sellers"
    )

    assert not manifest.is_processed(
        "customers", "hash001"
    )