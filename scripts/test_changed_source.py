from pathlib import Path
from tempfile import TemporaryDirectory

from src.metadata.ingestion_manifest import IngestionManifest
from src.utils.file_hash import calculate_file_hash


def main():

    source_path = Path(
        "data/source/olist/olist_sellers_dataset.csv"
    )

    test_path = Path(
        "data/test_sources/sellers.csv"
    )

    original_content = source_path.read_bytes()

    test_path.write_bytes(original_content)

    with TemporaryDirectory() as temp_dir:

        manifest = IngestionManifest(
            manifest_path=str(
                Path(temp_dir) / "manifest.json"
            )
        )

        # Test 1: Original file

        original_hash = calculate_file_hash(
            str(test_path)
        )

        assert not manifest.is_processed(
            "sellers", original_hash
        )

        manifest.mark_success(
            dataset_name="sellers",
            file_hash=original_hash,
            run_id="TEST_RUN_001",
            source_records=3095,
            output_path="test_only/original"
        )

        print("TEST 1 PASSED: Original file registered")

        # Test 2: Unchanged file

        unchanged_hash = calculate_file_hash(
            str(test_path)
        )

        assert original_hash == unchanged_hash

        assert manifest.is_processed(
            "sellers", unchanged_hash
        )

        print("TEST 2 PASSED: Unchanged file skipped")

        # Test 3: Modify test file

        modified_content = (
            original_content.rstrip(b"\r\n") + b"\n\n"
        )

        test_path.write_bytes(modified_content)

        modified_hash = calculate_file_hash(
            str(test_path)
        )

        assert original_hash != modified_hash

        assert not manifest.is_processed(
            "sellers", modified_hash
        )

        print("TEST 3 PASSED: Changed file detected")

        # Simulate successful ingestion registration

        manifest.mark_success(
            dataset_name="sellers",
            file_hash=modified_hash,
            run_id="TEST_RUN_002",
            source_records=3095,
            output_path="test_only/modified"
        )

        # Test 4: Modified file rerun

        assert manifest.is_processed(
            "sellers", modified_hash
        )

        print("TEST 4 PASSED: Modified file skipped")

        # Test 5: Restore original content

        test_path.write_bytes(original_content)

        restored_hash = calculate_file_hash(
            str(test_path)
        )

        assert restored_hash == original_hash

        assert manifest.is_processed(
            "sellers", restored_hash
        )

        print("TEST 5 PASSED: Original file recognized")

        print("\nCHANGED SOURCE TEST PASSED")


if __name__ == "__main__":
    main()