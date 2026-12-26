import json

from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from src.gold.gold_publisher import publish_gold


def main():

    with TemporaryDirectory() as temp_dir:

        base = Path(temp_dir) / "gold"

        tables = ["dim_customers", "fact_orders"]

        run_a = str(uuid4())
        run_b = str(uuid4())
        run_c = str(uuid4())

        silver_run_id = str(uuid4())

        def create_staging(run_id, table_names):

            for table in table_names:

                path = base / "_staging" / run_id / table

                path.mkdir(parents=True, exist_ok=True)

        def assert_blocked(action):

            try:
                action()
            except (ValueError, RuntimeError, FileNotFoundError):
                return

            raise AssertionError(
                "Invalid publication was not blocked"
            )

        # Test 1: Publish initial successful version

        create_staging(run_a, tables)

        publish_gold(
            run_id=run_a,
            silver_run_id=silver_run_id,
            expected_tables=tables,
            validation_passed=True,
            base_path=str(base)
        )

        manifest_path = base / "current_manifest.json"

        original_manifest = manifest_path.read_bytes()

        assert json.loads(original_manifest)["run_id"] == run_a

        print("PASS 1: Initial version published")

        # Test 2: Simulate data quality failure

        create_staging(run_b, tables)

        assert_blocked(
            lambda: publish_gold(
                run_id=run_b,
                silver_run_id=silver_run_id,
                expected_tables=tables,
                validation_passed=False,
                base_path=str(base)
            )
        )

        print("PASS 2: Failed validation blocks publication")

        # Test 3: Verify manifest remains unchanged

        assert manifest_path.read_bytes() == original_manifest

        assert not (base / "versions" / run_b).exists()

        print("PASS 3: Existing manifest protected")

        # Test 4: Simulate incomplete staging

        create_staging(run_c, ["dim_customers"])

        assert_blocked(
            lambda: publish_gold(
                run_id=run_c,
                silver_run_id=silver_run_id,
                expected_tables=tables,
                validation_passed=True,
                base_path=str(base)
            )
        )

        assert manifest_path.read_bytes() == original_manifest

        print("PASS 4: Incomplete publication blocked")

        # Test 5: Retry after fixing missing table

        create_staging(run_c, ["fact_orders"])

        publish_gold(
            run_id=run_c,
            silver_run_id=silver_run_id,
            expected_tables=tables,
            validation_passed=True,
            base_path=str(base)
        )

        current = json.loads(manifest_path.read_text())

        assert current["run_id"] == run_c

        print("PASS 5: Corrected version published")

        # Test 6: Verify previous version preservation

        for table in tables:

            assert (
                base / "versions" / run_a / table
            ).is_dir()

            assert (
                base / "versions" / run_c / table
            ).is_dir()

        print("PASS 6: Previous version preserved")

        print("\nALL 6 FAILURE RECOVERY TESTS PASSED")


if __name__ == "__main__":
    main()
