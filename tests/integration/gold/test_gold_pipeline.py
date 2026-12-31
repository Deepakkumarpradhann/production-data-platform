from decimal import Decimal

from src.gold.data_quality import (
    validate_financial_reconciliation,
    validate_foreign_key,
    validate_primary_key,
)
from src.gold.gold_fingerprint import generate_fingerprint
from src.gold.gold_publisher import publish_gold
from src.gold.gold_reader import GoldReader
from src.gold.gold_writer import write_gold


def test_gold_pipeline_end_to_end(spark, tmp_path):

    base = str(tmp_path / "gold")

    customers = spark.createDataFrame(
        [
            ("CK001", "C001"),
            ("CK002", "C002")
        ],
        ["customer_key", "customer_id"]
    )

    orders = spark.createDataFrame(
        [
            ("O001", "CK001", Decimal("100.00")),
            ("O002", "CK002", Decimal("200.00")),
            ("O003", "CK001", Decimal("150.00"))
        ],
        ["order_id", "customer_key", "order_amount"]
    )

    tables = {
        "dim_customers": customers,
        "fact_orders": orders
    }

    run_id = "integration_run_001"

    staged = {}

    # Stage all tables

    for name, df in tables.items():

        result = write_gold(
            df, name, run_id, base
        )

        assert result["status"] == "STAGED"

        staged[name] = spark.read.parquet(
            result["output_path"]
        )

    # Validate staged data

    checks = [
        validate_primary_key(
            staged["dim_customers"],
            "dim_customers",
            ["customer_key"]
        ),

        validate_primary_key(
            staged["fact_orders"],
            "fact_orders",
            ["order_id"]
        ),

        validate_foreign_key(
            staged["fact_orders"],
            staged["dim_customers"],
            "fact_orders",
            "dim_customers",
            "customer_key",
            "customer_key"
        ),

        validate_financial_reconciliation(
            orders,
            staged["fact_orders"],
            "source_orders",
            "fact_orders",
            "order_amount",
            "order_amount"
        )
    ]

    validation_passed = all(
        check["passed"] for check in checks
    )

    assert validation_passed

    staged_fingerprints = {
        name: generate_fingerprint(df)
        for name, df in staged.items()
    }

    # Publish validated version

    manifest = publish_gold(
        run_id=run_id,
        silver_run_id="silver_integration_001",
        expected_tables=list(tables),
        validation_passed=validation_passed,
        base_path=base
    )

    assert manifest["status"] == "SUCCESS"

    # Read published data

    reader = GoldReader(spark, base)

    assert reader.run_id == run_id
    assert len(reader.list_tables()) == 2

    assert reader.read("dim_customers").count() == 2
    assert reader.read("fact_orders").count() == 3

    # Verify content integrity

    for name, original in tables.items():

        published = reader.read(name)

        # Normalize schema through the staged Parquet data.

        assert (
            staged_fingerprints[name]
            == generate_fingerprint(published)
        )

        assert (
            original.exceptAll(published).count() == 0
        )

        assert (
            published.exceptAll(original).count() == 0
        )

    # Verify financial total

    total = sum(
        row["order_amount"]
        for row in reader.read("fact_orders").collect()
    )

    assert total == Decimal("450.00")
