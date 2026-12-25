from src.silver.quarantine_writer import write_quarantine


def test_quarantine_write(spark, tmp_path):

    df = spark.createDataFrame(
        [(1, "Invalid record")],
        ["id", "message"]
    )

    metrics = write_quarantine(
        quarantine={"missing_required": df},
        dataset_name="customers",
        base_path=str(tmp_path),
        run_id="test_run_001"
    )

    output_path = (
        tmp_path
        / "customers"
        / "run_id=test_run_001"
        / "reason=missing_required"
    )

    assert output_path.exists()
    assert metrics["missing_required"] == 1

    result = spark.read.parquet(str(output_path))

    assert result.count() == 1


def test_quarantine_metadata(spark, tmp_path):

    df = spark.createDataFrame(
        [(1,)],
        ["id"]
    )

    write_quarantine(
        quarantine={"business_rule_failures": df},
        dataset_name="orders",
        base_path=str(tmp_path),
        run_id="test_run_002"
    )

    output_path = (
        tmp_path
        / "orders"
        / "run_id=test_run_002"
        / "reason=business_rule_failures"
    )

    result = spark.read.parquet(str(output_path))
    row = result.first()

    assert row["_quarantine_reason"] == (
        "business_rule_failures"
    )

    assert row["_quarantine_run_id"] == "test_run_002"
    assert row["_quarantine_timestamp"] is not None


def test_empty_quarantine(spark, tmp_path):

    df = spark.createDataFrame(
        [],
        "id INT"
    )

    metrics = write_quarantine(
        quarantine={"missing_required": df},
        dataset_name="customers",
        base_path=str(tmp_path),
        run_id="test_run_003"
    )

    assert metrics["missing_required"] == 0
    assert not (tmp_path / "customers").exists()


def test_multiple_quarantine_reasons(spark, tmp_path):

    missing_df = spark.createDataFrame(
        [(1,), (2,)],
        ["id"]
    )

    invalid_df = spark.createDataFrame(
        [(3,)],
        ["id"]
    )

    metrics = write_quarantine(
        quarantine={
            "missing_required": missing_df,
            "business_rule_failures": invalid_df
        },
        dataset_name="orders",
        base_path=str(tmp_path),
        run_id="test_run_004"
    )

    assert metrics["missing_required"] == 2
    assert metrics["business_rule_failures"] == 1

    base = (
        tmp_path
        / "orders"
        / "run_id=test_run_004"
    )

    assert (base / "reason=missing_required").exists()
    assert (base / "reason=business_rule_failures").exists()


def test_quarantine_overwrite(spark, tmp_path):

    first_df = spark.createDataFrame(
        [(1,), (2,)],
        ["id"]
    )

    second_df = spark.createDataFrame(
        [(3,)],
        ["id"]
    )

    for df in [first_df, second_df]:

        write_quarantine(
            quarantine={"missing_required": df},
            dataset_name="customers",
            base_path=str(tmp_path),
            run_id="same_run"
        )

    output_path = (
        tmp_path
        / "customers"
        / "run_id=same_run"
        / "reason=missing_required"
    )

    result = spark.read.parquet(str(output_path))

    assert result.count() == 1
    assert result.first()["id"] == 3