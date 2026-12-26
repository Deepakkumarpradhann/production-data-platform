from src.gold.gold_fingerprint import generate_fingerprint


def test_fingerprint_deterministic(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "amount"]
    )

    assert generate_fingerprint(df) == generate_fingerprint(df)


def test_row_order_independence(spark):

    df1 = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "amount"]
    )

    df2 = spark.createDataFrame(
        [(2, 200), (1, 100)],
        ["id", "amount"]
    )

    assert generate_fingerprint(df1) == generate_fingerprint(df2)


def test_column_order_independence(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "amount"]
    )

    assert generate_fingerprint(df) == generate_fingerprint(
        df.select("amount", "id")
    )


def test_content_change_detection(spark):

    df1 = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "amount"]
    )

    df2 = spark.createDataFrame(
        [(1, 150), (2, 150)],
        ["id", "amount"]
    )

    fp1 = generate_fingerprint(df1)
    fp2 = generate_fingerprint(df2)

    assert fp1["record_count"] == fp2["record_count"]
    assert fp1["schema_hash"] == fp2["schema_hash"]
    assert fp1["data_hash"] != fp2["data_hash"]


def test_duplicate_record_detection(spark):

    df = spark.createDataFrame(
        [(1, 100), (2, 200)],
        ["id", "amount"]
    )

    duplicate = df.unionByName(df)

    fp1 = generate_fingerprint(df)
    fp2 = generate_fingerprint(duplicate)

    assert fp1["record_count"] == 2
    assert fp2["record_count"] == 4
    assert fp1["data_hash"] != fp2["data_hash"]


def test_schema_change_detection(spark):

    df = spark.createDataFrame(
        [(1, 100)],
        ["id", "amount"]
    )

    modified = df.withColumn(
        "amount", df.amount.cast("double")
    )

    assert (
        generate_fingerprint(df)["schema_hash"]
        != generate_fingerprint(modified)["schema_hash"]
    )


def test_null_value_detection(spark):

    df1 = spark.createDataFrame(
        [(1, None)],
        "id long, amount long"
    )

    df2 = spark.createDataFrame(
        [(1, 0)],
        "id long, amount long"
    )

    assert (
        generate_fingerprint(df1)["data_hash"]
        != generate_fingerprint(df2)["data_hash"]
    )


def test_empty_dataset_fingerprint(spark):

    df = spark.createDataFrame(
        [], "id long, amount long"
    )

    result = generate_fingerprint(df)

    assert result["record_count"] == 0
    assert len(result["schema_hash"]) == 64
    assert len(result["data_hash"]) == 64
    assert result == generate_fingerprint(df)


def test_fingerprint_hash_length(spark):

    df = spark.createDataFrame(
        [(1, 100)],
        ["id", "amount"]
    )

    result = generate_fingerprint(df)

    assert len(result["schema_hash"]) == 64
    assert len(result["data_hash"]) == 64
