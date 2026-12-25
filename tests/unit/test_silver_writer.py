import pytest

from src.silver.silver_writer import write_silver


def test_parquet_write(spark, tmp_path):

    df = spark.createDataFrame(
        [(1, "A"), (2, "B")],
        ["id", "name"]
    )

    path = str(tmp_path / "silver")

    write_silver(df, path)

    result = spark.read.parquet(path)

    assert result.count() == 2


def test_overwrite_mode(spark, tmp_path):

    path = str(tmp_path / "silver")

    df1 = spark.createDataFrame(
        [(1,), (2,)], ["id"]
    )

    df2 = spark.createDataFrame(
        [(3,)], ["id"]
    )

    write_silver(df1, path)
    write_silver(df2, path, mode="overwrite")

    result = spark.read.parquet(path)

    assert result.count() == 1
    assert result.collect()[0]["id"] == 3


def test_append_mode(spark, tmp_path):

    path = str(tmp_path / "silver")

    df1 = spark.createDataFrame(
        [(1,)], ["id"]
    )

    df2 = spark.createDataFrame(
        [(2,)], ["id"]
    )

    write_silver(df1, path)
    write_silver(df2, path, mode="append")

    result = spark.read.parquet(path)

    assert result.count() == 2


def test_partitioned_write(spark, tmp_path):

    df = spark.createDataFrame(
        [(1, "2025"), (2, "2026")],
        ["id", "year"]
    )

    path = tmp_path / "silver"

    write_silver(
        df,
        str(path),
        partition_columns=["year"]
    )

    assert (path / "year=2025").is_dir()
    assert (path / "year=2026").is_dir()

    assert spark.read.parquet(str(path)).count() == 2


def test_invalid_write_mode(spark, tmp_path):

    df = spark.createDataFrame(
        [(1,)], ["id"]
    )

    with pytest.raises(ValueError):
        write_silver(
            df,
            str(tmp_path / "silver"),
            mode="invalid"
        )


def test_missing_partition_column(spark, tmp_path):

    df = spark.createDataFrame(
        [(1,)], ["id"]
    )

    with pytest.raises(ValueError):
        write_silver(
            df,
            str(tmp_path / "silver"),
            partition_columns=["year"]
        )


def test_empty_output_path(spark):

    df = spark.createDataFrame(
        [(1,)], ["id"]
    )

    with pytest.raises(ValueError):
        write_silver(df, "")


def test_empty_dataframe(spark, tmp_path):

    df = spark.createDataFrame(
        [], "id INT, name STRING"
    )

    path = str(tmp_path / "silver")

    write_silver(df, path)

    assert spark.read.parquet(path).count() == 0


def test_schema_preservation(spark, tmp_path):

    df = spark.createDataFrame(
        [(1, "A", 100.50)],
        ["id", "name", "price"]
    )

    path = str(tmp_path / "silver")

    write_silver(df, path)

    result = spark.read.parquet(path)

    assert result.schema == df.schema


def test_full_refresh_idempotency(spark, tmp_path):

    df = spark.createDataFrame(
        [(1,), (2,)], ["id"]
    )

    path = str(tmp_path / "silver")

    write_silver(df, path)
    write_silver(df, path)

    result = spark.read.parquet(path)

    assert result.count() == 2

    assert sorted(
        row["id"] for row in result.collect()
    ) == [1, 2]