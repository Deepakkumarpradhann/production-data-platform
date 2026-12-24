from pathlib import Path

from src.storage.quarantine_writer import write_quarantine


def test_quarantine_writer(spark, tmp_path):

    df = spark.createDataFrame(
        [
            ("review1", "INVALID_SCORE"),
            ("review2", "INVALID_DATE")
        ],
        ["review_id", "_corrupt_record"]
    )

    output_path = write_quarantine(
        df=df,
        dataset_name="reviews",
        batch_id="batch_001",
        source_file="reviews.csv",
        base_path=str(tmp_path)
    )

    assert Path(output_path).exists()

    result = spark.read.parquet(output_path)

    assert result.count() == 2

    expected_columns = [
        "_dataset_name",
        "_batch_id",
        "_source_file",
        "_error_reason",
        "_ingestion_timestamp"
    ]

    for column in expected_columns:
        assert column in result.columns

    row = result.first()

    assert row["_dataset_name"] == "reviews"
    assert row["_batch_id"] == "batch_001"
    assert row["_source_file"] == "reviews.csv"
    assert row["_error_reason"] == "CSV_PARSE_ERROR"
    assert row["_ingestion_timestamp"] is not None
