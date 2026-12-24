from src.ingestion.csv_reader import read_csv
from src.utils.config_reader import load_config
from src.validation.corrupt_records import (
    split_corrupt_records,
    CORRUPT_COLUMN
)


def test_corrupt_record_capture(spark, tmp_path):

    csv_file = tmp_path / "reviews.csv"

    csv_file.write_text(
        "review_id,order_id,review_score,"
        "review_comment_title,review_comment_message,"
        "review_creation_date,review_answer_timestamp\n"
        "review1,order1,5,Good,Excellent product,"
        "2018-01-01 00:00:00,2018-01-02 00:00:00\n"
        "review2,order2,INVALID,Bad,Invalid score,"
        "2018-01-01 00:00:00,2018-01-02 00:00:00\n",
        encoding="utf-8"
    )

    config = load_config("config/sources.yaml")
    config["base_path"] = str(tmp_path)
    config["datasets"]["reviews"]["file_name"] = "reviews.csv"

    df = read_csv(
        spark,
        config,
        "reviews",
        capture_corrupt=True
    ).cache()

    try:
        assert df.count() == 2
        assert CORRUPT_COLUMN in df.columns

        valid_df, corrupt_df = split_corrupt_records(df)

        assert valid_df.count() == 1
        assert corrupt_df.count() == 1

        assert CORRUPT_COLUMN not in valid_df.columns

        corrupt_row = corrupt_df.collect()[0]

        assert "INVALID" in corrupt_row[CORRUPT_COLUMN]

    finally:
        df.unpersist()
