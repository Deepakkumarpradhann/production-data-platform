import re
from pathlib import Path

from pyspark.sql import DataFrame


def write_gold(
    df: DataFrame,
    table_name: str,
    run_id: str,
    base_path: str = "data/gold"
) -> dict:
    """Write a Gold table to a run-specific staging path."""

    if not re.fullmatch(r"[a-z][a-z0-9_]*", table_name):
        raise ValueError(
            f"Invalid table name: {table_name}"
        )

    if not re.fullmatch(r"[a-zA-Z0-9_-]+", run_id):
        raise ValueError(
            f"Invalid run ID: {run_id}"
        )

    staging_path = (
        Path(base_path)
        / "_staging"
        / run_id
        / table_name
    )

    staging_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    (
        df.write
        .mode("errorifexists")
        .format("parquet")
        .option("compression", "snappy")
        .save(str(staging_path))
    )

    return {
        "table_name": table_name,
        "run_id": run_id,
        "output_path": str(staging_path),
        "format": "parquet",
        "compression": "snappy",
        "status": "STAGED"
    }