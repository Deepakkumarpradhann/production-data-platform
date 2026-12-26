import hashlib

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def generate_fingerprint(df: DataFrame) -> dict:

    """Generate an order-independent dataset fingerprint."""

    columns = sorted(df.columns)

    if not columns:
        raise ValueError("Cannot fingerprint empty schema")

    schema_json = df.select(*columns).schema.json()

    schema_hash = hashlib.sha256(
        schema_json.encode("utf-8")
    ).hexdigest()

    row_hashes = df.select(
        F.sha2(
            F.to_json(
                F.struct(
                    *[F.col(column) for column in columns]
                ),
                {"ignoreNullFields": "false"}
            ),
            256
        ).alias("row_hash")
    )

    ordered_hashes = row_hashes.orderBy("row_hash")

    digest = hashlib.sha256()

    record_count = 0

    for row in ordered_hashes.toLocalIterator():

        digest.update(
            row["row_hash"].encode("utf-8")
        )

        digest.update(b"\n")

        record_count += 1

    return {
        "record_count": record_count,
        "schema_hash": schema_hash,
        "data_hash": digest.hexdigest()
    }
