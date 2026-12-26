import json

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame


class GoldReader:
    """Read tables from a consistent published Gold version."""

    def __init__(
        self,
        spark: SparkSession,
        base_path: str = "data/gold"
    ):

        self.spark = spark
        self.base_path = Path(base_path).resolve()

        manifest_path = (
            self.base_path / "current_manifest.json"
        )

        if not manifest_path.is_file():
            raise FileNotFoundError(
                f"Gold manifest not found: {manifest_path}"
            )

        with manifest_path.open(
            encoding="utf-8"
        ) as file:

            self.manifest = json.load(file)

        if self.manifest["status"] != "SUCCESS":
            raise RuntimeError(
                "Gold version is not successfully published"
            )

        self.run_id = self.manifest["run_id"]
        self.silver_run_id = self.manifest["silver_run_id"]

        self.tables = self.manifest["tables"]

        if not self.tables:
            raise RuntimeError("Gold manifest has no tables")

        if len(self.tables) != self.manifest["total_tables"]:
            raise RuntimeError(
                "Gold manifest table count mismatch"
            )

        self.version_path = (
            self.base_path / "versions" / self.run_id
        ).resolve()

        if self.version_path.parent != (
            self.base_path / "versions"
        ).resolve():

            raise ValueError("Invalid Gold version path")

    def list_tables(self) -> list[str]:

        return sorted(self.tables)

    def read(self, table_name: str) -> DataFrame:

        if table_name not in self.tables:

            raise ValueError(
                f"Unknown Gold table: {table_name}"
            )

        table_path = Path(
            self.tables[table_name]
        ).resolve()

        if table_path != (
            self.version_path / table_name
        ).resolve() or table_path.parent != self.version_path:

            raise ValueError(
                f"Invalid published table path: {table_name}"
            )

        if not table_path.is_dir():

            raise FileNotFoundError(
                f"Gold table missing: {table_path}"
            )

        return self.spark.read.parquet(str(table_path))

    def get_metadata(self) -> dict:

        return {
            "run_id": self.run_id,
            "silver_run_id": self.silver_run_id,
            "published_at": self.manifest["published_at"],
            "total_tables": len(self.tables),
            "tables": self.list_tables()
        }
