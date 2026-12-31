import json
from pathlib import Path

manifest = json.loads(
    Path("data/gold/current_manifest.json").read_text()
)

version_path = Path(manifest["version_path"])

if not version_path.is_dir():
    raise RuntimeError("Gold version directory missing")

tables = manifest["tables"]

if len(tables) != 11:
    raise RuntimeError("Expected 11 Gold tables")

for table_name in tables:
    table_path = version_path / table_name

    if not table_path.is_dir():
        raise RuntimeError(f"Missing table: {table_name}")

    if not any(table_path.rglob("*.parquet")):
        raise RuntimeError(f"No Parquet files: {table_name}")

    print(f"PASS | {table_name}")

print("ALL 11 GOLD TABLES VERIFIED")
