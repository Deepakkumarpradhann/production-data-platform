import json
import sys
from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

MANIFEST_PATH = (
    PROJECT_ROOT / "data/gold/current_manifest.json"
)


def parse_timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        raise ValueError("Timestamp must include timezone")

    return timestamp.astimezone(timezone.utc)


def main():
    if len(sys.argv) != 2:
        raise ValueError("DAG start timestamp is required")

    dag_started_at = parse_timestamp(sys.argv[1])

    with MANIFEST_PATH.open() as file:
        manifest = json.load(file)

    if manifest.get("status") != "SUCCESS":
        raise RuntimeError("Gold publication is not successful")

    published_at = parse_timestamp(manifest["published_at"])

    print("===== GOLD FRESHNESS VALIDATION =====")
    print(f"Gold Run ID: {manifest['run_id']}")
    print(f"DAG started at: {dag_started_at}")
    print(f"Gold published at: {published_at}")

    if published_at < dag_started_at:
        raise RuntimeError(
            "STALE DATA: Gold was published before DAG started"
        )

    print("GOLD FRESHNESS VALIDATION PASSED")


if __name__ == "__main__":
    main()
