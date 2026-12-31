import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from src.gold.audit_reader import get_latest_successful_silver_run

PROJECT_ROOT = Path(__file__).resolve().parents[1]
AUDIT_PATH = PROJECT_ROOT / "data/audit"
MANIFEST_PATH = PROJECT_ROOT / "data/gold/current_manifest.json"


def parse_timestamp(value):
    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:
        raise ValueError("Timezone is required")

    return timestamp.astimezone(timezone.utc)


def read_json(path):
    with path.open() as file:
        return json.load(file)


def require(condition, message):
    if not condition:
        raise RuntimeError(f"FAIL | {message}")

    print(f"PASS | {message}")


def main():
    if len(sys.argv) != 2:
        raise ValueError("DAG start timestamp is required")

    dag_start = parse_timestamp(sys.argv[1])

    manifest = read_json(MANIFEST_PATH)

    gold_run_id = manifest["run_id"]
    silver_run_id = manifest["silver_run_id"]

    latest_silver_run_id = get_latest_successful_silver_run(
        audit_path=str(AUDIT_PATH)
    )

    silver = read_json(
        AUDIT_PATH / f"{silver_run_id}.json"
    )

    gold = read_json(
        AUDIT_PATH / f"gold_{gold_run_id}.json"
    )

    print("===== ENHANCED LINEAGE VALIDATION =====")

    require(
        manifest["status"] == "SUCCESS",
        "Gold publication successful",
    )

    require(
        silver["status"] == "SUCCESS",
        "Silver audit successful",
    )

    require(
        gold["status"] == "SUCCESS",
        "Gold audit successful",
    )

    require(
        silver["pipeline_name"] == "silver_transformation",
        "Silver pipeline identity verified",
    )

    require(
        gold["pipeline_name"] == "gold_transformation",
        "Gold pipeline identity verified",
    )

    require(
        silver["run_id"] == silver_run_id,
        "Silver audit Run ID matches",
    )

    require(
        gold["run_id"] == gold_run_id,
        "Gold audit Run ID matches",
    )

    require(
        gold["silver_run_id"] == silver_run_id,
        "Gold references correct Silver run",
    )

    require(
        latest_silver_run_id == silver_run_id,
        "Latest successful Silver run matches",
    )

    silver_start = parse_timestamp(silver["start_time"])
    silver_end = parse_timestamp(silver["end_time"])

    gold_start = parse_timestamp(gold["started_at"])
    gold_end = parse_timestamp(gold["completed_at"])

    published_at = parse_timestamp(manifest["published_at"])

    require(
        dag_start <= silver_start <= silver_end,
        "Silver processed after DAG started",
    )

    require(
        silver_end <= gold_start,
        "Silver completed before Gold started",
    )

    require(
        gold_start <= published_at <= gold_end,
        "Gold published during Gold execution",
    )

    require(
        gold_end <= datetime.now(timezone.utc),
        "Gold execution timestamps are valid",
    )

    print(f"Silver Run ID: {silver_run_id}")
    print(f"Gold Run ID: {gold_run_id}")

    print("ENHANCED LINEAGE VALIDATION PASSED")


if __name__ == "__main__":
    main()
