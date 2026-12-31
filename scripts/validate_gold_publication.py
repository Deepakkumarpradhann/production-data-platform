import json
from pathlib import Path


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def main():
    manifest_path = Path("data/gold/current_manifest.json")

    manifest = json.loads(manifest_path.read_text())

    run_id = manifest["run_id"]

    require(
        manifest["status"] == "SUCCESS",
        "Gold publication failed",
    )

    audit_path = Path(f"data/audit/gold_{run_id}.json")

    audit = json.loads(audit_path.read_text())

    require(
        audit["status"] == "SUCCESS",
        "Gold audit status failed",
    )

    require(
        audit["run_id"] == run_id,
        "Gold run ID mismatch",
    )

    require(
        audit["silver_run_id"] == manifest["silver_run_id"],
        "Silver run ID mismatch",
    )

    quality = audit["data_quality"]

    require(
        quality["passed"] is True,
        "Gold quality validation failed",
    )

    require(
        quality["failed_checks"] == 0,
        "Gold contains failed quality checks",
    )

    require(
        quality["total_checks"] > 0,
        "No quality checks executed",
    )

    require(
        manifest["total_tables"] == 11
        and len(manifest["tables"]) == 11,
        "Gold table count mismatch",
    )

    print("===== GOLD PUBLICATION VALIDATION =====")
    print("Run ID:", run_id)
    print("Silver Run ID:", manifest["silver_run_id"])
    print("Total tables:", manifest["total_tables"])
    print("Total checks:", quality["total_checks"])
    print("Failed checks:", quality["failed_checks"])
    print("GOLD PUBLICATION VALIDATION PASSED")


if __name__ == "__main__":
    main()
