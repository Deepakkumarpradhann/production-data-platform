import json
from pathlib import Path


def get_latest_successful_silver_run(
    audit_path: str = "data/audit",
    pipeline_name: str = "silver_transformation",
) -> str:
    """Return the latest successful Silver pipeline run ID."""

    audit_dir = Path(audit_path)

    if not audit_dir.is_dir():
        raise FileNotFoundError(
            f"Audit directory not found: {audit_dir}"
        )

    successful_runs = []

    for audit_file in audit_dir.glob("*.json"):

        with audit_file.open(encoding="utf-8") as file:
            audit = json.load(file)

        if (
            audit.get("pipeline_name") == pipeline_name
            and audit.get("status") == "SUCCESS"
            and audit.get("run_id")
        ):
            successful_runs.append(
                (audit_file.stat().st_mtime, audit["run_id"])
            )

    if not successful_runs:
        raise RuntimeError(
            "No successful Silver pipeline run found"
        )

    successful_runs.sort(reverse=True)

    return successful_runs[0][1]