import json
from pathlib import Path

from src.utils.config_reader import load_config


def main():

    env = load_config("config/dev.yaml")
    silver = load_config("config/silver.yaml")

    audit_dir = Path(env["paths"]["audit"])
    reports = []

    for path in audit_dir.glob("*.json"):

        report = json.loads(path.read_text())

        if report.get("pipeline_name") == silver["pipeline_name"]:
            reports.append((path, report))

    if not reports:
        raise RuntimeError("No Silver audit reports found")

    path, report = max(
        reports,
        key=lambda item: item[0].stat().st_mtime
    )

    print("Audit file:", path)
    print("Run ID:", report["run_id"])
    print("Status:", report["status"])

    if report["status"] != "SUCCESS":
        raise RuntimeError("Latest Silver pipeline failed")

    metrics = report["metrics"]

    expected_datasets = len(silver["processing_order"])

    if metrics["successful_datasets"] != expected_datasets:
        raise RuntimeError("Incomplete dataset processing")

    for dataset in silver["processing_order"]:

        input_count = metrics[f"{dataset}_input_records"]
        valid_count = metrics[f"{dataset}_valid_records"]
        quarantine_count = metrics[f"{dataset}_quarantined_records"]
        duplicate_count = metrics[f"{dataset}_duplicate_records"]

        if input_count != (
            valid_count
            + quarantine_count
            + duplicate_count
        ):
            raise RuntimeError(
                f"Reconciliation failed: {dataset}"
            )

        print(
            f"PASS | {dataset} | "
            f"input={input_count} | "
            f"valid={valid_count} | "
            f"quarantine={quarantine_count} | "
            f"duplicates={duplicate_count}"
        )

    total_input = metrics["total_input_records"]
    total_valid = metrics["total_valid_records"]
    total_quarantine = metrics["total_quarantined_records"]
    total_duplicates = metrics["total_duplicate_records"]

    if total_input != (
        total_valid
        + total_quarantine
        + total_duplicates
    ):
        raise RuntimeError("Pipeline reconciliation failed")

    print("-" * 60)
    print("Total input:", total_input)
    print("Total valid:", total_valid)
    print("Total quarantine:", total_quarantine)
    print("Total duplicates:", total_duplicates)
    print("Audit reconciliation successful")


if __name__ == "__main__":
    main()