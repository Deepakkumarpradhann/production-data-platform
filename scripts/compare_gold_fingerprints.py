import json
from pathlib import Path


def main():

    audit_path = Path("data/audit")

    baseline = json.loads(
        (audit_path / "gold_fingerprint_baseline.json").read_text()
    )

    rerun = json.loads(
        (audit_path / "gold_fingerprint_rerun.json").read_text()
    )

    assert baseline["run_id"] != rerun["run_id"]
    assert baseline["silver_run_id"] == rerun["silver_run_id"]

    assert len(baseline["tables"]) == 11
    assert len(rerun["tables"]) == 11
    assert set(baseline["tables"]) == set(rerun["tables"])

    results = []

    print("\n===== GOLD IDEMPOTENCY VERIFICATION =====")

    for table in sorted(baseline["tables"]):

        before = baseline["tables"][table]
        after = rerun["tables"][table]

        count_match = (
            before["record_count"] == after["record_count"]
        )

        schema_match = (
            before["schema_hash"] == after["schema_hash"]
        )

        data_match = (
            before["data_hash"] == after["data_hash"]
        )

        passed = all([
            count_match,
            schema_match,
            data_match
        ])

        result = {
            "table": table,
            "record_count_match": count_match,
            "schema_match": schema_match,
            "data_match": data_match,
            "passed": passed
        }

        results.append(result)

        status = "PASS" if passed else "FAIL"

        print(
            f"{status} | {table} | "
            f"count={count_match} | "
            f"schema={schema_match} | "
            f"data={data_match}"
        )

    passed_tables = sum(
        result["passed"] for result in results
    )

    failed_tables = len(results) - passed_tables

    report = {
        "baseline_run_id": baseline["run_id"],
        "rerun_run_id": rerun["run_id"],
        "silver_run_id": baseline["silver_run_id"],
        "total_tables": len(results),
        "passed_tables": passed_tables,
        "failed_tables": failed_tables,
        "status": "PASS" if failed_tables == 0 else "FAIL",
        "results": results
    }

    report_path = audit_path / "gold_idempotency_report.json"

    report_path.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8"
    )

    print("\n===== IDEMPOTENCY SUMMARY =====")
    print(f"Total tables: {len(results)}")
    print(f"Passed tables: {passed_tables}")
    print(f"Failed tables: {failed_tables}")
    print(f"Report: {report_path}")

    if failed_tables:
        raise RuntimeError("GOLD IDEMPOTENCY TEST FAILED")

    print("GOLD IDEMPOTENCY TEST PASSED")


if __name__ == "__main__":
    main()
