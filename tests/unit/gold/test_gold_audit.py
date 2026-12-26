import json

from pathlib import Path

import pytest

from src.gold.gold_audit import GoldPipelineAudit


def read_audit(audit):

    path = audit.audit_path / f"gold_{audit.run_id}.json"

    return json.loads(path.read_text())


def test_audit_initialization(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    report = read_audit(audit)

    assert report["status"] == "RUNNING"
    assert report["run_id"] == audit.run_id
    assert report["silver_run_id"] == "silver-test-run"
    assert report["completed_at"] is None


def test_unique_run_ids(tmp_path):

    first = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    second = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    assert first.run_id != second.run_id


def test_record_table(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.record_table(
        "dim_customers",
        100,
        "data/gold/staging/dim_customers"
    )

    audit.save()

    report = read_audit(audit)

    table = report["tables"]["dim_customers"]

    assert table["record_count"] == 100
    assert table["status"] == "STAGED"


def test_successful_execution(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.record_table(
        "dim_customers", 100, "staging/dim_customers"
    )

    audit.record_validation({
        "passed": True,
        "total_checks": 62,
        "passed_checks": 62,
        "failed_checks": 0
    })

    audit.record_publication({
        "run_id": audit.run_id,
        "status": "SUCCESS",
        "tables": {
            "dim_customers": "versions/dim_customers"
        }
    })

    output = audit.finish("SUCCESS")

    report = read_audit(audit)

    assert Path(output).exists()
    assert report["status"] == "SUCCESS"
    assert report["total_tables"] == 1
    assert report["duration_seconds"] >= 0
    assert report["completed_at"] is not None
    assert report["error"] is None

    assert (
        report["tables"]["dim_customers"]["status"]
        == "PUBLISHED"
    )

    assert (
        report["tables"]["dim_customers"]["output_path"]
        == "versions/dim_customers"
    )


def test_failed_execution(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.finish(
        "FAILED",
        RuntimeError("Data quality validation failed")
    )

    report = read_audit(audit)

    assert report["status"] == "FAILED"
    assert report["error"]["error_type"] == "RuntimeError"

    assert (
        report["error"]["message"]
        == "Data quality validation failed"
    )


def test_success_without_validation(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    with pytest.raises(RuntimeError):
        audit.finish("SUCCESS")


def test_success_without_publication(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.record_validation({"passed": True})

    with pytest.raises(RuntimeError):
        audit.finish("SUCCESS")


def test_invalid_publication_run_id(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    with pytest.raises(ValueError):

        audit.record_publication({
            "run_id": "incorrect-run-id",
            "status": "SUCCESS",
            "tables": {}
        })


def test_negative_record_count(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    with pytest.raises(ValueError):

        audit.record_table(
            "dim_customers", -10, "test/path"
        )


def test_duplicate_finalization(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.finish("FAILED")

    with pytest.raises(RuntimeError):
        audit.finish("FAILED")


def test_invalid_status(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    with pytest.raises(ValueError):
        audit.finish("UNKNOWN")


def test_atomic_audit_persistence(tmp_path):

    audit = GoldPipelineAudit(
        "silver-test-run", str(tmp_path)
    )

    audit.save()
    audit.save()

    report = read_audit(audit)

    assert report["run_id"] == audit.run_id
    assert len(list(tmp_path.glob("*.json"))) == 1
    assert not list(tmp_path.glob("*.tmp"))
