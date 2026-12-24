import json

from src.audit.pipeline_audit import PipelineAudit


def test_audit_initialization():

    audit = PipelineAudit("test_pipeline")

    assert audit.pipeline_name == "test_pipeline"
    assert audit.status == "RUNNING"
    assert audit.run_id is not None
    assert audit.metrics == {}


def test_unique_run_id():

    audit1 = PipelineAudit("test_pipeline")
    audit2 = PipelineAudit("test_pipeline")

    assert audit1.run_id != audit2.run_id


def test_add_metric():

    audit = PipelineAudit("test_pipeline")

    audit.add_metric("total_records", 1000)

    assert audit.metrics["total_records"] == 1000


def test_success_audit(tmp_path, monkeypatch):

    monkeypatch.setattr(
        "src.audit.pipeline_audit.AUDIT_DIR",
        tmp_path
    )

    audit = PipelineAudit("test_pipeline")

    audit.add_metric("total_records", 1000)

    report = audit.finish("SUCCESS")

    assert report["status"] == "SUCCESS"
    assert report["error"] is None
    assert report["duration_seconds"] >= 0
    assert report["metrics"]["total_records"] == 1000

    file_path = tmp_path / f"{audit.run_id}.json"

    assert file_path.exists()

    saved_report = json.loads(
        file_path.read_text(encoding="utf-8")
    )

    assert saved_report == report


def test_failure_audit(tmp_path, monkeypatch):

    monkeypatch.setattr(
        "src.audit.pipeline_audit.AUDIT_DIR",
        tmp_path
    )

    audit = PipelineAudit("test_pipeline")

    error = ValueError("Validation failed")

    report = audit.finish("FAILED", error=error)

    assert report["status"] == "FAILED"
    assert report["error"] == "Validation failed"

    file_path = tmp_path / f"{audit.run_id}.json"

    assert file_path.exists()