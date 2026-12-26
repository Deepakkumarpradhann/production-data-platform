import json
import os
import re

from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4


class GoldPipelineAudit:
    """Track Gold pipeline execution and audit metrics."""

    def __init__(
        self,
        silver_run_id: str,
        audit_path: str = "data/audit"
    ):
        self.run_id = str(uuid4())
        self.audit_path = Path(audit_path)
        self.start_time = perf_counter()

        self.report = {
            "run_id": self.run_id,
            "pipeline_name": "gold_transformation",
            "silver_run_id": silver_run_id,
            "status": "RUNNING",
            "started_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "completed_at": None,
            "duration_seconds": None,
            "tables": {},
            "data_quality": None,
            "publication": None,
            "error": None
        }

        self.save()

    def record_table(
        self,
        table_name: str,
        record_count: int,
        output_path: str
    ):
        if record_count < 0:
            raise ValueError("Invalid record count")

        if not re.fullmatch(
            r"[a-z][a-z0-9_]*", table_name
        ):
            raise ValueError("Invalid table name")

        self.report["tables"][table_name] = {
            "record_count": record_count,
            "output_path": output_path,
            "status": "STAGED"
        }

    def record_validation(self, validation_report: dict):

        self.report["data_quality"] = validation_report

    def record_publication(self, manifest: dict):

        if manifest["run_id"] != self.run_id:
            raise ValueError("Publication run ID mismatch")

        if manifest["status"] != "SUCCESS":
            raise ValueError("Publication was unsuccessful")

        if set(manifest["tables"]) != set(
            self.report["tables"]
        ):
            raise ValueError("Published table mismatch")

        self.report["publication"] = manifest

        for table, path in manifest["tables"].items():

            self.report["tables"][table]["status"] = (
                "PUBLISHED"
            )

            self.report["tables"][table]["output_path"] = path

    def finish(
        self,
        status: str,
        error: Exception | None = None
    ):
        if status not in {"SUCCESS", "FAILED"}:
            raise ValueError("Invalid final status")

        if self.report["status"] != "RUNNING":
            raise RuntimeError("Audit already finalized")

        if status == "SUCCESS":

            validation = self.report["data_quality"]

            if not validation or not validation["passed"]:
                raise RuntimeError(
                    "Successful validation required"
                )

            if not self.report["publication"]:
                raise RuntimeError(
                    "Successful publication required"
                )

        self.report["status"] = status

        self.report["completed_at"] = datetime.now(
            timezone.utc
        ).isoformat()

        self.report["duration_seconds"] = round(
            perf_counter() - self.start_time, 2
        )

        self.report["total_tables"] = len(
            self.report["tables"]
        )

        if error is not None:

            self.report["error"] = {
                "error_type": type(error).__name__,
                "message": str(error)
            }

        return self.save()

    def save(self):

        self.audit_path.mkdir(
            parents=True,
            exist_ok=True
        )

        output = self.audit_path / (
            f"gold_{self.run_id}.json"
        )

        temporary = self.audit_path / (
            f".gold_{self.run_id}_{uuid4().hex}.tmp"
        )

        try:
            with temporary.open(
                "w", encoding="utf-8"
            ) as file:

                json.dump(
                    self.report,
                    file,
                    indent=4
                )

                file.flush()
                os.fsync(file.fileno())

            os.replace(temporary, output)

        finally:
            temporary.unlink(missing_ok=True)

        return str(output)
