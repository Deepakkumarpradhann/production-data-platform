import json
from uuid import uuid4
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

from src.utils.logger import get_logger


logger = get_logger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

AUDIT_DIR = PROJECT_ROOT / "logs" / "audit"


class PipelineAudit:

    def __init__(
        self,
        pipeline_name: str,
        audit_dir=None
    ):

        self.audit_dir = (
            Path(audit_dir)
            if audit_dir is not None
            else AUDIT_DIR
        )

        self.run_id = str(uuid4())
        self.pipeline_name = pipeline_name
        self.start_time = datetime.now(timezone.utc)
        self.timer = perf_counter()
        self.status = "RUNNING"
        self.metrics = {}

        logger.info(
            "Pipeline started | pipeline=%s | run_id=%s",
            self.pipeline_name,
            self.run_id
        )

    def add_metric(self, name: str, value):

        self.metrics[name] = value

    def finish(self, status: str, error=None):

        self.status = status

        report = {
            "run_id": self.run_id,
            "pipeline_name": self.pipeline_name,
            "start_time": self.start_time.isoformat(),
            "end_time": datetime.now(timezone.utc).isoformat(),
            "duration_seconds": round(
                perf_counter() - self.timer, 2
            ),
            "status": self.status,
            "metrics": self.metrics,
            "error": str(error) if error else None
        }

        self.audit_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        file_path = (
            self.audit_dir / f"{self.run_id}.json"
        )

        with file_path.open(
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(report, file, indent=4)

        logger.info(
            "Pipeline finished | run_id=%s | status=%s",
            self.run_id,
            self.status
        )

        return report