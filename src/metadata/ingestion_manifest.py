import json
import os

from pathlib import Path
from datetime import datetime, timezone
from tempfile import NamedTemporaryFile

from src.utils.logger import get_logger


logger = get_logger(__name__)


class IngestionManifest:

    def __init__(
        self,
        manifest_path="data/metadata/ingestion_manifest.json"
    ):

        self.manifest_path = Path(manifest_path)

        self.manifest_path.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        self.records = self._load()


    def _load(self):

        if not self.manifest_path.exists():
            return {}

        with self.manifest_path.open(
            "r", encoding="utf-8"
        ) as file:

            return json.load(file)


    def _save(self):

        temp_path = None

        try:

            with NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.manifest_path.parent,
                delete=False
            ) as file:

                temp_path = Path(file.name)

                json.dump(
                    self.records,
                    file,
                    indent=4
                )

                file.flush()
                os.fsync(file.fileno())

            os.replace(
                temp_path,
                self.manifest_path
            )

        finally:

            if temp_path is not None:
                temp_path.unlink(missing_ok=True)


    def is_processed(
        self,
        dataset_name,
        file_hash
    ):

        key = f"{dataset_name}:{file_hash}"

        record = self.records.get(key, {})

        return record.get("status") == "SUCCESS"


    def mark_success(
        self,
        dataset_name,
        file_hash,
        run_id,
        source_records,
        output_path
    ):

        key = f"{dataset_name}:{file_hash}"

        self.records[key] = {
            "dataset_name": dataset_name,
            "file_hash": file_hash,
            "run_id": run_id,
            "source_records": source_records,
            "output_path": output_path,
            "processed_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": "SUCCESS"
        }

        self._save()

        logger.info(
            "Manifest updated | dataset=%s | run_id=%s",
            dataset_name,
            run_id
        )