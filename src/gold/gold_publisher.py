import fcntl
import json
import os
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4


def publish_gold(
    run_id: str,
    silver_run_id: str,
    expected_tables: Sequence[str],
    validation_passed: bool,
    base_path: str = "data/gold"
) -> dict:
    """Publish a validated Gold version atomically."""

    if not validation_passed:
        raise ValueError(
            "Gold publication blocked: validation failed"
        )

    if not re.fullmatch(r"[a-zA-Z0-9_-]+", run_id):
        raise ValueError(f"Invalid run ID: {run_id}")

    if not expected_tables:
        raise ValueError("Expected tables cannot be empty")

    if len(expected_tables) != len(set(expected_tables)):
        raise ValueError("Duplicate expected tables")

    for table in expected_tables:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", table):
            raise ValueError(f"Invalid table name: {table}")

    root = Path(base_path)

    staging_path = root / "_staging" / run_id
    version_path = root / "versions" / run_id
    manifest_path = root / "current_manifest.json"

    root.mkdir(parents=True, exist_ok=True)
    version_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    lock_path = root / ".publish.lock"

    with lock_path.open("a") as lock_file:

        fcntl.flock(
            lock_file.fileno(),
            fcntl.LOCK_EX
        )

        if version_path.exists():
            raise FileExistsError(
                f"Gold version already exists: {run_id}"
            )

        if not staging_path.is_dir():
            raise FileNotFoundError(
                f"Staging directory missing: {staging_path}"
            )

        missing_tables = [
            table
            for table in expected_tables
            if not (staging_path / table).is_dir()
        ]

        if missing_tables:
            raise RuntimeError(
                f"Missing Gold tables: {missing_tables}"
            )

        manifest = {
            "run_id": run_id,
            "silver_run_id": silver_run_id,
            "status": "SUCCESS",
            "published_at": datetime.now(
                UTC
            ).isoformat(),
            "total_tables": len(expected_tables),
            "version_path": str(version_path),
            "tables": {
                table: str(version_path / table)
                for table in expected_tables
            }
        }

        temp_manifest = root / (
            f".manifest_{uuid4().hex}.tmp"
        )

        try:
            with temp_manifest.open(
                "w",
                encoding="utf-8"
            ) as file:

                json.dump(manifest, file, indent=4)

                file.flush()
                os.fsync(file.fileno())

            os.rename(staging_path, version_path)

            try:
                os.replace(temp_manifest, manifest_path)

            except OSError:

                try:
                    version_path.rename(staging_path)

                except OSError as rollback_error:
                    raise RuntimeError(
                        f"Gold rollback failed for {run_id}: "
                        f"inspect {version_path} and {staging_path}"
                    ) from rollback_error

                raise

        finally:
            temp_manifest.unlink(missing_ok=True)

        return manifest