import hashlib
from pathlib import Path

from src.utils.logger import get_logger


logger = get_logger(__name__)


def calculate_file_hash(
    file_path: str,
    chunk_size: int = 1024 * 1024
) -> str:
    """Generate SHA-256 fingerprint for a source file."""

    path = Path(file_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Source file not found: {file_path}"
        )

    sha256 = hashlib.sha256()

    with path.open("rb") as file:

        while chunk := file.read(chunk_size):

            sha256.update(chunk)

    file_hash = sha256.hexdigest()

    logger.info(
        "File hash generated | file=%s | hash=%s",
        file_path,
        file_hash
    )

    return file_hash