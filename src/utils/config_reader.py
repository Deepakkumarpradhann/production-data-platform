
from pathlib import Path

import yaml


def load_config(config_path: str) -> dict:
    """Load and validate a YAML configuration file."""

    path = Path(config_path)

    if not path.is_file():
        raise FileNotFoundError(
            f"Configuration file not found: {path}"
        )

    with path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict) or not config:
        raise ValueError(
            f"Invalid or empty configuration: {path}"
        )

    return config
