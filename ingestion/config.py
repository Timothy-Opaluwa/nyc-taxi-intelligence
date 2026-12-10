"""Centralized configuration for NYC Taxi Intelligence."""

import json
import os

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class PipelineConfig:
    """Validated pipeline configuration."""

    project_root: Path
    project_id: str
    bucket_name: str
    region: str
    environment: str
    local_data_dir: Path
    existing_data_dir: Path | None
    log_level: str
    settings: dict[str, Any]


def get_required_env(name: str) -> str:
    """Return a required environment variable."""

    value = os.getenv(name, "").strip()

    if not value:
        raise ValueError(
            f"Missing required environment variable: {name}"
        )

    return value


def resolve_path(
    project_root: Path,
    value: str
) -> Path:
    """Resolve relative paths against the project root."""

    path = Path(value).expanduser()

    if not path.is_absolute():
        path = project_root / path

    return path.resolve()


def load_config(
    project_root: Path | None = None
) -> PipelineConfig:
    """Load and validate application configuration."""

    root = (
        Path(project_root).resolve()
        if project_root is not None
        else PROJECT_ROOT
    )

    load_dotenv(
        dotenv_path=root / ".env",
        override=False
    )

    settings_path = root / "config" / "settings.json"

    if not settings_path.is_file():
        raise FileNotFoundError(
            f"Configuration file not found: {settings_path}"
        )

    with settings_path.open(
        "r",
        encoding="utf-8-sig"
    ) as file:
        settings = json.load(file)

    required_sections = {
        "project_name",
        "pipeline_version",
        "source",
        "storage",
        "download",
        "validation",
        "bigquery"
    }

    missing_sections = (
        required_sections - settings.keys()
    )

    if missing_sections:
        raise ValueError(
            f"Missing configuration sections: "
            f"{sorted(missing_sections)}"
        )

    project_id = get_required_env(
        "GOOGLE_CLOUD_PROJECT"
    )

    bucket_name = get_required_env(
        "GCS_BUCKET_NAME"
    )

    region = os.getenv(
        "GCP_REGION",
        "us-central1"
    ).strip()

    environment = os.getenv(
        "APP_ENV",
        "dev"
    ).strip()

    if environment not in {
        "dev",
        "staging",
        "prod"
    }:
        raise ValueError(
            f"Invalid environment: {environment}"
        )

    log_level = os.getenv(
        "LOG_LEVEL",
        "INFO"
    ).strip().upper()

    if log_level not in {
        "DEBUG",
        "INFO",
        "WARNING",
        "ERROR",
        "CRITICAL"
    }:
        raise ValueError(
            f"Invalid log level: {log_level}"
        )

    local_data_dir = resolve_path(
        root,
        os.getenv("LOCAL_DATA_DIR", "data/raw")
    )

    existing_data_value = os.getenv(
        "EXISTING_DATA_DIR",
        ""
    ).strip()

    existing_data_dir = (
        resolve_path(root, existing_data_value)
        if existing_data_value
        else None
    )

    return PipelineConfig(
        project_root=root,
        project_id=project_id,
        bucket_name=bucket_name,
        region=region,
        environment=environment,
        local_data_dir=local_data_dir,
        existing_data_dir=existing_data_dir,
        log_level=log_level,
        settings=settings
    )


if __name__ == "__main__":

    config = load_config()

    print("=" * 60)
    print("NYC TAXI INTELLIGENCE - CONFIGURATION")
    print("=" * 60)

    print(f"Project: {config.project_id}")
    print(f"Bucket: {config.bucket_name}")
    print(f"Region: {config.region}")
    print(f"Environment: {config.environment}")
    print(f"Local data: {config.local_data_dir}")
    print(f"Existing data: {config.existing_data_dir}")
    print(f"Log level: {config.log_level}")
    print(f"Version: {config.settings['pipeline_version']}")

    print("=" * 60)
    print("Configuration loaded successfully.")