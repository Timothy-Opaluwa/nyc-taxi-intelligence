"""Automated tests for pipeline configuration."""

import json

import pytest

from ingestion.config import load_config


@pytest.fixture
def project(tmp_path, monkeypatch):
    """Create an isolated temporary project."""

    environment_variables = [
        "GOOGLE_CLOUD_PROJECT",
        "GCS_BUCKET_NAME",
        "GCP_REGION",
        "APP_ENV",
        "LOCAL_DATA_DIR",
        "EXISTING_DATA_DIR",
        "LOG_LEVEL"
    ]

    for variable in environment_variables:

        monkeypatch.delenv(
            variable,
            raising=False
        )

    config_directory = tmp_path / "config"

    config_directory.mkdir()

    settings = {
        "project_name": "nyc-taxi-intelligence",
        "pipeline_version": "1.0.0",
        "source": {
            "name": "NYC Taxi",
            "base_url": "https://example.com/data",
            "taxi_type": "yellow",
            "start_year": 2024,
            "start_month": 1,
            "end_year": 2024,
            "end_month": 12
        },
        "storage": {
            "bronze_prefix": "bronze",
            "silver_prefix": "silver",
            "metadata_prefix": "metadata",
            "quarantine_prefix": "quarantine",
            "reference_prefix": "reference"
        },
        "download": {
            "connect_timeout_seconds": 15,
            "read_timeout_seconds": 120,
            "max_attempts": 5,
            "retry_min_wait_seconds": 2,
            "retry_max_wait_seconds": 60,
            "chunk_size_bytes": 1048576
        },
        "validation": {
            "minimum_file_size_bytes": 1024,
            "minimum_row_count": 1,
            "checksum_algorithm": "sha256",
            "required_columns": ["VendorID"]
        },
        "bigquery": {
            "warehouse_dataset": "test_warehouse",
            "analytics_dataset": "test_analytics"
        }
    }

    settings_path = (
        config_directory / "settings.json"
    )

    settings_path.write_text(
        json.dumps(settings),
        encoding="utf-8"
    )

    environment = {
        "GOOGLE_CLOUD_PROJECT": "test-project",
        "GCS_BUCKET_NAME": "test-bucket",
        "GCP_REGION": "us-central1",
        "APP_ENV": "dev",
        "LOCAL_DATA_DIR": "data/raw",
        "EXISTING_DATA_DIR": "existing_data",
        "LOG_LEVEL": "INFO"
    }

    # Register changes with monkeypatch so dotenv
    # variables cannot leak into subsequent tests.

    for variable in environment_variables:

        monkeypatch.setenv(variable, "")
        monkeypatch.delenv(variable)

    write_environment(tmp_path, environment)

    return tmp_path, environment, settings


def write_environment(root, environment):
    """Write a temporary dotenv file."""

    content = "\n".join(
        f"{key}={value}"
        for key, value in environment.items()
    )

    (root / ".env").write_text(
        content,
        encoding="utf-8"
    )


def test_valid_configuration(project):

    root, environment, settings = project

    config = load_config(project_root=root)

    assert config.project_id == "test-project"
    assert config.bucket_name == "test-bucket"
    assert config.region == "us-central1"
    assert config.environment == "dev"
    assert config.log_level == "INFO"


def test_project_root(project):

    root, environment, settings = project

    config = load_config(project_root=root)

    assert config.project_root == root.resolve()


def test_local_data_path(project):

    root, environment, settings = project

    config = load_config(project_root=root)

    assert config.local_data_dir == (
        root / "data" / "raw"
    ).resolve()


def test_existing_data_path(project):

    root, environment, settings = project

    config = load_config(project_root=root)

    assert config.existing_data_dir == (
        root / "existing_data"
    ).resolve()


def test_optional_existing_data_path(project):

    root, environment, settings = project

    environment["EXISTING_DATA_DIR"] = ""

    write_environment(root, environment)

    config = load_config(project_root=root)

    assert config.existing_data_dir is None


def test_absolute_data_path(project):

    root, environment, settings = project

    absolute_path = root / "absolute_data"

    environment["LOCAL_DATA_DIR"] = str(
        absolute_path
    )

    write_environment(root, environment)

    config = load_config(project_root=root)

    assert config.local_data_dir == (
        absolute_path.resolve()
    )


def test_settings_loaded(project):

    root, environment, settings = project

    config = load_config(project_root=root)

    assert config.settings["pipeline_version"] == "1.0.0"

    assert config.settings["source"]["taxi_type"] == (
        "yellow"
    )

    assert config.settings["storage"]["bronze_prefix"] == (
        "bronze"
    )


@pytest.mark.parametrize(
    "variable",
    [
        "GOOGLE_CLOUD_PROJECT",
        "GCS_BUCKET_NAME"
    ]
)
def test_missing_required_environment_variable(
    project,
    variable
):

    root, environment, settings = project

    environment.pop(variable)

    write_environment(root, environment)

    with pytest.raises(ValueError):

        load_config(project_root=root)


@pytest.mark.parametrize(
    "environment_name",
    ["dev", "staging", "prod"]
)
def test_valid_environments(
    project,
    environment_name
):

    root, environment, settings = project

    environment["APP_ENV"] = environment_name

    write_environment(root, environment)

    config = load_config(project_root=root)

    assert config.environment == environment_name


def test_invalid_environment(project):

    root, environment, settings = project

    environment["APP_ENV"] = "invalid"

    write_environment(root, environment)

    with pytest.raises(ValueError):

        load_config(project_root=root)


@pytest.mark.parametrize(
    "log_level",
    ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
)
def test_valid_log_levels(project, log_level):

    root, environment, settings = project

    environment["LOG_LEVEL"] = log_level

    write_environment(root, environment)

    config = load_config(project_root=root)

    assert config.log_level == log_level


def test_invalid_log_level(project):

    root, environment, settings = project

    environment["LOG_LEVEL"] = "INVALID"

    write_environment(root, environment)

    with pytest.raises(ValueError):

        load_config(project_root=root)


def test_environment_variable_precedence(
    project,
    monkeypatch
):

    root, environment, settings = project

    monkeypatch.setenv(
        "GOOGLE_CLOUD_PROJECT",
        "override-project"
    )

    config = load_config(project_root=root)

    assert config.project_id == "override-project"


def test_missing_settings_file(project):

    root, environment, settings = project

    (root / "config" / "settings.json").unlink()

    with pytest.raises(
        (FileNotFoundError, ValueError)
    ):

        load_config(project_root=root)


def test_invalid_json(project):

    root, environment, settings = project

    path = root / "config" / "settings.json"

    path.write_text(
        "{ invalid json }",
        encoding="utf-8"
    )

    with pytest.raises(ValueError):

        load_config(project_root=root)


@pytest.mark.parametrize(
    "section",
    [
        "source",
        "storage",
        "download",
        "validation",
        "bigquery"
    ]
)
def test_missing_settings_section(
    project,
    section
):

    root, environment, settings = project

    settings.pop(section)

    path = root / "config" / "settings.json"

    path.write_text(
        json.dumps(settings),
        encoding="utf-8"
    )

    with pytest.raises(ValueError):

        load_config(project_root=root)