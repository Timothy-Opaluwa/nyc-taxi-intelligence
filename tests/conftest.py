"""Shared configuration for isolated automated tests."""

import pytest


@pytest.fixture(autouse=True)
def isolate_test_environment(monkeypatch):
    """Provide safe environment settings for automated tests."""

    monkeypatch.setenv(
        "GOOGLE_CLOUD_PROJECT",
        "test-project"
    )

    monkeypatch.setenv(
        "GCS_BUCKET_NAME",
        "test-bucket"
    )

    monkeypatch.setenv(
        "GCP_REGION",
        "us-central1"
    )

    monkeypatch.setenv(
        "APP_ENV",
        "dev"
    )

    monkeypatch.setenv(
        "LOCAL_DATA_DIR",
        "data/raw"
    )

    monkeypatch.setenv(
        "EXISTING_DATA_DIR",
        ""
    )

    monkeypatch.setenv(
        "LOG_LEVEL",
        "INFO"
    )