"""Automated tests for ingestion pipeline coordination."""

import argparse
import json

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ingestion.discovery import discover_files
from ingestion.pipeline import (
    parse_period,
    run_pipeline
)


@pytest.fixture
def pipeline_environment(tmp_path, monkeypatch):
    """Prepare an isolated pipeline with mocked dependencies."""

    config = SimpleNamespace(
        project_root=tmp_path,
        project_id="test-project",
        bucket_name="test-bucket",
        region="us-central1",
        environment="dev",
        log_level="INFO",
        local_data_dir=tmp_path / "data",
        existing_data_dir=None,
        settings={
            "pipeline_version": "1.0.0",
            "source": {
                "base_url": "https://example.com/data",
                "taxi_type": "yellow",
                "start_year": 2024,
                "start_month": 1,
                "end_year": 2024,
                "end_month": 12
            },
            "storage": {
                "bronze_prefix": "bronze",
                "metadata_prefix": "metadata"
            }
        }
    )

    cloud = MagicMock()
    manager = MagicMock()

    manager.is_ingested.return_value = False
    manager.save_manifest.return_value = "created"

    def fake_download(source, config):

        return SimpleNamespace(
            path=tmp_path / source.filename,
            filename=source.filename,
            source="existing_local",
            size_bytes=50000,
            duration_seconds=0.1
        )

    def fake_validation(path, config):

        return SimpleNamespace(
            filename=path.name,
            row_count=1000,
            column_count=19,
            row_group_count=1,
            size_bytes=50000,
            sha256="test-sha256",
            schema={"VendorID": "int32"},
            duration_seconds=0.2
        )

    def fake_upload(
        path,
        object_name,
        sha256,
        metadata=None
    ):

        return SimpleNamespace(
            object_name=object_name,
            uri=f"gs://test-bucket/{object_name}",
            size_bytes=50000,
            generation=123456789,
            sha256=sha256,
            crc32c="test-crc32c",
            status="uploaded",
            duration_seconds=0.3
        )

    download = MagicMock(side_effect=fake_download)

    validate = MagicMock(side_effect=fake_validation)

    cloud.upload_file.side_effect = fake_upload

    monkeypatch.setattr(
        "ingestion.pipeline.load_config",
        lambda: config
    )

    monkeypatch.setattr(
        "ingestion.pipeline.CloudStorage",
        lambda config: cloud
    )

    monkeypatch.setattr(
        "ingestion.pipeline.ManifestManager",
        lambda config, cloud: manager
    )

    monkeypatch.setattr(
        "ingestion.pipeline.download_file",
        download
    )

    monkeypatch.setattr(
        "ingestion.pipeline.validate_file",
        validate
    )

    return SimpleNamespace(
        config=config,
        cloud=cloud,
        manager=manager,
        download=download,
        validate=validate
    )


@pytest.mark.parametrize(
    "value,expected",
    [
        ("2024-01", (2024, 1)),
        ("2024-12", (2024, 12)),
        ("2025-06", (2025, 6))
    ]
)
def test_valid_period(value, expected):

    assert parse_period(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "2024-00",
        "2024-13",
        "2024",
        "2024/01",
        "2024-1",
        "invalid",
        "0000-01"
    ]
)
def test_invalid_period(value):

    with pytest.raises(argparse.ArgumentTypeError):

        parse_period(value)


def test_successful_ingestion(pipeline_environment):

    env = pipeline_environment

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "success"
    assert report["expected_files"] == 1
    assert report["uploaded_files"] == 1
    assert report["failed_files"] == 0
    assert report["newly_ingested_rows"] == 1000
    assert report["uploaded_bytes"] == 50000

    env.cloud.verify_bucket.assert_called_once()
    env.download.assert_called_once()
    env.validate.assert_called_once()
    env.cloud.upload_file.assert_called_once()
    env.manager.save_manifest.assert_called_once()


def test_multiple_month_ingestion(
    pipeline_environment
):

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 3)
    )

    assert report["status"] == "success"
    assert report["expected_files"] == 3
    assert report["uploaded_files"] == 3
    assert report["newly_ingested_rows"] == 3000
    assert report["uploaded_bytes"] == 150000


def test_skip_existing_file(pipeline_environment):

    env = pipeline_environment

    env.manager.is_ingested.return_value = True

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "success"
    assert report["skipped_files"] == 1
    assert report["uploaded_files"] == 0
    assert report["newly_ingested_rows"] == 0

    env.download.assert_not_called()
    env.validate.assert_not_called()
    env.cloud.upload_file.assert_not_called()
    env.manager.save_manifest.assert_not_called()


def test_incremental_ingestion(
    pipeline_environment
):

    env = pipeline_environment

    env.manager.is_ingested.side_effect = [
        True,
        False
    ]

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 2)
    )

    assert report["status"] == "success"
    assert report["expected_files"] == 2
    assert report["skipped_files"] == 1
    assert report["uploaded_files"] == 1
    assert report["newly_ingested_rows"] == 1000

    env.download.assert_called_once()
    env.cloud.upload_file.assert_called_once()


def test_dry_run(pipeline_environment):

    env = pipeline_environment

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 3),
        dry_run=True
    )

    assert report["status"] == "success"
    assert report["dry_run"] is True
    assert report["planned_files"] == 3
    assert report["uploaded_files"] == 0
    assert report["uploaded_bytes"] == 0

    env.download.assert_not_called()
    env.validate.assert_not_called()
    env.cloud.upload_file.assert_not_called()
    env.manager.save_manifest.assert_not_called()


def test_dry_run_with_existing_file(
    pipeline_environment
):

    env = pipeline_environment

    env.manager.is_ingested.side_effect = [
        True,
        False
    ]

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 2),
        dry_run=True
    )

    assert report["skipped_files"] == 1
    assert report["planned_files"] == 1
    assert report["uploaded_files"] == 0

    env.download.assert_not_called()
    env.cloud.upload_file.assert_not_called()


def test_recover_existing_cloud_object(
    pipeline_environment
):

    env = pipeline_environment

    original_upload = env.cloud.upload_file.side_effect

    def recovered_upload(*args, **kwargs):

        result = original_upload(*args, **kwargs)
        result.status = "already_exists"

        return result

    env.cloud.upload_file.side_effect = (
        recovered_upload
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "success"
    assert report["recovered_files"] == 1
    assert report["uploaded_files"] == 0
    assert report["uploaded_bytes"] == 0
    assert report["newly_ingested_rows"] == 1000

    env.manager.save_manifest.assert_called_once()


def test_existing_manifest_created_by_another_run(
    pipeline_environment
):

    env = pipeline_environment

    env.manager.save_manifest.return_value = (
        "already_exists"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "success"
    assert report["skipped_files"] == 1
    assert report["newly_ingested_rows"] == 0


def test_download_failure(pipeline_environment):

    env = pipeline_environment

    env.download.side_effect = RuntimeError(
        "Download failed"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1
    assert report["uploaded_files"] == 0

    env.validate.assert_not_called()
    env.cloud.upload_file.assert_not_called()
    env.manager.save_manifest.assert_not_called()


def test_validation_failure(pipeline_environment):

    env = pipeline_environment

    env.validate.side_effect = ValueError(
        "Invalid source schema"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1

    env.cloud.upload_file.assert_not_called()
    env.manager.save_manifest.assert_not_called()


def test_upload_failure(pipeline_environment):

    env = pipeline_environment

    env.cloud.upload_file.side_effect = RuntimeError(
        "Cloud upload failed"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1

    env.manager.save_manifest.assert_not_called()


def test_manifest_failure(pipeline_environment):

    env = pipeline_environment

    env.manager.save_manifest.side_effect = (
        RuntimeError("Manifest creation failed")
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1
    assert report["newly_ingested_rows"] == 0

    env.cloud.upload_file.assert_called_once()


def test_fail_fast(pipeline_environment):

    env = pipeline_environment

    env.download.side_effect = RuntimeError(
        "Download failed"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 3),
        fail_fast=True
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1
    assert report["unprocessed_files"] == 2

    env.download.assert_called_once()


def test_continue_after_failure(
    pipeline_environment
):

    env = pipeline_environment

    original_download = env.download.side_effect

    def selective_failure(source, config):

        if source.period == "2024-01":

            raise RuntimeError(
                "January download failed"
            )

        return original_download(source, config)

    env.download.side_effect = selective_failure

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 3),
        fail_fast=False
    )

    assert report["status"] == "failed"
    assert report["failed_files"] == 1
    assert report["uploaded_files"] == 2
    assert report["unprocessed_files"] == 0
    assert report["newly_ingested_rows"] == 2000


def test_execution_report_created(
    pipeline_environment
):

    env = pipeline_environment

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    report_path = (
        env.config.project_root
        / "reports"
        / f"ingestion_{report['run_id']}.json"
    )

    assert report_path.exists()

    saved_report = json.loads(
        report_path.read_text(encoding="utf-8")
    )

    assert saved_report["run_id"] == report["run_id"]
    assert saved_report["status"] == "success"
    assert saved_report["uploaded_files"] == 1


def test_failure_report_contains_error(
    pipeline_environment
):

    env = pipeline_environment

    env.download.side_effect = RuntimeError(
        "Simulated network failure"
    )

    report = run_pipeline(
        start=(2024, 1),
        end=(2024, 1)
    )

    failed_file = report["files"][0]

    assert failed_file["status"] == "failed"
    assert failed_file["error_type"] == "RuntimeError"

    assert "Simulated network failure" in (
        failed_file["error_message"]
    )


def test_unique_execution_ids(
    pipeline_environment
):

    first = run_pipeline(
        start=(2024, 1),
        end=(2024, 1),
        dry_run=True
    )

    second = run_pipeline(
        start=(2024, 1),
        end=(2024, 1),
        dry_run=True
    )

    assert first["run_id"] != second["run_id"]