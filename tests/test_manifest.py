"""Automated tests for persistent ingestion manifests."""

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ingestion.discovery import discover_files
from ingestion.manifest import (
    ManifestManager,
    ManifestConflictError
)


@pytest.fixture
def source():
    """Create an isolated monthly source definition."""

    return discover_files(
        start_year=2024,
        start_month=1,
        end_year=2024,
        end_month=1,
        base_url="https://example.com/trip-data",
        taxi_type="yellow",
        bronze_prefix="bronze",
        metadata_prefix="metadata"
    )[0]


@pytest.fixture
def manager():
    """Create a manifest manager with mocked storage."""

    config = SimpleNamespace(
        bucket_name="test-bucket",
        environment="test",
        settings={
            "pipeline_version": "1.0.0"
        }
    )

    cloud = MagicMock()

    return ManifestManager(config, cloud), cloud


@pytest.fixture
def manifest(source):
    """Create a valid ingestion manifest."""

    return {
        "manifest_version": 1,
        "pipeline_version": "1.0.0",
        "status": "success",
        "period": source.period,
        "filename": source.filename,
        "source_url": source.source_url,
        "bucket": "test-bucket",
        "object_name": source.object_name,
        "generation": 123456789,
        "size_bytes": 50000,
        "sha256": "test-sha256",
        "crc32c": "test-crc32c",
        "row_count": 1000,
        "column_count": 19,
        "row_group_count": 1,
        "schema": {
            "VendorID": "int32"
        }
    }


@pytest.fixture
def remote_object(manifest):
    """Create matching cloud object metadata."""

    return {
        "object_name": manifest["object_name"],
        "generation": manifest["generation"],
        "size_bytes": manifest["size_bytes"],
        "crc32c": manifest["crc32c"],
        "metadata": {
            "sha256": manifest["sha256"]
        }
    }


def test_missing_manifest(manager, source):

    service, cloud = manager

    cloud.read_json.return_value = None

    assert service.is_ingested(source) is False

    cloud.get_object.assert_not_called()


def test_valid_existing_manifest(
    manager,
    source,
    manifest,
    remote_object
):

    service, cloud = manager

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    assert service.is_ingested(source) is True


def test_missing_cloud_object(
    manager,
    source,
    manifest
):

    service, cloud = manager

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = None

    with pytest.raises(ManifestConflictError):

        service.is_ingested(source)


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("manifest_version", 2),
        ("period", "2024-02"),
        ("filename", "incorrect.parquet"),
        ("bucket", "incorrect-bucket"),
        ("object_name", "incorrect-object"),
        ("source_url", "https://incorrect.example")
    ]
)
def test_invalid_manifest_metadata(
    manager,
    source,
    manifest,
    remote_object,
    field,
    value
):

    service, cloud = manager

    manifest[field] = value

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    with pytest.raises(ManifestConflictError):

        service.is_ingested(source)


@pytest.mark.parametrize(
    "field,value",
    [
        ("size_bytes", 99999),
        ("generation", 999999999),
        ("crc32c", "incorrect-crc32c"),
        ("crc32c", None)
    ]
)
def test_remote_object_conflict(
    manager,
    source,
    manifest,
    remote_object,
    field,
    value
):

    service, cloud = manager

    remote_object[field] = value

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    with pytest.raises(ManifestConflictError):

        service.is_ingested(source)


def test_sha256_conflict(
    manager,
    source,
    manifest,
    remote_object
):

    service, cloud = manager

    remote_object["metadata"]["sha256"] = (
        "incorrect-sha256"
    )

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    with pytest.raises(ManifestConflictError):

        service.is_ingested(source)


@pytest.mark.parametrize(
    "row_count",
    [0, -1, None, "1000", True]
)
def test_invalid_row_count(
    manager,
    source,
    manifest,
    remote_object,
    row_count
):

    service, cloud = manager

    manifest["row_count"] = row_count

    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    with pytest.raises(ManifestConflictError):

        service.is_ingested(source)


def test_create_new_manifest(
    manager,
    source,
    manifest,
    remote_object
):

    service, cloud = manager

    cloud.create_json.return_value = True
    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    result = service.save_manifest(
        source,
        manifest
    )

    assert result == "created"

    cloud.create_json.assert_called_once_with(
        source.manifest_name,
        manifest
    )


def test_reuse_existing_manifest(
    manager,
    source,
    manifest,
    remote_object
):

    service, cloud = manager

    cloud.create_json.return_value = False
    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    result = service.save_manifest(
        source,
        deepcopy(manifest)
    )

    assert result == "already_exists"


def test_conflicting_existing_manifest(
    manager,
    source,
    manifest,
    remote_object
):

    service, cloud = manager

    cloud.create_json.return_value = False
    cloud.read_json.return_value = manifest
    cloud.get_object.return_value = remote_object

    new_manifest = deepcopy(manifest)

    new_manifest["row_count"] = 2000

    with pytest.raises(ManifestConflictError):

        service.save_manifest(
            source,
            new_manifest
        )


def test_manifest_creation_verification_failure(
    manager,
    source,
    manifest
):

    service, cloud = manager

    cloud.create_json.return_value = True
    cloud.read_json.return_value = None

    with pytest.raises(ManifestConflictError):

        service.save_manifest(
            source,
            manifest
        )


def test_existing_manifest_unavailable(
    manager,
    source,
    manifest
):

    service, cloud = manager

    cloud.create_json.return_value = False
    cloud.read_json.return_value = None

    with pytest.raises(ManifestConflictError):

        service.save_manifest(
            source,
            manifest
        )


@pytest.fixture
def ingestion_results(source):
    """Simulate successful ingestion stage results."""

    download = SimpleNamespace(
        filename=source.filename,
        source="existing_local",
        size_bytes=50000,
        duration_seconds=0.1
    )

    validation = SimpleNamespace(
        filename=source.filename,
        size_bytes=50000,
        sha256="test-sha256",
        row_count=1000,
        column_count=19,
        row_group_count=1,
        schema={"VendorID": "int32"},
        duration_seconds=0.2
    )

    upload = SimpleNamespace(
        object_name=source.object_name,
        uri=f"gs://test-bucket/{source.object_name}",
        generation=123456789,
        size_bytes=50000,
        sha256="test-sha256",
        crc32c="test-crc32c",
        status="uploaded",
        duration_seconds=0.3
    )

    return download, validation, upload


def test_build_manifest(
    manager,
    source,
    ingestion_results
):

    service, cloud = manager

    download, validation, upload = ingestion_results

    result = service.build_manifest(
        source=source,
        download=download,
        validation=validation,
        upload=upload,
        run_id="test-run"
    )

    assert result["status"] == "success"
    assert result["period"] == "2024-01"
    assert result["row_count"] == 1000
    assert result["size_bytes"] == 50000
    assert result["sha256"] == "test-sha256"
    assert result["generation"] == 123456789
    assert result["run_id"] == "test-run"
    assert result["source_retrieval"] == "existing_local"
    assert result["pipeline_version"] == "1.0.0"
    assert result["ingested_at"]


@pytest.mark.parametrize(
    "component,field,value",
    [
        (0, "filename", "incorrect.parquet"),
        (0, "size_bytes", 100),
        (1, "filename", "incorrect.parquet"),
        (2, "object_name", "incorrect-object"),
        (2, "sha256", "incorrect-sha256"),
        (2, "size_bytes", 100)
    ]
)
def test_build_manifest_inconsistent_results(
    manager,
    source,
    ingestion_results,
    component,
    field,
    value
):

    service, cloud = manager

    setattr(
        ingestion_results[component],
        field,
        value
    )

    download, validation, upload = ingestion_results

    with pytest.raises(ManifestConflictError):

        service.build_manifest(
            source=source,
            download=download,
            validation=validation,
            upload=upload,
            run_id="test-run"
        )