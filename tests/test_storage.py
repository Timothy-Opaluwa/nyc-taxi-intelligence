"""Automated tests for integrity-verified cloud storage."""

import json

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from google.api_core.exceptions import (
    NotFound,
    PreconditionFailed
)

from ingestion.checksums import (
    calculate_file_checksums
)

from ingestion.storage import (
    CloudStorage,
    StorageConflictError
)


@pytest.fixture
def cloud(monkeypatch):

    config = SimpleNamespace(
        project_id="test-project",
        bucket_name="test-bucket",
        region="us-central1"
    )

    client = MagicMock()
    bucket = MagicMock()
    blob = MagicMock()

    client.bucket.return_value = bucket
    bucket.blob.return_value = blob
    bucket.name = "test-bucket"

    monkeypatch.setattr(
        "ingestion.storage.storage.Client",
        lambda **kwargs: client
    )

    return CloudStorage(config), bucket, blob


@pytest.fixture
def local_file(tmp_path):

    path = tmp_path / "test.parquet"

    path.write_bytes(b"sample test data")

    checksums = calculate_file_checksums(path)

    return path, checksums


def remote_metadata(checksums):

    return {
        "object_name": "bronze/test.parquet",
        "size_bytes": checksums.size_bytes,
        "generation": 123456789,
        "crc32c": checksums.crc32c,
        "metadata": {
            "sha256": checksums.sha256
        },
        "content_type": "application/octet-stream"
    }


def test_bucket_verification(cloud):

    service, bucket, blob = cloud

    bucket.location = "US-CENTRAL1"
    bucket.storage_class = "STANDARD"

    bucket.iam_configuration \
        .uniform_bucket_level_access_enabled = True

    bucket.iam_configuration \
        .public_access_prevention = "enforced"

    result = service.verify_bucket()

    assert result["location"] == "US-CENTRAL1"
    assert result["uniform_bucket_access"] is True
    assert result["public_access_prevention"] == "enforced"


def test_bucket_region_mismatch(cloud):

    service, bucket, blob = cloud

    bucket.location = "EUROPE-WEST1"

    with pytest.raises(
        ValueError,
        match="location mismatch"
    ):

        service.verify_bucket()


def test_uniform_access_required(cloud):

    service, bucket, blob = cloud

    bucket.location = "US-CENTRAL1"

    bucket.iam_configuration \
        .uniform_bucket_level_access_enabled = False

    with pytest.raises(
        ValueError,
        match="Uniform bucket-level access"
    ):

        service.verify_bucket()


def test_public_access_prevention_required(cloud):

    service, bucket, blob = cloud

    bucket.location = "US-CENTRAL1"

    bucket.iam_configuration \
        .uniform_bucket_level_access_enabled = True

    bucket.iam_configuration \
        .public_access_prevention = "inherited"

    with pytest.raises(
        ValueError,
        match="Public access prevention"
    ):

        service.verify_bucket()


def test_missing_local_file(cloud, tmp_path):

    service, bucket, blob = cloud

    with pytest.raises(FileNotFoundError):

        service.upload_file(
            tmp_path / "missing.parquet",
            "bronze/missing.parquet",
            "test"
        )

    blob.upload_from_filename.assert_not_called()


def test_successful_upload(cloud, local_file):

    service, bucket, blob = cloud
    path, checksums = local_file

    service.get_object = MagicMock(
        side_effect=[
            None,
            remote_metadata(checksums)
        ]
    )

    result = service.upload_file(
        path,
        "bronze/test.parquet",
        checksums.sha256
    )

    assert result.status == "uploaded"
    assert result.sha256 == checksums.sha256
    assert result.crc32c == checksums.crc32c
    assert result.size_bytes == checksums.size_bytes
    assert result.generation == 123456789

    blob.upload_from_filename.assert_called_once()


def test_conditional_upload(cloud, local_file):

    service, bucket, blob = cloud
    path, checksums = local_file

    service.get_object = MagicMock(
        side_effect=[
            None,
            remote_metadata(checksums)
        ]
    )

    service.upload_file(
        path,
        "bronze/test.parquet",
        checksums.sha256
    )

    arguments = (
        blob.upload_from_filename.call_args.kwargs
    )

    assert arguments["if_generation_match"] == 0
    assert arguments["checksum"] == "crc32c"

    assert arguments["crc32c_checksum_value"] == (
        checksums.crc32c
    )


def test_existing_object_reuse(cloud, local_file):

    service, bucket, blob = cloud
    path, checksums = local_file

    service.get_object = MagicMock(
        return_value=remote_metadata(checksums)
    )

    result = service.upload_file(
        path,
        "bronze/test.parquet",
        checksums.sha256
    )

    assert result.status == "already_exists"

    blob.upload_from_filename.assert_not_called()


def test_concurrent_object_creation(
    cloud,
    local_file
):

    service, bucket, blob = cloud
    path, checksums = local_file

    service.get_object = MagicMock(
        side_effect=[
            None,
            remote_metadata(checksums)
        ]
    )

    blob.upload_from_filename.side_effect = (
        PreconditionFailed("Object already exists")
    )

    result = service.upload_file(
        path,
        "bronze/test.parquet",
        checksums.sha256
    )

    assert result.status == "already_exists"


@pytest.mark.parametrize(
    "field,value,message",
    [
        ("size_bytes", 99999, "size mismatch"),
        ("crc32c", "incorrect", "CRC32C checksum mismatch"),
        ("crc32c", None, "Missing CRC32C checksum")
    ]
)
def test_existing_object_conflicts(
    cloud,
    local_file,
    field,
    value,
    message
):

    service, bucket, blob = cloud
    path, checksums = local_file

    remote = remote_metadata(checksums)

    remote[field] = value

    service.get_object = MagicMock(
        return_value=remote
    )

    with pytest.raises(
        StorageConflictError,
        match=message
    ):

        service.upload_file(
            path,
            "bronze/test.parquet",
            checksums.sha256
        )

    blob.upload_from_filename.assert_not_called()


def test_existing_object_sha256_conflict(
    cloud,
    local_file
):

    service, bucket, blob = cloud
    path, checksums = local_file

    remote = remote_metadata(checksums)

    remote["metadata"]["sha256"] = "incorrect"

    service.get_object = MagicMock(
        return_value=remote
    )

    with pytest.raises(
        StorageConflictError,
        match="SHA-256 metadata mismatch"
    ):

        service.upload_file(
            path,
            "bronze/test.parquet",
            checksums.sha256
        )


def test_local_file_changed_after_validation(
    cloud,
    local_file
):

    service, bucket, blob = cloud
    path, checksums = local_file

    path.write_bytes(b"modified source data")

    service.get_object = MagicMock()

    with pytest.raises(
        StorageConflictError,
        match="Local SHA-256 mismatch"
    ):

        service.upload_file(
            path,
            "bronze/test.parquet",
            checksums.sha256
        )

    service.get_object.assert_not_called()
    blob.upload_from_filename.assert_not_called()


def test_missing_remote_object_after_upload(
    cloud,
    local_file
):

    service, bucket, blob = cloud
    path, checksums = local_file

    service.get_object = MagicMock(
        side_effect=[None, None]
    )

    with pytest.raises(
        StorageConflictError,
        match="Object missing after upload"
    ):

        service.upload_file(
            path,
            "bronze/test.parquet",
            checksums.sha256
        )


def test_get_missing_object(cloud):

    service, bucket, blob = cloud

    bucket.get_blob.return_value = None

    assert service.get_object(
        "bronze/missing.parquet"
    ) is None


def test_read_json(cloud):

    service, bucket, blob = cloud

    payload = {
        "status": "success",
        "row_count": 100
    }

    blob.download_as_bytes.return_value = (
        json.dumps(payload).encode("utf-8")
    )

    assert service.read_json(
        "metadata/test.json"
    ) == payload


def test_read_missing_json(cloud):

    service, bucket, blob = cloud

    blob.download_as_bytes.side_effect = (
        NotFound("Manifest missing")
    )

    assert service.read_json(
        "metadata/missing.json"
    ) is None


def test_invalid_json_structure(cloud):

    service, bucket, blob = cloud

    blob.download_as_bytes.return_value = b"[1, 2, 3]"

    with pytest.raises(
        ValueError,
        match="Expected a JSON object"
    ):

        service.read_json(
            "metadata/invalid.json"
        )


def test_create_json(cloud):

    service, bucket, blob = cloud

    result = service.create_json(
        "metadata/test.json",
        {"status": "success"}
    )

    assert result is True

    arguments = (
        blob.upload_from_string.call_args.kwargs
    )

    assert arguments["if_generation_match"] == 0
    assert arguments["checksum"] == "crc32c"
    assert arguments["content_type"] == "application/json"


def test_existing_json_not_overwritten(cloud):

    service, bucket, blob = cloud

    blob.upload_from_string.side_effect = (
        PreconditionFailed("Manifest already exists")
    )

    assert service.create_json(
        "metadata/test.json",
        {"status": "success"}
    ) is False


def test_checksum_known_reference(tmp_path):

    path = tmp_path / "reference.bin"

    path.write_bytes(b"123456789")

    result = calculate_file_checksums(
        path,
        chunk_size=3
    )

    assert result.size_bytes == 9
    assert result.crc32c == "4waSgw=="

    assert result.sha256 == (
        "15e2b0d3c33891ebb0f1ef609ec419420"
        "c20e320ce94c65fbc8c3312448eb225"
    )