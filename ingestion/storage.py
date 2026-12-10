"""Safe and integrity-verified Google Cloud Storage operations."""

import json
import logging
import time

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from google.cloud import storage

from google.cloud.storage.retry import (
    DEFAULT_RETRY_IF_GENERATION_SPECIFIED
)

from google.api_core.exceptions import (
    NotFound,
    PreconditionFailed
)

from ingestion.config import (
    PipelineConfig,
    load_config
)

from ingestion.checksums import (
    FileChecksums,
    calculate_file_checksums
)


logger = logging.getLogger(__name__)


class StorageConflictError(Exception):
    """Raised when cloud data conflicts with expected data."""


@dataclass(frozen=True)
class UploadResult:
    """Result of a verified cloud storage operation."""

    object_name: str
    uri: str
    size_bytes: int
    generation: int
    sha256: str
    crc32c: str | None
    status: str
    duration_seconds: float


class CloudStorage:
    """Manage safe Google Cloud Storage operations."""

    def __init__(self, config: PipelineConfig):

        self.config = config

        self.client = storage.Client(
            project=config.project_id
        )

        self.bucket = self.client.bucket(
            config.bucket_name
        )

    def verify_bucket(self) -> dict[str, Any]:
        """Verify bucket location and security settings."""

        self.bucket.reload(timeout=60)

        location = self.bucket.location

        if location.lower() != self.config.region.lower():

            raise ValueError(
                f"Bucket location mismatch: "
                f"expected {self.config.region}, "
                f"found {location}"
            )

        iam = self.bucket.iam_configuration

        if not iam.uniform_bucket_level_access_enabled:

            raise ValueError(
                "Uniform bucket-level access must be enabled"
            )

        if iam.public_access_prevention != "enforced":

            raise ValueError(
                "Public access prevention must be enforced"
            )

        return {
            "bucket": self.bucket.name,
            "location": location,
            "storage_class": self.bucket.storage_class,
            "uniform_bucket_access":
                iam.uniform_bucket_level_access_enabled,
            "public_access_prevention":
                iam.public_access_prevention
        }

    def get_object(
        self,
        object_name: str
    ) -> dict[str, Any] | None:
        """Retrieve cloud object metadata."""

        blob = self.bucket.get_blob(
            object_name,
            timeout=60
        )

        if blob is None:

            return None

        return {
            "object_name": object_name,
            "size_bytes": int(blob.size),
            "generation": int(blob.generation),
            "crc32c": blob.crc32c,
            "metadata": blob.metadata or {},
            "content_type": blob.content_type
        }

    def verify_object_integrity(
        self,
        remote: dict[str, Any],
        checksums: FileChecksums,
        object_name: str
    ) -> None:
        """Compare local content with cloud object metadata."""

        if remote["size_bytes"] != checksums.size_bytes:

            raise StorageConflictError(
                f"Object size mismatch: {object_name}"
            )

        remote_sha256 = remote["metadata"].get(
            "sha256"
        )

        if remote_sha256 != checksums.sha256:

            raise StorageConflictError(
                f"SHA-256 metadata mismatch: {object_name}"
            )

        remote_crc32c = remote.get("crc32c")

        if not remote_crc32c:

            raise StorageConflictError(
                f"Missing CRC32C checksum: {object_name}"
            )

        if remote_crc32c != checksums.crc32c:

            raise StorageConflictError(
                f"CRC32C checksum mismatch: {object_name}"
            )

    def upload_file(
        self,
        path: Path,
        object_name: str,
        sha256: str,
        metadata: dict[str, str] | None = None
    ) -> UploadResult:
        """Upload or safely reuse an integrity-verified object."""

        started = time.perf_counter()

        path = Path(path)

        if not path.is_file():

            raise FileNotFoundError(
                f"Local file not found: {path}"
            )

        checksums = calculate_file_checksums(path)

        if checksums.sha256 != sha256:

            raise StorageConflictError(
                f"Local SHA-256 mismatch: {path.name}. "
                "File content changed after validation."
            )

        remote = self.get_object(object_name)

        if remote is not None:

            self.verify_object_integrity(
                remote,
                checksums,
                object_name
            )

            status = "already_exists"

            logger.info(
                "Reusing verified cloud object: %s",
                object_name
            )

        else:

            blob = self.bucket.blob(object_name)

            blob.metadata = {
                **(metadata or {}),
                "sha256": checksums.sha256
            }

            try:

                blob.upload_from_filename(
                    str(path),
                    content_type="application/octet-stream",
                    checksum="crc32c",
                    crc32c_checksum_value=checksums.crc32c,
                    if_generation_match=0,
                    retry=DEFAULT_RETRY_IF_GENERATION_SPECIFIED,
                    timeout=120
                )

                status = "uploaded"

            except PreconditionFailed:

                # Another execution may have created
                # the object after our existence check.

                status = "already_exists"

                logger.info(
                    "Concurrent object creation detected: %s",
                    object_name
                )

            remote = self.get_object(object_name)

            if remote is None:

                raise StorageConflictError(
                    f"Object missing after upload: {object_name}"
                )

            self.verify_object_integrity(
                remote,
                checksums,
                object_name
            )

        logger.info(
            "Cloud object status: %s | %s",
            status,
            object_name
        )

        return UploadResult(
            object_name=object_name,
            uri=(
                f"gs://{self.config.bucket_name}/"
                f"{object_name}"
            ),
            size_bytes=remote["size_bytes"],
            generation=remote["generation"],
            sha256=checksums.sha256,
            crc32c=remote["crc32c"],
            status=status,
            duration_seconds=round(
                time.perf_counter() - started,
                3
            )
        )

    def read_json(
        self,
        object_name: str
    ) -> dict[str, Any] | None:
        """Read a JSON object from cloud storage."""

        blob = self.bucket.blob(object_name)

        try:

            content = blob.download_as_bytes(
                timeout=60,
                checksum="crc32c"
            )

        except NotFound:

            return None

        payload = json.loads(
            content.decode("utf-8")
        )

        if not isinstance(payload, dict):

            raise ValueError(
                f"Expected a JSON object: {object_name}"
            )

        return payload

    def create_json(
        self,
        object_name: str,
        payload: dict[str, Any]
    ) -> bool:
        """Create an immutable JSON object."""

        blob = self.bucket.blob(object_name)

        content = json.dumps(
            payload,
            indent=2,
            sort_keys=True,
            allow_nan=False
        ).encode("utf-8")

        try:

            blob.upload_from_string(
                content,
                content_type="application/json",
                checksum="crc32c",
                if_generation_match=0,
                retry=DEFAULT_RETRY_IF_GENERATION_SPECIFIED,
                timeout=60
            )

            return True

        except PreconditionFailed:

            return False


def main():
    """Verify cloud storage connectivity and security."""

    config = load_config()

    cloud = CloudStorage(config)

    result = cloud.verify_bucket()

    print("=" * 65)
    print("GOOGLE CLOUD STORAGE VERIFICATION")
    print("=" * 65)

    for key, value in result.items():

        print(f"{key}: {value}")

    print("-" * 65)
    print("CLOUD STORAGE CONNECTION: PASSED")
    print("=" * 65)


if __name__ == "__main__":
    main()