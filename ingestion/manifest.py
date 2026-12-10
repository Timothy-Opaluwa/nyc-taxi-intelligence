"""Persistent monthly ingestion manifests."""

import logging

from datetime import datetime, timezone
from typing import Any

from ingestion.config import (
    PipelineConfig,
    load_config
)
from ingestion.discovery import (
    SourceFile,
    discover_files
)
from ingestion.downloader import DownloadResult
from ingestion.validator import ValidationResult
from ingestion.storage import (
    CloudStorage,
    UploadResult
)


logger = logging.getLogger(__name__)


class ManifestConflictError(Exception):
    """Raised when manifest metadata is inconsistent."""


class ManifestManager:

    def __init__(
        self,
        config: PipelineConfig,
        cloud: CloudStorage
    ):

        self.config = config
        self.cloud = cloud

    def get_manifest(
        self,
        source: SourceFile
    ) -> dict[str, Any] | None:
        """Retrieve an existing monthly manifest."""

        return self.cloud.read_json(
            source.manifest_name
        )

    def is_ingested(
        self,
        source: SourceFile
    ) -> bool:
        """Verify whether a source is already ingested."""

        manifest = self.get_manifest(source)

        if manifest is None:

            return False

        expected_fields = {
            "manifest_version": 1,
            "status": "success",
            "period": source.period,
            "filename": source.filename,
            "source_url": source.source_url,
            "object_name": source.object_name,
            "bucket": self.config.bucket_name
        }

        for key, expected in expected_fields.items():

            if manifest.get(key) != expected:

                raise ManifestConflictError(
                    f"Manifest mismatch for {key}: "
                    f"{source.period}"
                )

        remote = self.cloud.get_object(
            source.object_name
        )

        if remote is None:

            raise ManifestConflictError(
                f"Manifest exists but bronze object "
                f"is missing: {source.period}"
            )

        comparisons = {
            "size_bytes": remote["size_bytes"],
            "generation": remote["generation"],
            "sha256": remote["metadata"].get("sha256"),
            "crc32c": remote["crc32c"]
        }

        for key, actual in comparisons.items():

            if (
                actual is None
                or manifest.get(key) != actual
            ):

                raise ManifestConflictError(
                    f"Cloud object mismatch for {key}: "
                    f"{source.period}"
                )

        row_count = manifest.get("row_count")

        if type(row_count) is not int or row_count <= 0:

            raise ManifestConflictError(
                f"Invalid manifest row count: "
                f"{source.period}"
            )

        logger.info(
            "Verified existing ingestion: %s",
            source.period
        )

        return True

    def build_manifest(
        self,
        source: SourceFile,
        download: DownloadResult,
        validation: ValidationResult,
        upload: UploadResult,
        run_id: str
    ) -> dict[str, Any]:
        """Build a successful ingestion manifest."""

        if (
            download.filename != source.filename
            or validation.filename != source.filename
            or upload.object_name != source.object_name
            or upload.sha256 != validation.sha256
            or download.size_bytes != validation.size_bytes
            or upload.size_bytes != validation.size_bytes
        ):

            raise ManifestConflictError(
                "Inconsistent ingestion results."
            )

        return {
            "manifest_version": 1,
            "pipeline_version": (
                self.config.settings["pipeline_version"]
            ),
            "run_id": run_id,
            "status": "success",
            "environment": self.config.environment,
            "period": source.period,
            "taxi_type": source.taxi_type,
            "filename": source.filename,
            "source_url": source.source_url,
            "source_retrieval": download.source,
            "bucket": self.config.bucket_name,
            "object_name": source.object_name,
            "object_uri": upload.uri,
            "generation": upload.generation,
            "size_bytes": validation.size_bytes,
            "sha256": validation.sha256,
            "crc32c": upload.crc32c,
            "row_count": validation.row_count,
            "column_count": validation.column_count,
            "row_group_count": (
                validation.row_group_count
            ),
            "schema": validation.schema,
            "upload_status": upload.status,
            "durations_seconds": {
                "download": download.duration_seconds,
                "validation": validation.duration_seconds,
                "upload": upload.duration_seconds
            },
            "ingested_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

    def save_manifest(
        self,
        source: SourceFile,
        payload: dict[str, Any]
    ) -> str:
        """Create a manifest without overwriting history."""

        created = self.cloud.create_json(
            source.manifest_name,
            payload
        )

        if created:

            if not self.is_ingested(source):

                raise ManifestConflictError(
                    "Manifest verification failed."
                )

            logger.info(
                "Manifest created: %s",
                source.manifest_name
            )

            return "created"

        existing = self.get_manifest(source)

        if existing is None:

            raise ManifestConflictError(
                "Existing manifest could not be retrieved."
            )

        immutable_fields = [
            "manifest_version",
            "period",
            "filename",
            "source_url",
            "bucket",
            "object_name",
            "generation",
            "size_bytes",
            "sha256",
            "crc32c",
            "row_count",
            "column_count",
            "row_group_count",
            "schema"
        ]

        for key in immutable_fields:

            if existing.get(key) != payload.get(key):

                raise ManifestConflictError(
                    f"Conflicting manifest field: {key}"
                )

        if not self.is_ingested(source):

            raise ManifestConflictError(
                "Existing manifest verification failed."
            )

        return "already_exists"


if __name__ == "__main__":

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | %(message)s"
        )
    )

    config = load_config()

    cloud = CloudStorage(config)

    manager = ManifestManager(
        config,
        cloud
    )

    source_settings = config.settings["source"]
    storage_settings = config.settings["storage"]

    files = discover_files(
        start_year=source_settings["start_year"],
        start_month=source_settings["start_month"],
        end_year=source_settings["end_year"],
        end_month=source_settings["end_month"],
        base_url=source_settings["base_url"],
        taxi_type=source_settings["taxi_type"],
        bronze_prefix=storage_settings["bronze_prefix"],
        metadata_prefix=storage_settings["metadata_prefix"]
    )

    print("=" * 65)
    print("NYC TAXI INTELLIGENCE - INGESTION MANIFESTS")
    print("=" * 65)

    ingested = 0

    for source in files:

        if manager.is_ingested(source):

            status = "INGESTED"
            ingested += 1

        else:

            status = "PENDING"

        print(f"{source.period} | {status}")

    print("-" * 65)

    print(f"Expected files: {len(files)}")
    print(f"Successfully ingested: {ingested}")
    print(f"Pending: {len(files) - ingested}")

    print("=" * 65)
    print("MANIFEST INSPECTION: PASSED")
    print("=" * 65)