"""Simulate an interrupted ingestion before manifest creation."""

import logging

from ingestion.config import load_config
from ingestion.discovery import discover_files
from ingestion.downloader import download_file
from ingestion.validator import validate_file
from ingestion.storage import CloudStorage
from ingestion.manifest import ManifestManager


def main():
    """Create a verified bronze object without a manifest."""

    config = load_config()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    if config.environment != "dev":
        raise RuntimeError(
            "Recovery simulation is permitted only "
            "in the development environment."
        )

    source = discover_files(
        start_year=2024,
        start_month=3,
        end_year=2024,
        end_month=3,
        base_url=config.settings["source"]["base_url"],
        taxi_type=config.settings["source"]["taxi_type"],
        bronze_prefix=config.settings["storage"]["bronze_prefix"],
        metadata_prefix=config.settings["storage"]["metadata_prefix"]
    )[0]

    cloud = CloudStorage(config)

    cloud.verify_bucket()

    manager = ManifestManager(config, cloud)

    print("=" * 70)
    print("CONTROLLED PARTIAL INGESTION SIMULATION")
    print("=" * 70)

    print(f"Environment: {config.environment}")
    print(f"Bucket: {config.bucket_name}")
    print(f"Period: {source.period}")
    print(f"Filename: {source.filename}")

    # Ensure we do not interfere with completed ingestion.

    if manager.get_manifest(source) is not None:

        raise RuntimeError(
            "Manifest already exists. "
            "Simulation aborted to protect existing data."
        )

    if cloud.get_object(source.object_name) is not None:

        raise RuntimeError(
            "Cloud object already exists. "
            "Simulation aborted."
        )

    print("\nPrecondition checks: PASSED")

    # Download or reuse the original source file.

    download = download_file(source, config)

    # Validate actual Parquet content.

    validation = validate_file(
        download.path,
        config
    )

    # Upload using enhanced integrity verification.

    upload = cloud.upload_file(
        path=download.path,
        object_name=source.object_name,
        sha256=validation.sha256,
        metadata={
            "source_period": source.period,
            "source_filename": source.filename,
            "source_url": source.source_url,
            "source_retrieval": download.source,
            "row_count": str(validation.row_count),
            "pipeline_version": config.settings[
                "pipeline_version"
            ]
        }
    )

    if upload.status != "uploaded":

        raise RuntimeError(
            "Expected a newly uploaded cloud object."
        )

    # Deliberately omit manifest creation.

    remote = cloud.get_object(
        source.object_name
    )

    manifest = manager.get_manifest(source)

    if remote is None:

        raise RuntimeError(
            "Expected cloud object is missing."
        )

    if manifest is not None:

        raise RuntimeError(
            "Unexpected manifest detected."
        )

    if remote["generation"] != upload.generation:

        raise RuntimeError(
            "Cloud object generation changed."
        )

    print("\n" + "=" * 70)
    print("PARTIAL INGESTION SIMULATION RESULTS")
    print("=" * 70)

    print(f"Period: {source.period}")
    print(f"Rows: {validation.row_count:,}")
    print(f"Columns: {validation.column_count}")
    print(f"Size bytes: {validation.size_bytes:,}")
    print(f"SHA-256: {upload.sha256}")
    print(f"CRC32C: {upload.crc32c}")
    print(f"Generation: {upload.generation}")
    print(f"Cloud URI: {upload.uri}")

    print("-" * 70)

    print("Cloud object exists: YES")
    print("Cloud integrity verified: YES")
    print("Manifest exists: NO")
    print("Existing datasets deleted: NO")
    print("Recovery required: YES")

    print("-" * 70)
    print("PARTIAL INGESTION SIMULATION: SUCCESS")
    print("=" * 70)


if __name__ == "__main__":
    main()