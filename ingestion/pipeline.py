"""Main NYC Taxi Intelligence ingestion pipeline."""

import argparse
import json
import logging
import time

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from ingestion.config import load_config
from ingestion.discovery import discover_files
from ingestion.downloader import download_file
from ingestion.validator import validate_file
from ingestion.storage import CloudStorage
from ingestion.manifest import ManifestManager


logger = logging.getLogger(__name__)


def parse_period(value: str) -> tuple[int, int]:
    """Convert YYYY-MM into year and month."""

    try:

        if len(value) != 7 or value[4] != "-":
            raise ValueError

        year, month = map(int, value.split("-"))

        if not 1 <= year <= 9999:
            raise ValueError

        if not 1 <= month <= 12:
            raise ValueError

        return year, month

    except ValueError as error:

        raise argparse.ArgumentTypeError(
            f"Invalid period: {value}. "
            "Expected YYYY-MM."
        ) from error


def parse_arguments():
    """Read command-line arguments."""

    parser = argparse.ArgumentParser(
        description="NYC Taxi Intelligence ingestion pipeline"
    )

    parser.add_argument(
        "--start",
        type=parse_period,
        required=True,
        help="Start period in YYYY-MM format"
    )

    parser.add_argument(
        "--end",
        type=parse_period,
        required=True,
        help="End period in YYYY-MM format"
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect ingestion state without uploading"
    )

    parser.add_argument(
        "--fail-fast",
        action="store_true",
        help="Stop after the first failed file"
    )

    return parser.parse_args()


def save_report(
    report: dict,
    project_root: Path
) -> Path:
    """Save a structured local execution report."""

    report_directory = project_root / "reports"

    report_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    report_path = report_directory / (
        f"ingestion_{report['run_id']}.json"
    )

    temporary_path = report_path.with_suffix(".tmp")

    try:

        with temporary_path.open(
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                report,
                file,
                indent=2,
                allow_nan=False
            )

        temporary_path.replace(report_path)

    finally:

        temporary_path.unlink(missing_ok=True)

    return report_path


def run_pipeline(
    start: tuple[int, int],
    end: tuple[int, int],
    dry_run: bool = False,
    fail_fast: bool = False
) -> dict:
    """Execute the monthly ingestion workflow."""

    start_time = time.perf_counter()

    started_at = datetime.now(timezone.utc)

    run_id = str(uuid4())

    config = load_config()

    logging.basicConfig(
        level=getattr(logging, config.log_level),
        format=(
            "%(asctime)s | "
            "%(levelname)s | %(message)s"
        )
    )

    source_settings = config.settings["source"]
    storage_settings = config.settings["storage"]

    files = discover_files(
        start_year=start[0],
        start_month=start[1],
        end_year=end[0],
        end_month=end[1],
        base_url=source_settings["base_url"],
        taxi_type=source_settings["taxi_type"],
        bronze_prefix=storage_settings["bronze_prefix"],
        metadata_prefix=storage_settings["metadata_prefix"]
    )

    cloud = CloudStorage(config)

    cloud.verify_bucket()

    manager = ManifestManager(
        config,
        cloud
    )

    report = {
        "run_id": run_id,
        "pipeline_version": (
            config.settings["pipeline_version"]
        ),
        "environment": config.environment,
        "project_id": config.project_id,
        "bucket": config.bucket_name,
        "started_at": started_at.isoformat(),
        "dry_run": dry_run,
        "expected_files": len(files),
        "uploaded_files": 0,
        "recovered_files": 0,
        "skipped_files": 0,
        "planned_files": 0,
        "failed_files": 0,
        "unprocessed_files": 0,
        "newly_ingested_rows": 0,
        "uploaded_bytes": 0,
        "files": []
    }

    logger.info(
        "Starting ingestion run: %s",
        run_id
    )

    logger.info(
        "Requested files: %s",
        len(files)
    )

    for source in files:

        file_start = time.perf_counter()

        file_report = {
            "period": source.period,
            "filename": source.filename,
            "object_name": source.object_name,
            "manifest_name": source.manifest_name
        }

        try:

            logger.info(
                "Processing period: %s",
                source.period
            )

            # Check persistent ingestion state.

            if manager.is_ingested(source):

                report["skipped_files"] += 1

                file_report["status"] = "skipped"

                logger.info(
                    "Already ingested: %s",
                    source.period
                )

                continue

            # Dry run performs no cloud writes.

            if dry_run:

                report["planned_files"] += 1

                file_report["status"] = "planned"

                logger.info(
                    "Would ingest: %s",
                    source.period
                )

                continue

            # Retrieve the original source file.

            download = download_file(
                source,
                config
            )

            # Validate the complete Parquet file.

            validation = validate_file(
                download.path,
                config
            )

            # Upload the validated file to GCS.

            upload = cloud.upload_file(
                path=download.path,
                object_name=source.object_name,
                sha256=validation.sha256,
                metadata={
                    "source_period": source.period,
                    "source_filename": source.filename,
                    "source_url": source.source_url,
                    "source_retrieval": download.source,
                    "row_count": str(
                        validation.row_count
                    ),
                    "pipeline_version": (
                        config.settings["pipeline_version"]
                    )
                }
            )

            file_report["upload_status"] = upload.status

            if upload.status == "uploaded":

                report["uploaded_bytes"] += (
                    validation.size_bytes
                )

            # Build the successful ingestion manifest.

            manifest = manager.build_manifest(
                source=source,
                download=download,
                validation=validation,
                upload=upload,
                run_id=run_id
            )

            # Persist the manifest.

            manifest_status = manager.save_manifest(
                source,
                manifest
            )

            # Record successful completion.

            if manifest_status == "already_exists":

                status = "skipped"

                report["skipped_files"] += 1

            elif upload.status == "uploaded":

                status = "uploaded"

                report["uploaded_files"] += 1

            else:

                status = "recovered"

                report["recovered_files"] += 1

            if manifest_status == "created":

                report["newly_ingested_rows"] += (
                    validation.row_count
                )

            file_report.update({
                "status": status,
                "source_retrieval": download.source,
                "row_count": validation.row_count,
                "column_count": validation.column_count,
                "size_bytes": validation.size_bytes,
                "sha256": validation.sha256,
                "crc32c": upload.crc32c,
                "generation": upload.generation,
                "object_uri": upload.uri,
                "manifest_status": manifest_status
            })

            logger.info(
                "Completed %s | status=%s | rows=%s",
                source.period,
                status,
                validation.row_count
            )

        except Exception as error:

            report["failed_files"] += 1

            file_report.update({
                "status": "failed",
                "error_type": type(error).__name__,
                "error_message": str(error)
            })

            logger.exception(
                "Ingestion failed for %s",
                source.period
            )

            if fail_fast:

                break

        finally:

            file_report["duration_seconds"] = round(
                time.perf_counter() - file_start,
                3
            )

            report["files"].append(file_report)

    report["unprocessed_files"] = (
        len(files) - len(report["files"])
    )

    report["finished_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    report["duration_seconds"] = round(
        time.perf_counter() - start_time,
        3
    )

    report["status"] = (
        "success"
        if report["failed_files"] == 0
        and report["unprocessed_files"] == 0
        else "failed"
    )

    report_path = save_report(
        report,
        config.project_root
    )

    print("=" * 70)
    print("NYC TAXI INTELLIGENCE - INGESTION SUMMARY")
    print("=" * 70)

    print(f"Run ID: {run_id}")
    print(f"Environment: {config.environment}")
    print(f"Dry run: {dry_run}")
    print(f"Expected files: {report['expected_files']}")
    print(f"Uploaded files: {report['uploaded_files']}")
    print(f"Recovered files: {report['recovered_files']}")
    print(f"Skipped files: {report['skipped_files']}")
    print(f"Planned files: {report['planned_files']}")
    print(f"Failed files: {report['failed_files']}")
    print(f"Unprocessed files: {report['unprocessed_files']}")

    print(
        f"Newly ingested rows: "
        f"{report['newly_ingested_rows']:,}"
    )

    print(
        f"Uploaded MiB: "
        f"{report['uploaded_bytes'] / 1048576:.2f}"
    )

    print(
        f"Duration: "
        f"{report['duration_seconds']:.3f} seconds"
    )

    print(f"Report: {report_path}")

    print("-" * 70)

    print(
        f"PIPELINE STATUS: "
        f"{report['status'].upper()}"
    )

    print("=" * 70)

    return report


def main() -> int:
    """Command-line entry point."""

    arguments = parse_arguments()

    report = run_pipeline(
        start=arguments.start,
        end=arguments.end,
        dry_run=arguments.dry_run,
        fail_fast=arguments.fail_fast
    )

    return 0 if report["status"] == "success" else 1


if __name__ == "__main__":

    raise SystemExit(main())