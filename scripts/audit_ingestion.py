"""Audit completed ingestion and reconcile cloud manifests."""

import json

from collections import Counter
from datetime import datetime, timezone

from ingestion.config import load_config
from ingestion.discovery import discover_files
from ingestion.storage import CloudStorage
from ingestion.manifest import ManifestManager


def main():
    """Verify all expected ingestion periods."""

    config = load_config()

    cloud = CloudStorage(config)
    cloud.verify_bucket()

    manager = ManifestManager(config, cloud)

    source_settings = config.settings["source"]
    storage_settings = config.settings["storage"]

    sources = discover_files(
        start_year=source_settings["start_year"],
        start_month=source_settings["start_month"],
        end_year=source_settings["end_year"],
        end_month=source_settings["end_month"],
        base_url=source_settings["base_url"],
        taxi_type=source_settings["taxi_type"],
        bronze_prefix=storage_settings["bronze_prefix"],
        metadata_prefix=storage_settings["metadata_prefix"]
    )

    total_rows = 0
    total_bytes = 0

    completed = 0
    missing = 0
    failed = 0

    retrieval_methods = Counter()

    records = []

    print("=" * 85)
    print("NYC TAXI INTELLIGENCE - INGESTION AUDIT")
    print("=" * 85)

    print(f"Environment: {config.environment}")
    print(f"Bucket: {config.bucket_name}")
    print(f"Expected files: {len(sources)}")

    print("-" * 85)

    print(
        f"{'Period':<12}"
        f"{'Status':<15}"
        f"{'Rows':>15}"
        f"{'Size MiB':>15}"
        f"{'Source':>20}"
    )

    print("-" * 85)

    for source in sources:

        try:

            if not manager.is_ingested(source):

                missing += 1

                records.append({
                    "period": source.period,
                    "status": "missing"
                })

                print(
                    f"{source.period:<12}"
                    f"{'MISSING':<15}"
                )

                continue

            manifest = manager.get_manifest(source)

            rows = manifest["row_count"]
            size_bytes = manifest["size_bytes"]

            retrieval = manifest["source_retrieval"]

            total_rows += rows
            total_bytes += size_bytes

            completed += 1

            retrieval_methods[retrieval] += 1

            records.append({
                "period": source.period,
                "status": "verified",
                "row_count": rows,
                "size_bytes": size_bytes,
                "generation": manifest["generation"],
                "sha256": manifest["sha256"],
                "crc32c": manifest["crc32c"],
                "source_retrieval": retrieval,
                "object_uri": manifest["object_uri"]
            })

            print(
                f"{source.period:<12}"
                f"{'VERIFIED':<15}"
                f"{rows:>15,}"
                f"{size_bytes / 1024**2:>15.2f}"
                f"{retrieval:>20}"
            )

        except Exception as error:

            failed += 1

            records.append({
                "period": source.period,
                "status": "failed",
                "error_type": type(error).__name__,
                "error_message": str(error)
            })

            print(
                f"{source.period:<12}"
                f"{'FAILED':<15}"
                f"{error}"
            )

    success = (
        completed == len(sources)
        and missing == 0
        and failed == 0
    )

    report = {
        "audit_timestamp": datetime.now(
            timezone.utc
        ).isoformat(),
        "environment": config.environment,
        "bucket": config.bucket_name,
        "expected_files": len(sources),
        "verified_files": completed,
        "missing_files": missing,
        "failed_files": failed,
        "total_rows": total_rows,
        "total_bytes": total_bytes,
        "total_mib": round(
            total_bytes / 1024**2,
            2
        ),
        "retrieval_methods": dict(retrieval_methods),
        "status": "success" if success else "failed",
        "files": records
    }

    report_directory = (
        config.project_root / "reports"
    )

    report_directory.mkdir(
        parents=True,
        exist_ok=True
    )

    report_path = (
        report_directory / "ingestion_audit.json"
    )

    temporary_path = report_path.with_suffix(
        ".json.tmp"
    )

    try:

        temporary_path.write_text(
            json.dumps(
                report,
                indent=2,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        temporary_path.replace(report_path)

    finally:

        temporary_path.unlink(missing_ok=True)

    print("-" * 85)

    print(f"Expected files: {len(sources)}")
    print(f"Verified files: {completed}")
    print(f"Missing files: {missing}")
    print(f"Failed files: {failed}")

    print(f"Total rows: {total_rows:,}")
    print(f"Total bytes: {total_bytes:,}")

    print(
        f"Total MiB: "
        f"{total_bytes / 1024**2:,.2f}"
    )

    print("\nSource retrieval methods:")

    for method, count in sorted(
        retrieval_methods.items()
    ):

        print(f"  {method}: {count}")

    print(f"\nAudit report: {report_path}")

    print("-" * 85)

    print(
        "INGESTION AUDIT: "
        + ("PASSED" if success else "FAILED")
    )

    print("=" * 85)

    return 0 if success else 1


if __name__ == "__main__":
    raise SystemExit(main())