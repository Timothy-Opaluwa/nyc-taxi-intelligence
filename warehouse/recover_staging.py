"""Recover and validate an existing BigQuery staging table."""

import argparse
import json
import re
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery
from google.cloud import storage

from ingestion.config import load_config

from warehouse.create_tables import (
    validate_table,
)

from warehouse.load_staging import (
    validate_staging,
)

from warehouse.source_manifest import (
    get_verified_source,
    parse_period,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def validate_staging_name(table_name, period):

    period_suffix = period.replace("-", "")

    expected_pattern = (
        rf"stg_yellow_{period_suffix}_[0-9a-f]{{32}}"
    )

    if not re.fullmatch(
        expected_pattern,
        table_name,
    ):

        raise ValueError(
            f"Invalid staging table name "
            f"for {period}: {table_name}"
        )

    return table_name


def verify_staging_metadata(
    client,
    table_id,
    source,
):

    table = client.get_table(table_id)

    if table.table_type != "TABLE":

        raise RuntimeError(
            "Expected a native BigQuery table"
        )

    if table.num_rows != source["silver_rows"]:

        raise RuntimeError(
            f"Unexpected staging row count: "
            f"{table.num_rows}"
        )

    if table.expires is None:

        raise RuntimeError(
            "Staging table has no expiration"
        )

    if table.expires <= datetime.now(timezone.utc):

        raise RuntimeError(
            "Staging table has expired"
        )

    labels = table.labels or {}

    if labels.get("layer") != "staging":

        raise RuntimeError(
            "Invalid staging table label"
        )

    if labels.get("project") != "nyc-taxi-intelligence":

        raise RuntimeError(
            "Unexpected staging project label"
        )

    return table


def verify_original_load_job(
    client,
    table,
    source,
    region,
):

    suffix = table.table_id.removeprefix(
        "stg_yellow_"
    )

    job_id = f"nyc_taxi_load_{suffix}"

    job = client.get_job(
        job_id,
        location=region,
    )

    if job.job_type != "load":

        raise RuntimeError(
            "Expected a BigQuery load job"
        )

    if job.state != "DONE" or job.error_result:

        raise RuntimeError(
            "Original load job was not successful"
        )

    if job.errors:

        raise RuntimeError(
            f"Original load job reported errors: "
            f"{job.errors}"
        )

    if job.destination != table.reference:

        raise RuntimeError(
            "Load job destination mismatch"
        )

    if sorted(job.source_uris or []) != sorted(
        source["source_uris"]
    ):

        raise RuntimeError(
            "Load job source URI mismatch"
        )

    if job.output_rows != source["silver_rows"]:

        raise RuntimeError(
            "Original load job row count mismatch"
        )

    return job


def save_recovery_report(
    table_id,
    source,
    load_job,
    validation_result,
    duration,
):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    period = source["period"]

    report_path = (
        reports_dir
        / f"staging_validation_{period}.json"
    )

    report = {
        "status": "success",
        "period": period,
        "staging_table_id": table_id,
        "processing_run_id": source["run_id"],
        "load_job_id": load_job.job_id,
        "manifest_sha256": source["manifest_sha256"],
        "schema_sha256": source["schema_sha256"],
        "expected_rows": source["silver_rows"],
        "verified_files": source["verified_files"],
        "validation": validation_result,
        "validated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "duration_seconds": round(duration, 2),
    }

    temporary_path = report_path.with_suffix(
        ".json.tmp"
    )

    temporary_path.write_text(
        json.dumps(
            report,
            indent=2,
            sort_keys=True,
            default=str,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(report_path)

    return report_path


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Recover and validate an existing "
            "BigQuery staging table."
        )
    )

    parser.add_argument(
        "--period",
        required=True,
    )

    parser.add_argument(
        "--table",
        required=True,
        help="Existing staging table name",
    )

    args = parser.parse_args()

    started = time.monotonic()

    period = parse_period(args.period)

    table_name = validate_staging_name(
        args.table,
        period,
    )

    config = load_config()

    project_id = config.project_id

    region = config.region

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = (
        f"{project_id}.{dataset_name}"
    )

    staging_table_id = (
        f"{dataset_id}.{table_name}"
    )

    target_table_id = (
        f"{dataset_id}.silver_yellow_trips"
    )

    print("=" * 90)

    print(
        "NYC TAXI INTELLIGENCE - "
        "BIGQUERY STAGING RECOVERY"
    )

    print("=" * 90)

    print(f"Period: {period}")

    print(f"Project: {project_id}")

    print(f"Region: {region}")

    print(f"Staging table: {staging_table_id}")

    print(
        "Recovery mode: "
        "Reuse existing staging data"
    )

    storage_client = storage.Client(
        project=project_id
    )

    bucket = storage_client.bucket(
        config.bucket_name
    )

    source = get_verified_source(
        bucket,
        period,
    )

    print("\nPUBLISHED SOURCE VERIFICATION")

    print("-" * 90)

    print(
        f"Expected silver rows: "
        f"{source['silver_rows']:,}"
    )

    print(
        f"Verified files: "
        f"{source['verified_files']}"
        f"/{source['file_count']}"
    )

    print(
        f"Manifest SHA256: "
        f"{source['manifest_sha256']}"
    )

    client = bigquery.Client(
        project=project_id,
        location=region,
    )

    dataset = client.get_dataset(
        dataset_id
    )

    if dataset.location.lower() != region.lower():

        raise RuntimeError(
            "Dataset location mismatch"
        )

    target = client.get_table(
        target_table_id
    )

    validate_table(
        target,
        source["schema"],
    )

    print("\nEXISTING STAGING TABLE VERIFICATION")

    print("-" * 90)

    staging = verify_staging_metadata(
        client,
        staging_table_id,
        source,
    )

    print(
        f"Existing staging rows: "
        f"{staging.num_rows:,}"
    )

    print(
        f"Staging expiration: "
        f"{staging.expires}"
    )

    print("Staging metadata: PASSED")

    load_job = verify_original_load_job(
        client,
        staging,
        source,
        region,
    )

    print(
        f"Original load job: "
        f"{load_job.job_id}"
    )

    print("Original load job verification: PASSED")

    validation_result = validate_staging(
        client,
        staging_table_id,
        source,
    )

    verified_again = get_verified_source(
        bucket,
        period,
    )

    if (
        verified_again["manifest_sha256"]
        != source["manifest_sha256"]
    ):

        raise RuntimeError(
            "Source manifest changed "
            "during staging recovery"
        )

    print("\nSource re-verification: PASSED")

    duration = (
        time.monotonic() - started
    )

    report_path = save_recovery_report(
        staging_table_id,
        source,
        load_job,
        validation_result,
        duration,
    )

    print(f"\nRecovery report: {report_path}")

    print("New Parquet load jobs: 0")

    print("New staging tables created: 0")

    print("Permanent warehouse unchanged.")

    print(
        f"Duration: {duration:.2f} seconds"
    )

    print("\n" + "=" * 90)

    print("STAGING RECOVERY: SUCCESS")

    print("=" * 90)

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
