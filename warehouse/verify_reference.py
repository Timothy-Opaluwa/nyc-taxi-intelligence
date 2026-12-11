"""Verify taxi zone referential integrity in BigQuery."""

import json
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from ingestion.config import load_config


PROJECT_ROOT = Path(__file__).resolve().parents[1]

EXPECTED_TRIP_ROWS = 41_169_146

EXPECTED_REFERENCE_ROWS = 265

MAXIMUM_BYTES_BILLED = 5 * 1024**3


def execute_query(client, query):

    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
            use_query_cache=False,
        ),
    )

    rows = [
        dict(row.items())
        for row in job.result(timeout=300)
    ]

    return rows, job


def save_report(report):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = (
        reports_dir
        / "reference_integrity.json"
    )

    temporary_path = path.with_suffix(".json.tmp")

    temporary_path.write_text(
        json.dumps(report, indent=2, default=str),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def main():

    started = time.monotonic()

    config = load_config()

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = (
        f"{config.project_id}.{dataset_name}"
    )

    trips_table = (
        f"{dataset_id}.silver_yellow_trips"
    )

    reference_table = (
        f"{dataset_id}.ref_taxi_zones"
    )

    client = bigquery.Client(
        project=config.project_id,
        location=config.region,
    )

    print("=" * 80)
    print("NYC TAXI INTELLIGENCE - REFERENCE INTEGRITY")
    print("=" * 80)

    print(f"Trips table: {trips_table}")
    print(f"Reference table: {reference_table}")
    print("Mode: READ ONLY")

    reference_query = f"""
        SELECT
            COUNT(*) AS reference_rows,
            COUNT(DISTINCT location_id)
                AS unique_location_ids,
            COUNTIF(location_id IS NULL)
                AS null_location_ids,
            COUNTIF(
                location_id NOT BETWEEN 1 AND 265
            ) AS invalid_location_ids
        FROM `{reference_table}`
    """

    reference_rows, reference_job = execute_query(
        client,
        reference_query,
    )

    reference = reference_rows[0]

    reference_checks = {
        "Expected reference rows": (
            reference["reference_rows"]
            == EXPECTED_REFERENCE_ROWS
        ),
        "Unique reference keys": (
            reference["unique_location_ids"]
            == EXPECTED_REFERENCE_ROWS
        ),
        "No null reference keys": (
            reference["null_location_ids"] == 0
        ),
        "Valid reference key range": (
            reference["invalid_location_ids"] == 0
        ),
    }

    print("\nREFERENCE TABLE CHECKS")
    print("-" * 80)

    for name, passed in reference_checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<50}{status}")

    if not all(reference_checks.values()):

        raise RuntimeError(
            "Reference key validation failed"
        )

    integrity_query = f"""
        WITH trips AS (

            SELECT
                pickup_location_id,
                dropoff_location_id
            FROM `{trips_table}`
            WHERE pickup_date BETWEEN
                DATE '0001-01-01'
                AND DATE '9999-12-31'

        )

        SELECT

            COUNT(*) AS joined_rows,

            COUNTIF(
                t.pickup_location_id IS NULL
            ) AS null_pickup_ids,

            COUNTIF(
                t.dropoff_location_id IS NULL
            ) AS null_dropoff_ids,

            COUNTIF(
                p.location_id IS NULL
            ) AS unmatched_pickup_rows,

            COUNTIF(
                d.location_id IS NULL
            ) AS unmatched_dropoff_rows,

            COUNTIF(
                p.location_id IS NOT NULL
                AND d.location_id IS NOT NULL
            ) AS fully_matched_rows,

            COUNTIF(
                p.location_id IS NULL
                OR d.location_id IS NULL
            ) AS unmatched_trip_rows,

            COUNTIF(
                t.pickup_location_id IN (264, 265)
            ) AS special_pickup_rows,

            COUNTIF(
                t.dropoff_location_id IN (264, 265)
            ) AS special_dropoff_rows

        FROM trips AS t

        LEFT JOIN `{reference_table}` AS p
            ON t.pickup_location_id = p.location_id

        LEFT JOIN `{reference_table}` AS d
            ON t.dropoff_location_id = d.location_id
    """

    integrity_rows, integrity_job = execute_query(
        client,
        integrity_query,
    )

    result = integrity_rows[0]

    print("\nREFERENTIAL INTEGRITY SUMMARY")
    print("-" * 80)

    for name, value in result.items():

        label = name.replace("_", " ").capitalize()

        print(f"{label:<50}{value:>15,}")

    integrity_checks = {
        "Expected joined row count": (
            result["joined_rows"]
            == EXPECTED_TRIP_ROWS
        ),
        "No null pickup IDs": (
            result["null_pickup_ids"] == 0
        ),
        "No null dropoff IDs": (
            result["null_dropoff_ids"] == 0
        ),
        "All pickup IDs matched": (
            result["unmatched_pickup_rows"] == 0
        ),
        "All dropoff IDs matched": (
            result["unmatched_dropoff_rows"] == 0
        ),
        "All trips fully matched": (
            result["fully_matched_rows"]
            == EXPECTED_TRIP_ROWS
        ),
        "No unmatched trips": (
            result["unmatched_trip_rows"] == 0
        ),
        "Join reconciliation": (
            result["fully_matched_rows"]
            + result["unmatched_trip_rows"]
            == result["joined_rows"]
        ),
    }

    print("\nINTEGRITY CHECKS")
    print("-" * 80)

    for name, passed in integrity_checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<50}{status}")

    all_checks = {
        **reference_checks,
        **integrity_checks,
    }

    passed = all(all_checks.values())

    duration = time.monotonic() - started

    total_bytes_processed = (
        (reference_job.total_bytes_processed or 0)
        + (integrity_job.total_bytes_processed or 0)
    )

    total_bytes_billed = (
        (reference_job.total_bytes_billed or 0)
        + (integrity_job.total_bytes_billed or 0)
    )

    report = {
        "status": "success" if passed else "failed",
        "trips_table": trips_table,
        "reference_table": reference_table,
        "expected_trip_rows": EXPECTED_TRIP_ROWS,
        "reference_summary": reference,
        "integrity_summary": result,
        "checks": all_checks,
        "reference_job_id": reference_job.job_id,
        "integrity_job_id": integrity_job.job_id,
        "total_bytes_processed": total_bytes_processed,
        "total_bytes_billed": total_bytes_billed,
        "verified_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "duration_seconds": round(duration, 2),
    }

    report_path = save_report(report)

    print("\nEXECUTION STATISTICS")
    print("-" * 80)

    print(
        f"Passed checks: "
        f"{sum(all_checks.values())}/{len(all_checks)}"
    )

    print(
        f"Bytes processed: "
        f"{total_bytes_processed:,}"
    )

    print(
        f"Bytes billed: "
        f"{total_bytes_billed:,}"
    )

    print(f"Report: {report_path}")

    print(f"Duration: {duration:.2f} seconds")

    print("\n" + "=" * 80)

    if passed:

        print("REFERENCE INTEGRITY: SUCCESS")

    else:

        print("REFERENCE INTEGRITY: FAILED")

    print("=" * 80)

    return 0 if passed else 1


if __name__ == "__main__":

    raise SystemExit(main())
