"""Validate and publish NYC taxi zone reference data."""

import argparse
import csv
import hashlib
import io
import json
import time
import uuid

from datetime import datetime, timedelta, timezone
from pathlib import Path

from google.cloud import bigquery
from google.api_core.exceptions import NotFound

from ingestion.config import load_config


PROJECT_ROOT = Path(__file__).resolve().parents[1]

SOURCE_FILE = (
    PROJECT_ROOT
    / "data"
    / "reference"
    / "taxi_zone_lookup.csv"
)

TABLE_NAME = "ref_taxi_zones"

EXPECTED_ROWS = 265

MAXIMUM_BYTES_BILLED = 100 * 1024**2

SOURCE_COLUMNS = [
    "LocationID",
    "Borough",
    "Zone",
    "service_zone",
]

SCHEMA = [
    bigquery.SchemaField(
        "location_id", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "borough", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "zone", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "service_zone", "STRING", mode="NULLABLE"
    ),
]


def read_reference_file(path):

    if not path.is_file():
        raise FileNotFoundError(path)

    content = path.read_bytes()

    fingerprint = hashlib.sha256(content).hexdigest()

    reader = csv.DictReader(
        io.StringIO(content.decode("utf-8-sig"))
    )

    if reader.fieldnames != SOURCE_COLUMNS:
        raise ValueError(
            f"Unexpected CSV columns: {reader.fieldnames}"
        )

    records = []

    for row in reader:

        if None in row or any(
            row.get(column) is None
            for column in SOURCE_COLUMNS
        ):
            raise ValueError("Malformed CSV record")

        records.append({
            "location_id": int(row["LocationID"]),
            "borough": row["Borough"].strip(),
            "zone": row["Zone"].strip(),
            "service_zone": (
                row["service_zone"].strip() or None
            ),
        })

    validate_records(records)

    return records, fingerprint


def validate_records(records):

    ids = [
        record["location_id"]
        for record in records
    ]

    checks = {
        "Expected row count": (
            len(records) == EXPECTED_ROWS
        ),
        "Unique location IDs": (
            len(set(ids)) == len(ids)
        ),
        "Complete location ID range": (
            set(ids) == set(range(1, 266))
        ),
        "Nonempty borough names": all(
            record["borough"]
            for record in records
        ),
        "Nonempty zone names": all(
            record["zone"]
            for record in records
        ),
    }

    print("\nREFERENCE DATA VALIDATION")
    print("-" * 75)

    for name, passed in checks.items():
        status = "PASSED" if passed else "FAILED"
        print(f"{name:<45}{status}")

    if not all(checks.values()):
        raise ValueError(
            "Reference data validation failed"
        )


def schema_signature(schema):

    aliases = {
        "INT64": "INTEGER",
    }

    return [
        (
            field.name,
            aliases.get(
                field.field_type,
                field.field_type,
            ),
            field.mode,
        )
        for field in schema
    ]


def validate_table(table):

    if table.table_type != "TABLE":
        raise RuntimeError(
            "Reference destination is not a native table"
        )

    if schema_signature(
        table.schema
    ) != schema_signature(SCHEMA):
        raise RuntimeError(
            "Reference table schema mismatch"
        )

    if table.time_partitioning or table.range_partitioning:
        raise RuntimeError(
            "Unexpected reference table partitioning"
        )

    if table.expires is not None:
        raise RuntimeError(
            "Permanent reference table has an expiration"
        )


def get_existing_table(client, table_id):

    try:
        table = client.get_table(table_id)

    except NotFound:
        return None

    validate_table(table)

    return table


def read_warehouse_records(client, table_id):

    query = f"""
        SELECT
            location_id,
            borough,
            zone,
            service_zone
        FROM `{table_id}`
        ORDER BY location_id
    """

    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
            use_query_cache=False,
        ),
    )

    return [
        dict(row.items())
        for row in job.result(timeout=120)
    ]


def records_match(expected, actual):

    return sorted(
        expected,
        key=lambda row: row["location_id"],
    ) == sorted(
        actual,
        key=lambda row: row["location_id"],
    )


def create_reference_table(client, table_id):

    table = bigquery.Table(
        table_id,
        schema=SCHEMA,
    )

    table.description = (
        "Official NYC TLC taxi zone reference data."
    )

    table.labels = {
        "project": "nyc-taxi-intelligence",
        "layer": "reference",
        "managed_by": "python",
    }

    created = client.create_table(
        table,
        exists_ok=True,
    )

    validate_table(created)

    return created


def load_staging(client, dataset_id, records):

    run_id = uuid.uuid4().hex

    staging_id = (
        f"{dataset_id}.stg_taxi_zones_{run_id}"
    )

    table = bigquery.Table(
        staging_id,
        schema=SCHEMA,
    )

    table.expires = (
        datetime.now(timezone.utc)
        + timedelta(hours=24)
    )

    table.labels = {
        "project": "nyc-taxi-intelligence",
        "layer": "staging",
    }

    client.create_table(table)

    job_config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        source_format=(
            bigquery.SourceFormat.NEWLINE_DELIMITED_JSON
        ),
        create_disposition=(
            bigquery.CreateDisposition.CREATE_NEVER
        ),
        write_disposition=(
            bigquery.WriteDisposition.WRITE_EMPTY
        ),
        max_bad_records=0,
        ignore_unknown_values=False,
    )

    job = client.load_table_from_json(
        records,
        staging_id,
        job_config=job_config,
    )

    job.result(timeout=120)

    if job.errors or job.output_rows != len(records):
        raise RuntimeError(
            "Reference staging load failed"
        )

    actual = read_warehouse_records(
        client,
        staging_id,
    )

    if not records_match(records, actual):
        raise RuntimeError(
            "Reference staging reconciliation failed"
        )

    print(f"Staging table: {staging_id}")
    print(f"Staging rows: {len(actual)}")
    print("Staging reconciliation: PASSED")

    return staging_id


def publish_reference(client, target_id, staging_id):

    query = f"""
        BEGIN TRANSACTION;

        ASSERT (
            SELECT
                COUNT(*) = @expected_rows
                AND COUNT(DISTINCT location_id)
                    = @expected_rows
                AND COUNTIF(
                    location_id NOT BETWEEN 1 AND 265
                    OR location_id IS NULL
                    OR borough IS NULL
                    OR TRIM(borough) = ''
                    OR zone IS NULL
                    OR TRIM(zone) = ''
                ) = 0
            FROM `{staging_id}`
        )
        AS 'Invalid reference staging data';

        DELETE FROM `{target_id}`
        WHERE TRUE;

        INSERT INTO `{target_id}` (
            location_id,
            borough,
            zone,
            service_zone
        )
        SELECT
            location_id,
            borough,
            zone,
            service_zone
        FROM `{staging_id}`;

        ASSERT (
            SELECT COUNT(*)
            FROM `{target_id}`
        ) = @expected_rows
        AS 'Reference publication count mismatch';

        COMMIT TRANSACTION;
    """

    job = client.query(
        query,
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
            use_query_cache=False,
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "expected_rows",
                    "INT64",
                    EXPECTED_ROWS,
                ),
            ],
        ),
    )

    print(f"Publication job: {job.job_id}")

    job.result(timeout=120)

    return job.job_id


def save_report(
    table_id,
    fingerprint,
    records,
    status,
    duration,
    publication_job_id=None,
):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = reports_dir / "taxi_zone_reference.json"

    report = {
        "status": status,
        "source_file": SOURCE_FILE.name,
        "source_sha256": fingerprint,
        "destination_table": table_id,
        "expected_rows": EXPECTED_ROWS,
        "verified_rows": len(records),
        "unique_location_ids": len({
            row["location_id"]
            for row in records
        }),
        "publication_job_id": publication_job_id,
        "verified_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "duration_seconds": round(duration, 2),
    }

    temporary_path = path.with_suffix(".json.tmp")

    temporary_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def main():

    parser = argparse.ArgumentParser(
        description="Load NYC taxi zone reference data."
    )

    parser.add_argument(
        "--apply",
        action="store_true",
    )

    args = parser.parse_args()

    started = time.monotonic()

    config = load_config()

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = (
        f"{config.project_id}.{dataset_name}"
    )

    target_id = f"{dataset_id}.{TABLE_NAME}"

    print("=" * 75)
    print("NYC TAXI INTELLIGENCE - REFERENCE DATA")
    print("=" * 75)

    print(f"Source: {SOURCE_FILE}")
    print(f"Destination: {target_id}")
    print(
        "Mode: "
        + ("APPLY" if args.apply else "DRY RUN")
    )

    records, fingerprint = read_reference_file(
        SOURCE_FILE
    )

    print(f"\nSource rows: {len(records)}")
    print(f"Source SHA256: {fingerprint}")

    print("\nBOROUGH DISTRIBUTION")
    print("-" * 75)

    borough_counts = {}

    for record in records:

        borough = record["borough"]

        borough_counts[borough] = (
            borough_counts.get(borough, 0) + 1
        )

    for borough, count in sorted(
        borough_counts.items()
    ):
        print(f"{borough:<35}{count:>5}")

    client = bigquery.Client(
        project=config.project_id,
        location=config.region,
    )

    dataset = client.get_dataset(dataset_id)

    if dataset.location.lower() != config.region.lower():
        raise RuntimeError(
            "Warehouse dataset location mismatch"
        )

    existing = get_existing_table(
        client,
        target_id,
    )

    unchanged = False

    if existing is not None:

        current_records = read_warehouse_records(
            client,
            target_id,
        )

        unchanged = records_match(
            records,
            current_records,
        )

    if existing is None:
        action = "CREATE AND PUBLISH"

    elif unchanged:
        action = "SKIP UNCHANGED DATA"

    else:
        action = "REPLACE REFERENCE CONTENTS"

    print("\nPUBLICATION PLAN")
    print("-" * 75)
    print(f"Action: {action}")
    print(f"Expected destination rows: {len(records)}")

    if not args.apply:

        print("\nNo cloud resources modified.")
        print("REFERENCE DATA: DRY RUN SUCCESS")

        return 0

    publication_job_id = None

    if unchanged:

        status = "skipped"

        print("\nReference data already matches source.")
        print("New warehouse rows inserted: 0")

    else:

        staging_id = load_staging(
            client,
            dataset_id,
            records,
        )

        if existing is None:

            create_reference_table(
                client,
                target_id,
            )

        publication_job_id = publish_reference(
            client,
            target_id,
            staging_id,
        )

        status = "success"

    actual = read_warehouse_records(
        client,
        target_id,
    )

    validate_records(actual)

    if not records_match(records, actual):
        raise RuntimeError(
            "Final reference reconciliation failed"
        )

    print("\nExact reference reconciliation: PASSED")

    duration = time.monotonic() - started

    report_path = save_report(
        target_id,
        fingerprint,
        actual,
        status,
        duration,
        publication_job_id,
    )

    print(f"Verified destination rows: {len(actual)}")
    print(f"Report: {report_path}")
    print(f"Duration: {duration:.2f} seconds")

    print("\n" + "=" * 75)
    print(f"REFERENCE DATA: {status.upper()}")
    print("=" * 75)

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
