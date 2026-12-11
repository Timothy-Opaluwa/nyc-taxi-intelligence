"""Create and validate the BigQuery silver warehouse table."""

import argparse
import json
from pathlib import Path

from google.api_core.exceptions import Conflict
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.cloud import storage

from ingestion.config import load_config

from warehouse.inspect_schema import (
    load_processing_manifest,
)

from warehouse.schema_mapper import (
    map_spark_schema,
    schema_fingerprint,
    schema_to_dict,
    validate_required_fields,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

REFERENCE_PERIOD = "2024-01"

EXPECTED_COLUMNS = 59

TABLE_NAME = "silver_yellow_trips"

PARTITION_COLUMN = "pickup_date"

CLUSTERING_COLUMNS = [
    "pickup_location_id",
    "dropoff_location_id",
    "vendor_id",
    "payment_type_id",
]


def build_table(table_id, schema):

    table = bigquery.Table(
        table_id,
        schema=schema,
    )

    table.friendly_name = (
        "NYC Yellow Taxi Silver Trips"
    )

    table.description = (
        "Validated and standardized NYC yellow "
        "taxi trip records published by the "
        "Spark silver processing pipeline. "
        "Includes accepted and flagged records, "
        "quality indicators, business metrics "
        "and source lineage."
    )

    table.time_partitioning = (
        bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field=PARTITION_COLUMN,
        )
    )

    table.clustering_fields = (
        CLUSTERING_COLUMNS
    )

    table.require_partition_filter = True

    table.labels = {
        "project": "nyc-taxi-intelligence",
        "layer": "silver",
        "domain": "transportation",
        "environment": "dev",
        "managed_by": "python",
    }

    return table


def normalize_bigquery_type(field_type):

    aliases = {
        "INT64": "INTEGER",
        "FLOAT64": "FLOAT",
        "BOOL": "BOOLEAN",
        "DECIMAL": "NUMERIC",
        "BIGDECIMAL": "BIGNUMERIC",
    }

    field_type = field_type.upper()

    return aliases.get(
        field_type,
        field_type,
    )


def schema_signature(schema):

    return [
        (
            field.name,
            normalize_bigquery_type(
                field.field_type
            ),
            field.mode.upper(),
        )
        for field in schema
    ]


def validate_table(table, expected_schema):

    partitioning = table.time_partitioning

    checks = {
        "Column count": (
            len(table.schema)
            == EXPECTED_COLUMNS
        ),
        "Schema consistency": (
            schema_signature(table.schema)
            == schema_signature(expected_schema)
        ),
        "Daily partitioning": (
            partitioning is not None
            and partitioning.type_ == "DAY"
        ),
        "Partition column": (
            partitioning is not None
            and partitioning.field
            == PARTITION_COLUMN
        ),
        "Clustering configuration": (
            list(table.clustering_fields or [])
            == CLUSTERING_COLUMNS
        ),
        "Required partition filter": (
            table.require_partition_filter
            is True
        ),
        "No partition expiration": (
            partitioning is not None
            and partitioning.expiration_ms is None
        ),
        "No table expiration": (
            table.expires is None
        ),
    }

    print("\nWAREHOUSE TABLE VALIDATION")

    print("-" * 90)

    for name, passed in checks.items():

        status = (
            "PASSED" if passed else "FAILED"
        )

        print(
            f"{name:<45}{status}"
        )

    if not all(checks.values()):

        raise RuntimeError(
            "Warehouse table configuration "
            "does not match the expected design. "
            "No automatic replacement attempted."
        )

    return checks


def save_schema_report(
    table_id,
    schema,
    fingerprint,
):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_path = (
        reports_dir
        / "bigquery_silver_schema.json"
    )

    report = {
        "table_id": table_id,
        "reference_period": REFERENCE_PERIOD,
        "column_count": len(schema),
        "schema_sha256": fingerprint,
        "partition_type": "DAY",
        "partition_column": PARTITION_COLUMN,
        "clustering_columns": CLUSTERING_COLUMNS,
        "require_partition_filter": True,
        "schema": schema_to_dict(schema),
    }

    temporary_path = report_path.with_suffix(
        ".json.tmp"
    )

    temporary_path.write_text(
        json.dumps(
            report,
            indent=2,
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(report_path)

    return report_path


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Create and validate the BigQuery "
            "silver warehouse table."
        )
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Create the warehouse table.",
    )

    args = parser.parse_args()

    config = load_config()

    project_id = config.project_id

    region = config.region

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = (
        f"{project_id}.{dataset_name}"
    )

    table_id = (
        f"{dataset_id}.{TABLE_NAME}"
    )

    print("=" * 90)

    print(
        "NYC TAXI INTELLIGENCE - "
        "BIGQUERY WAREHOUSE TABLE SETUP"
    )

    print("=" * 90)

    print(f"Project: {project_id}")
    print(f"Region: {region}")
    print(f"Dataset: {dataset_id}")
    print(f"Table: {table_id}")

    print(
        "Mode: "
        + ("APPLY" if args.apply else "DRY RUN")
    )

    storage_client = storage.Client(
        project=project_id
    )

    bucket = storage_client.bucket(
        config.bucket_name
    )

    manifest = load_processing_manifest(
        bucket,
        REFERENCE_PERIOD,
    )

    spark_schema = manifest["silver"]["schema"]

    schema = map_spark_schema(
        spark_schema
    )

    if len(schema) != EXPECTED_COLUMNS:

        raise RuntimeError(
            f"Expected {EXPECTED_COLUMNS} columns, "
            f"received {len(schema)}"
        )

    validate_required_fields(schema)

    fingerprint = schema_fingerprint(
        schema
    )

    print("\nMAPPED BIGQUERY SCHEMA")

    print("-" * 90)

    print(
        f"{'No.':<6}"
        f"{'Column name':<45}"
        f"{'BigQuery type':<18}"
        f"{'Mode':<15}"
    )

    print("-" * 90)

    for index, field in enumerate(
        schema,
        start=1,
    ):

        print(
            f"{index:<6}"
            f"{field.name:<45}"
            f"{field.field_type:<18}"
            f"{field.mode:<15}"
        )

    print("\nTABLE CONFIGURATION")

    print("-" * 90)

    print(f"Columns: {len(schema)}")
    print(f"Schema SHA256: {fingerprint}")
    print("Partition type: DAY")

    print(
        f"Partition column: {PARTITION_COLUMN}"
    )

    print(
        "Clustering columns: "
        + ", ".join(CLUSTERING_COLUMNS)
    )

    print("Require partition filter: True")

    bq_client = bigquery.Client(
        project=project_id,
        location=region,
    )

    dataset = bq_client.get_dataset(
        dataset_id
    )

    if dataset.location.lower() != region.lower():

        raise RuntimeError(
            f"Dataset location mismatch: "
            f"{dataset.location} != {region}"
        )

    print("\nDataset location: PASSED")

    desired_table = build_table(
        table_id,
        schema,
    )

    try:

        existing_table = bq_client.get_table(
            table_id
        )

    except NotFound:

        existing_table = None

    if existing_table is not None:

        print("\nTable already exists.")

        validate_table(
            existing_table,
            schema,
        )

        print(
            f"Existing rows: "
            f"{existing_table.num_rows:,}"
        )

        status = "EXISTING TABLE VERIFIED"

    elif not args.apply:

        print(
            "\nTable does not exist yet."
        )

        print(
            "Dry run completed. "
            "No cloud table was created."
        )

        status = "DRY RUN SUCCESS"

    else:

        print("\nCreating warehouse table...")

        try:

            bq_client.create_table(
                desired_table,
                exists_ok=False,
            )

        except Conflict:

            print(
                "Table was created by another "
                "process. Verifying configuration."
            )

        created_table = bq_client.get_table(
            table_id
        )

        validate_table(
            created_table,
            schema,
        )

        print(
            f"Current rows: "
            f"{created_table.num_rows:,}"
        )

        status = "TABLE VERIFIED"

    report_path = save_schema_report(
        table_id,
        schema,
        fingerprint,
    )

    print(f"\nSchema report: {report_path}")

    print("\n" + "=" * 90)

    print(
        f"WAREHOUSE SETUP: {status}"
    )

    print("=" * 90)

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
