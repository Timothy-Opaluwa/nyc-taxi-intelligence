"""Create and verify the warehouse publication audit table."""

import argparse

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery

from ingestion.config import load_config
from warehouse.create_tables import schema_signature


AUDIT_TABLE_NAME = "warehouse_publication_audit"


AUDIT_SCHEMA = [
    bigquery.SchemaField(
        "publication_id", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "source_period", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "processing_run_id", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "manifest_sha256", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "schema_sha256", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "staging_table_id", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "load_job_id", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "publication_job_id", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "expected_rows", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "deleted_rows", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "inserted_rows", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "accepted_rows", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "flagged_rows", "INTEGER", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "outside_source_month_rows",
        "INTEGER",
        mode="REQUIRED",
    ),
    bigquery.SchemaField(
        "minimum_pickup_date", "DATE", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "maximum_pickup_date", "DATE", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "status", "STRING", mode="REQUIRED"
    ),
    bigquery.SchemaField(
        "published_at", "TIMESTAMP", mode="REQUIRED"
    ),
]


def build_audit_table(table_id):

    table = bigquery.Table(
        table_id,
        schema=AUDIT_SCHEMA,
    )

    table.friendly_name = (
        "Warehouse Publication Audit"
    )

    table.description = (
        "Persistent audit history of successful "
        "NYC taxi warehouse publications, "
        "including source lineage, processing "
        "identifiers and row reconciliation."
    )

    table.clustering_fields = [
        "source_period",
        "manifest_sha256",
    ]

    table.labels = {
        "project": "nyc-taxi-intelligence",
        "layer": "metadata",
        "environment": "dev",
        "managed_by": "python",
    }

    return table


def validate_audit_table(table):

    checks = {
        "Native BigQuery table": (
            table.table_type == "TABLE"
        ),

        "Column count": (
            len(table.schema) == len(AUDIT_SCHEMA)
        ),

        "Schema consistency": (
            schema_signature(table.schema)
            == schema_signature(AUDIT_SCHEMA)
        ),

        "Clustering configuration": (
            list(table.clustering_fields or [])
            == ["source_period", "manifest_sha256"]
        ),

        "No time partitioning": (
            table.time_partitioning is None
        ),

        "No range partitioning": (
            table.range_partitioning is None
        ),

        "No table expiration": (
            table.expires is None
        ),

        "Project label": (
            (table.labels or {}).get("project")
            == "nyc-taxi-intelligence"
        ),
    }

    print("\nAUDIT TABLE VALIDATION")
    print("-" * 90)

    for name, passed in checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<45}{status}")

    if not all(checks.values()):

        raise RuntimeError(
            "Audit table configuration mismatch. "
            "No automatic replacement attempted."
        )

    return checks


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Create and validate the warehouse "
            "publication audit table."
        )
    )

    parser.add_argument(
        "--apply",
        action="store_true",
    )

    args = parser.parse_args()

    config = load_config()

    project_id = config.project_id
    region = config.region

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = f"{project_id}.{dataset_name}"

    table_id = (
        f"{dataset_id}.{AUDIT_TABLE_NAME}"
    )

    print("=" * 90)

    print(
        "NYC TAXI INTELLIGENCE - "
        "WAREHOUSE PUBLICATION AUDIT SETUP"
    )

    print("=" * 90)

    print(f"Project: {project_id}")
    print(f"Region: {region}")
    print(f"Audit table: {table_id}")

    print(
        "Mode: "
        + ("APPLY" if args.apply else "DRY RUN")
    )

    client = bigquery.Client(
        project=project_id,
        location=region,
    )

    dataset = client.get_dataset(dataset_id)

    if dataset.location.lower() != region.lower():

        raise RuntimeError(
            "Dataset location mismatch"
        )

    print("\nDataset location: PASSED")

    print("\nAUDIT TABLE SCHEMA")
    print("-" * 90)

    for index, field in enumerate(
        AUDIT_SCHEMA,
        start=1,
    ):

        print(
            f"{index:<5}"
            f"{field.name:<38}"
            f"{field.field_type:<15}"
            f"{field.mode}"
        )

    try:

        existing = client.get_table(table_id)

    except NotFound:

        existing = None

    if existing is not None:

        print("\nAudit table already exists.")

        validate_audit_table(existing)

        print(
            f"Existing audit records: "
            f"{existing.num_rows:,}"
        )

        status = "EXISTING TABLE VERIFIED"

    elif not args.apply:

        print("\nAudit table does not exist.")

        print(
            "Dry run completed. "
            "No cloud resources modified."
        )

        status = "DRY RUN SUCCESS"

    else:

        print("\nCreating publication audit table...")

        desired = build_audit_table(table_id)

        try:

            client.create_table(
                desired,
                exists_ok=False,
            )

        except Conflict:

            print(
                "Audit table created by another "
                "process. Verifying configuration."
            )

        created = client.get_table(table_id)

        validate_audit_table(created)

        print(
            f"Current audit records: "
            f"{created.num_rows:,}"
        )

        status = "TABLE VERIFIED"

    print("\n" + "=" * 90)

    print(f"AUDIT TABLE SETUP: {status}")

    print("=" * 90)

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
