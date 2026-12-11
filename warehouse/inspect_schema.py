"""Inspect and compare published monthly silver schemas."""

import json
from collections import Counter

from google.cloud import storage

from ingestion.config import load_config


EXPECTED_MONTHS = 12
EXPECTED_COLUMNS = 59
EXPECTED_SILVER_ROWS = 41_169_146


def load_processing_manifest(bucket, period):

    object_name = (
        f"metadata/processing/yellow/{period}.json"
    )

    blob = bucket.blob(object_name)

    manifest = json.loads(
        blob.download_as_bytes(
            timeout=60,
            checksum="crc32c",
        )
    )

    if manifest.get("status") != "success":

        raise RuntimeError(
            f"{period}: manifest is not successful"
        )

    if manifest.get("period") != period:

        raise RuntimeError(
            f"{period}: manifest period mismatch"
        )

    return manifest


def normalize_schema(schema):

    return [
        {
            "name": field["name"],
            "type": field["type"],
        }
        for field in schema["fields"]
    ]


def format_data_type(data_type):

    if isinstance(data_type, str):

        return data_type

    if data_type.get("type") == "array":

        element_type = format_data_type(
            data_type["elementType"]
        )

        return f"array<{element_type}>"

    return json.dumps(
        data_type,
        sort_keys=True,
    )


def main():

    config = load_config()

    client = storage.Client(
        project=config.project_id
    )

    bucket = client.bucket(
        config.bucket_name
    )

    reference_schema = None

    total_rows = 0

    verified_months = 0

    schema_drift = []

    print("=" * 90)

    print(
        "NYC TAXI INTELLIGENCE - "
        "ANNUAL SILVER SCHEMA INSPECTION"
    )

    print("=" * 90)

    print(f"Project: {config.project_id}")

    print(f"Bucket: {config.bucket_name}")

    print("\nMONTHLY SCHEMA VERIFICATION")

    print("-" * 90)

    for month in range(1, 13):

        period = f"2024-{month:02d}"

        manifest = load_processing_manifest(
            bucket,
            period,
        )

        silver = manifest["silver"]

        schema = normalize_schema(
            silver["schema"]
        )

        row_count = silver["row_count"]

        total_rows += row_count

        verified_months += 1

        if reference_schema is None:

            reference_schema = schema

        if schema != reference_schema:

            schema_drift.append(period)

            status = "SCHEMA DRIFT"

        else:

            status = "PASSED"

        print(
            f"{period} | "
            f"Columns: {len(schema):>3} | "
            f"Rows: {row_count:>12,} | "
            f"{status}"
        )

    print("\nCOMPLETE SILVER SCHEMA")

    print("-" * 90)

    print(
        f"{'No.':<6}"
        f"{'Column name':<45}"
        f"{'Spark data type':<30}"
    )

    print("-" * 90)

    type_counts = Counter()

    for index, field in enumerate(
        reference_schema,
        start=1,
    ):

        data_type = format_data_type(
            field["type"]
        )

        type_counts[data_type] += 1

        print(
            f"{index:<6}"
            f"{field['name']:<45}"
            f"{data_type:<30}"
        )

    print("\nDATA TYPE DISTRIBUTION")

    print("-" * 90)

    for data_type, count in sorted(
        type_counts.items()
    ):

        print(
            f"{data_type:<35}"
            f"{count:>5}"
        )

    print("\nREQUIRED WAREHOUSE COLUMNS")

    print("-" * 90)

    required_columns = {
        "pickup_date": "date",
        "pickup_datetime": "timestamp_ntz",
        "dropoff_datetime": "timestamp_ntz",
        "source_period": "string",
        "record_fingerprint": "string",
        "quality_status": "string",
        "fare_amount": "decimal(18,2)",
        "total_amount": "decimal(18,2)",
    }

    schema_lookup = {
        field["name"]: format_data_type(
            field["type"]
        )
        for field in reference_schema
    }

    required_columns_valid = True

    for column, expected_type in (
        required_columns.items()
    ):

        actual_type = schema_lookup.get(
            column
        )

        passed = (
            actual_type == expected_type
        )

        if not passed:

            required_columns_valid = False

        status = (
            "PASSED" if passed else "FAILED"
        )

        print(
            f"{column:<35}"
            f"{str(actual_type):<25}"
            f"{status}"
        )

    checks = {
        "Monthly completeness": (
            verified_months == EXPECTED_MONTHS
        ),
        "Expected column count": (
            len(reference_schema)
            == EXPECTED_COLUMNS
        ),
        "Annual silver row count": (
            total_rows == EXPECTED_SILVER_ROWS
        ),
        "Schema consistency": (
            len(schema_drift) == 0
        ),
        "Required warehouse columns": (
            required_columns_valid
        ),
    }

    print("\n" + "=" * 90)

    print("SCHEMA INSPECTION SUMMARY")

    print("=" * 90)

    print(
        f"Verified months: {verified_months}"
    )

    print(
        f"Silver columns: "
        f"{len(reference_schema)}"
    )

    print(
        f"Annual silver rows: {total_rows:,}"
    )

    print(
        f"Schema drift months: "
        f"{len(schema_drift)}"
    )

    for name, passed in checks.items():

        status = (
            "PASSED" if passed else "FAILED"
        )

        print(
            f"{name:<40}{status}"
        )

    success = all(checks.values())

    print("-" * 90)

    print(
        "SILVER SCHEMA INSPECTION: "
        + ("SUCCESS" if success else "FAILED")
    )

    print("=" * 90)

    return 0 if success else 1


if __name__ == "__main__":

    raise SystemExit(main())
