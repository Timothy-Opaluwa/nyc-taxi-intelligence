"""Load verified silver Parquet files into BigQuery staging."""

import argparse
import time
import uuid

from datetime import datetime, timedelta, timezone

from google.cloud import bigquery
from google.cloud import storage

from ingestion.config import load_config

from warehouse.create_tables import (
    schema_signature,
    validate_table,
)

from warehouse.source_manifest import (
    get_verified_source,
    parse_period,
)


STAGING_EXPIRATION_HOURS = 24

MAXIMUM_BYTES_BILLED = 2 * 1024**3


def create_staging_table(
    client,
    table_id,
    schema,
):

    table = bigquery.Table(
        table_id,
        schema=schema,
    )

    table.description = (
        "Temporary staging table for verified "
        "NYC taxi silver data."
    )

    table.expires = (
        datetime.now(timezone.utc)
        + timedelta(
            hours=STAGING_EXPIRATION_HOURS
        )
    )

    table.labels = {
        "project": "nyc-taxi-intelligence",
        "layer": "staging",
        "environment": "dev",
    }

    return client.create_table(
        table,
        exists_ok=False,
    )


def load_parquet_files(
    client,
    table_id,
    source,
    region,
    job_id,
):

    parquet_options = bigquery.ParquetOptions()

    parquet_options.enable_list_inference = True

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        schema=source["schema"],
        create_disposition=(
            bigquery.CreateDisposition.CREATE_NEVER
        ),
        write_disposition=(
            bigquery.WriteDisposition.WRITE_EMPTY
        ),
        parquet_options=parquet_options,
        max_bad_records=0,
        ignore_unknown_values=False,
    )

    job_config.labels = {
        "project": "nyc-taxi-intelligence",
        "operation": "staging-load",
    }

    job = client.load_table_from_uri(
        source["source_uris"],
        table_id,
        job_config=job_config,
        location=region,
        job_id=job_id,
    )

    print(f"BigQuery load job: {job.job_id}")

    job.result(timeout=900)

    if job.errors:

        raise RuntimeError(
            f"BigQuery load errors: {job.errors}"
        )

    if job.output_rows != source["silver_rows"]:

        raise RuntimeError(
            f"Load job row count mismatch: "
            f"{job.output_rows} != "
            f"{source['silver_rows']}"
        )

    return job


def validate_staging(
    client,
    table_id,
    source,
):

    table = client.get_table(table_id)

    if schema_signature(
        table.schema
    ) != schema_signature(
        source["schema"]
    ):

        raise RuntimeError(
            "Staging schema mismatch"
        )

    if table.num_rows != source["silver_rows"]:

        raise RuntimeError(
            "Staging table row count mismatch"
        )

    query = f"""
        SELECT
            COUNT(*) AS total_rows,

            COUNTIF(
                quality_status = 'ACCEPTED'
            ) AS accepted_rows,

            COUNTIF(
                quality_status = 'FLAGGED'
            ) AS flagged_rows,

            COUNTIF(
                quality_status IS NULL
                OR quality_status NOT IN (
                    'ACCEPTED', 'FLAGGED'
                )
            ) AS invalid_status_rows,

            COUNTIF(
                source_period IS NULL
                OR source_period != @period
            ) AS incorrect_period_rows,

            COUNTIF(
                pickup_date IS NULL
                OR pickup_datetime IS NULL
                OR dropoff_datetime IS NULL
            ) AS missing_timestamp_rows,

            COUNTIF(
                record_fingerprint IS NULL
                OR NOT REGEXP_CONTAINS(
                    record_fingerprint,
                    r'^[0-9a-f]{{64}}$'
                )
            ) AS invalid_fingerprint_rows,

            COUNTIF(
                source_object_uri IS NULL
                OR source_generation IS NULL
                OR source_sha256 IS NULL
                OR source_ingestion_run_id IS NULL
                OR transformation_version IS NULL
            ) AS missing_lineage_rows,

            COUNTIF(
                ARRAY_LENGTH(rejection_reasons) > 0
            ) AS rejection_reason_rows,

            COUNTIF(
                pickup_date != DATE(pickup_datetime)
            ) AS inconsistent_pickup_date_rows,

            COUNTIF(
                is_source_month_aligned IS FALSE
            ) AS outside_source_month_rows,

            MIN(pickup_date) AS minimum_pickup_date,

            MAX(pickup_date) AS maximum_pickup_date

        FROM `{table_id}`
    """

    query_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "period",
                "STRING",
                source["period"],
            )
        ],
    )

    job = client.query(
        query,
        job_config=query_config,
    )

    result = next(
        iter(job.result(timeout=600))
    )

    checks = {
        "Schema consistency": True,

        "Table row count": (
            table.num_rows
            == source["silver_rows"]
        ),

        "SQL row count": (
            result.total_rows
            == source["silver_rows"]
        ),

        "Accepted row reconciliation": (
            result.accepted_rows
            == source["accepted_rows"]
        ),

        "Flagged row reconciliation": (
            result.flagged_rows
            == source["flagged_rows"]
        ),

        "Valid quality statuses": (
            result.invalid_status_rows == 0
        ),

        "Source period consistency": (
            result.incorrect_period_rows == 0
        ),

        "Required timestamps": (
            result.missing_timestamp_rows == 0
        ),

        "Record fingerprints": (
            result.invalid_fingerprint_rows == 0
        ),

        "Source lineage": (
            result.missing_lineage_rows == 0
        ),

        "No rejected records": (
            result.rejection_reason_rows == 0
        ),

        "Pickup date consistency": (
            result.inconsistent_pickup_date_rows == 0
        ),
    }

    print("\nSTAGING DATA VALIDATION")

    print("-" * 90)

    for name, passed in checks.items():

        status = (
            "PASSED" if passed else "FAILED"
        )

        print(f"{name:<45}{status}")

    print("\nSTAGING DATA SUMMARY")

    print("-" * 90)

    print(
        f"Total rows: {result.total_rows:,}"
    )

    print(
        f"Accepted rows: {result.accepted_rows:,}"
    )

    print(
        f"Flagged rows: {result.flagged_rows:,}"
    )

    print(
        "Outside source month rows: "
        f"{result.outside_source_month_rows:,}"
    )

    print(
        "Minimum pickup date: "
        f"{result.minimum_pickup_date}"
    )

    print(
        "Maximum pickup date: "
        f"{result.maximum_pickup_date}"
    )

    print(
        f"Validation bytes processed: "
        f"{job.total_bytes_processed:,}"
    )

    print(
        f"Validation bytes billed: "
        f"{job.total_bytes_billed:,}"
    )

    if not all(checks.values()):

        raise RuntimeError(
            "Staging validation failed. "
            "Warehouse publication prohibited."
        )

    return dict(result.items())


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Validate and load a published "
            "silver source into BigQuery staging."
        )
    )

    parser.add_argument(
        "--period",
        required=True,
    )

    parser.add_argument(
        "--apply",
        action="store_true",
    )

    args = parser.parse_args()

    period = parse_period(args.period)

    started = time.monotonic()

    config = load_config()

    project_id = config.project_id

    region = config.region

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = (
        f"{project_id}.{dataset_name}"
    )

    target_table_id = (
        f"{dataset_id}.silver_yellow_trips"
    )

    print("=" * 90)

    print(
        "NYC TAXI INTELLIGENCE - "
        "BIGQUERY STAGING LOAD"
    )

    print("=" * 90)

    print(f"Period: {period}")

    print(f"Project: {project_id}")

    print(f"Region: {region}")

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

    source = get_verified_source(
        bucket,
        period,
    )

    print("\nPUBLISHED SOURCE VERIFICATION")

    print("-" * 90)

    print(
        f"Processing run ID: {source['run_id']}"
    )

    print(
        f"Manifest SHA256: "
        f"{source['manifest_sha256']}"
    )

    print(
        f"Schema SHA256: "
        f"{source['schema_sha256']}"
    )

    print(
        f"Expected silver rows: "
        f"{source['silver_rows']:,}"
    )

    print(
        f"Accepted rows: "
        f"{source['accepted_rows']:,}"
    )

    print(
        f"Flagged rows: "
        f"{source['flagged_rows']:,}"
    )

    print(
        f"Verified files: "
        f"{source['verified_files']}"
        f"/{source['file_count']}"
    )

    print(
        f"Source size: "
        f"{source['size_bytes'] / 1024**2:.2f} MiB"
    )

    print("\nEXACT SOURCE FILES")

    print("-" * 90)

    for uri in source["source_uris"]:

        print(uri)

    client = bigquery.Client(
        project=project_id,
        location=region,
    )

    dataset = client.get_dataset(dataset_id)

    if dataset.location.lower() != region.lower():

        raise RuntimeError(
            "Warehouse dataset location mismatch"
        )

    target = client.get_table(
        target_table_id
    )

    validate_table(
        target,
        source["schema"],
    )

    if not args.apply:

        print("\nNo staging table created.")

        print("No data loaded.")

        print("Warehouse unchanged.")

        print("\nSTAGING LOAD: DRY RUN SUCCESS")

        return 0

    attempt_id = uuid.uuid4().hex

    period_suffix = period.replace("-", "")

    staging_table_id = (
        f"{dataset_id}."
        f"stg_yellow_{period_suffix}_{attempt_id}"
    )

    load_job_id = (
        f"nyc_taxi_load_"
        f"{period_suffix}_{attempt_id}"
    )

    print(
        f"\nStaging table: {staging_table_id}"
    )

    try:

        create_staging_table(
            client,
            staging_table_id,
            source["schema"],
        )

        job = load_parquet_files(
            client,
            staging_table_id,
            source,
            region,
            load_job_id,
        )

        print(
            f"Loaded rows: {job.output_rows:,}"
        )

        validate_staging(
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
                "Source manifest changed during loading"
            )

        print("\nSource re-verification: PASSED")

        print(
            f"Staging table retained: "
            f"{staging_table_id}"
        )

        print(
            "Automatic expiration: "
            f"{STAGING_EXPIRATION_HOURS} hours"
        )

        print(
            "Permanent warehouse unchanged."
        )

        duration = (
            time.monotonic() - started
        )

        print(
            f"Duration: {duration:.2f} seconds"
        )

        print("\n" + "=" * 90)

        print("STAGING LOAD: SUCCESS")

        print("=" * 90)

        return 0

    except Exception:

        print("\nSTAGING LOAD: FAILED")

        print(
            "No permanent warehouse "
            "publication attempted."
        )

        print(
            "Any created staging table "
            "will expire automatically."
        )

        raise


if __name__ == "__main__":

    raise SystemExit(main())
