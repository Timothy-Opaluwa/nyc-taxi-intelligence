"""Atomically publish validated silver data into BigQuery."""

import argparse
import json
import time
import uuid

from datetime import date
from pathlib import Path

from google.cloud import bigquery
from google.cloud import storage

from ingestion.config import load_config

from warehouse.create_tables import (
    validate_table,
    schema_signature,
)

from warehouse.create_audit_table import (
    AUDIT_TABLE_NAME,
    validate_audit_table,
)

from warehouse.source_manifest import (
    get_verified_source,
    parse_period,
)

from warehouse.recover_staging import (
    validate_staging_name,
    verify_staging_metadata,
    verify_original_load_job,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

MAXIMUM_BYTES_BILLED = 10 * 1024**3


def load_validation_report(period):

    path = (
        PROJECT_ROOT
        / "reports"
        / f"staging_validation_{period}.json"
    )

    if not path.exists():

        raise RuntimeError(
            f"Missing staging validation report: {path}"
        )

    report = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    if report.get("status") != "success":

        raise RuntimeError(
            "Staging validation was not successful"
        )

    if report.get("period") != period:

        raise RuntimeError(
            "Validation report period mismatch"
        )

    return report


def verify_report(report, source, table_id):

    expected = {
        "period": source["period"],
        "processing_run_id": source["run_id"],
        "manifest_sha256": source["manifest_sha256"],
        "schema_sha256": source["schema_sha256"],
        "expected_rows": source["silver_rows"],
        "staging_table_id": table_id,
        "verified_files": source["file_count"],
    }

    for key, value in expected.items():

        if report.get(key) != value:

            raise RuntimeError(
                f"Validation report mismatch: {key}"
            )

    validation = report["validation"]

    expected_counts = {
        "total_rows": source["silver_rows"],
        "accepted_rows": source["accepted_rows"],
        "flagged_rows": source["flagged_rows"],
        "invalid_status_rows": 0,
        "incorrect_period_rows": 0,
        "missing_timestamp_rows": 0,
        "invalid_fingerprint_rows": 0,
        "missing_lineage_rows": 0,
        "rejection_reason_rows": 0,
        "inconsistent_pickup_date_rows": 0,
    }

    for key, value in expected_counts.items():

        if validation.get(key) != value:

            raise RuntimeError(
                f"Invalid validation result: {key}"
            )

    return validation


def get_publication_history(
    client,
    audit_table_id,
    period,
):

    query = f"""
        SELECT *
        FROM `{audit_table_id}`
        WHERE source_period = @period
          AND status = 'SUCCESS'
        ORDER BY published_at DESC
        LIMIT 1
    """

    config = bigquery.QueryJobConfig(
        maximum_bytes_billed=104857600,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "period", "STRING", period
            ),
        ],
    )

    rows = list(
        client.query(
            query,
            job_config=config,
        ).result()
    )

    return dict(rows[0].items()) if rows else None


def build_publication_sql(
    target_table_id,
    staging_table_id,
    audit_table_id,
    schema,
):

    columns = ", ".join(
        f"`{field.name}`"
        for field in schema
    )

    return f"""
        DECLARE deleted_count INT64 DEFAULT 0;
        DECLARE inserted_count INT64 DEFAULT 0;
        DECLARE published_count INT64 DEFAULT 0;

        BEGIN TRANSACTION;

        ASSERT (
            SELECT COUNT(*)
            FROM `{audit_table_id}`
            WHERE source_period = @period
              AND status = 'SUCCESS'
        ) = 0
        AS 'Source period already published';

        ASSERT (
            SELECT
                COUNT(*) = @expected_rows
                AND COUNTIF(
                    quality_status = 'ACCEPTED'
                ) = @accepted_rows
                AND COUNTIF(
                    quality_status = 'FLAGGED'
                ) = @flagged_rows
                AND COUNTIF(
                    source_period IS NULL
                    OR source_period != @period
                    OR pickup_date IS NULL
                    OR pickup_date < @minimum_date
                    OR pickup_date > @maximum_date
                    OR quality_status IS NULL
                    OR quality_status NOT IN (
                        'ACCEPTED', 'FLAGGED'
                    )
                ) = 0
            FROM `{staging_table_id}`
        )
        AS 'Staging data reconciliation failed';

        ASSERT (
            SELECT COUNT(*)
            FROM `{target_table_id}`
            WHERE pickup_date BETWEEN
                DATE '0001-01-01' AND DATE '9999-12-31'
              AND source_period = @period
        ) = 0
        AS 'Unexpected existing unaudited records';

        INSERT INTO `{target_table_id}` (
            {columns}
        )
        SELECT
            {columns}
        FROM `{staging_table_id}`;

        SET inserted_count = @@row_count;

        ASSERT inserted_count = @expected_rows
        AS 'Inserted row count mismatch';

        SET published_count = (
            SELECT COUNT(*)
            FROM `{target_table_id}`
            WHERE pickup_date BETWEEN
                @minimum_date AND @maximum_date
              AND source_period = @period
        );

        ASSERT published_count = @expected_rows
        AS 'Published row count mismatch';

        INSERT INTO `{audit_table_id}` (
            publication_id,
            source_period,
            processing_run_id,
            manifest_sha256,
            schema_sha256,
            staging_table_id,
            load_job_id,
            publication_job_id,
            expected_rows,
            deleted_rows,
            inserted_rows,
            accepted_rows,
            flagged_rows,
            outside_source_month_rows,
            minimum_pickup_date,
            maximum_pickup_date,
            status,
            published_at
        )
        VALUES (
            @publication_id,
            @period,
            @processing_run_id,
            @manifest_sha256,
            @schema_sha256,
            @staging_table_id,
            @load_job_id,
            @publication_job_id,
            @expected_rows,
            deleted_count,
            inserted_count,
            @accepted_rows,
            @flagged_rows,
            @outside_source_month_rows,
            @minimum_date,
            @maximum_date,
            'SUCCESS',
            CURRENT_TIMESTAMP()
        );

        COMMIT TRANSACTION;

        SELECT
            deleted_count AS deleted_rows,
            inserted_count AS inserted_rows,
            published_count AS published_rows;
    """


def verify_published_rows(
    client,
    target_table_id,
    source,
    minimum_date,
    maximum_date,
):

    query = f"""
        SELECT
            COUNT(*) AS total_rows,

            COUNTIF(
                quality_status = 'ACCEPTED'
            ) AS accepted_rows,

            COUNTIF(
                quality_status = 'FLAGGED'
            ) AS flagged_rows

        FROM `{target_table_id}`

        WHERE pickup_date BETWEEN
            @minimum_date AND @maximum_date
          AND source_period = @period
    """

    config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "period",
                "STRING",
                source["period"],
            ),
            bigquery.ScalarQueryParameter(
                "minimum_date",
                "DATE",
                minimum_date,
            ),
            bigquery.ScalarQueryParameter(
                "maximum_date",
                "DATE",
                maximum_date,
            ),
        ],
    )

    result = next(
        iter(
            client.query(
                query,
                job_config=config,
            ).result()
        )
    )

    checks = {
        "Published row count": (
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
    }

    print("\nWAREHOUSE RECONCILIATION")
    print("-" * 90)

    for name, passed in checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<45}{status}")

    print(f"Published rows: {result.total_rows:,}")
    print(f"Accepted rows: {result.accepted_rows:,}")
    print(f"Flagged rows: {result.flagged_rows:,}")

    if not all(checks.values()):

        raise RuntimeError(
            "Warehouse reconciliation failed"
        )

    return dict(result.items())


def verify_audit_record(history, source):

    expected = {
        "source_period": source["period"],
        "processing_run_id": source["run_id"],
        "manifest_sha256": source["manifest_sha256"],
        "schema_sha256": source["schema_sha256"],
        "expected_rows": source["silver_rows"],
        "inserted_rows": source["silver_rows"],
        "accepted_rows": source["accepted_rows"],
        "flagged_rows": source["flagged_rows"],
        "status": "SUCCESS",
    }

    for key, value in expected.items():

        if history.get(key) != value:

            raise RuntimeError(
                f"Audit record mismatch: {key}. "
                "Explicit revision or investigation required."
            )

    print("Publication audit record: PASSED")


def save_report(period, history, validation, status):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = (
        reports_dir
        / f"warehouse_publication_{period}.json"
    )

    report = {
        "status": status,
        "period": period,
        "publication": history,
        "validation": validation,
    }

    temporary_path = path.with_suffix(".json.tmp")

    temporary_path.write_text(
        json.dumps(
            report,
            indent=2,
            sort_keys=True,
            default=str,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def main():

    parser = argparse.ArgumentParser(
        description="Publish validated silver records."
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

    started = time.monotonic()

    period = parse_period(args.period)

    config = load_config()

    project_id = config.project_id
    region = config.region

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    dataset_id = f"{project_id}.{dataset_name}"

    target_table_id = (
        f"{dataset_id}.silver_yellow_trips"
    )

    audit_table_id = (
        f"{dataset_id}.{AUDIT_TABLE_NAME}"
    )

    print("=" * 90)
    print("NYC TAXI INTELLIGENCE - WAREHOUSE PUBLICATION")
    print("=" * 90)

    print(f"Period: {period}")
    print(f"Project: {project_id}")
    print(f"Region: {region}")
    print(f"Warehouse: {target_table_id}")
    print(f"Audit table: {audit_table_id}")

    print(
        "Mode: "
        + ("APPLY" if args.apply else "DRY RUN")
    )

    client = bigquery.Client(
        project=project_id,
        location=region,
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

    dataset = client.get_dataset(dataset_id)

    if dataset.location.lower() != region.lower():

        raise RuntimeError(
            "Warehouse dataset location mismatch"
        )

    target = client.get_table(target_table_id)

    validate_table(
        target,
        source["schema"],
    )

    audit = client.get_table(audit_table_id)

    validate_audit_table(audit)

    history = get_publication_history(
        client,
        audit_table_id,
        period,
    )

    if history is not None:

        print("\nSource period already published.")

        verify_audit_record(history, source)

        validation = verify_published_rows(
            client,
            target_table_id,
            source,
            history["minimum_pickup_date"],
            history["maximum_pickup_date"],
        )

        path = save_report(
            period,
            history,
            validation,
            "skipped",
        )

        print(f"Publication report: {path}")
        print("New warehouse rows inserted: 0")
        print("New audit records inserted: 0")
        print("WAREHOUSE PUBLICATION: SKIPPED")

        return 0

    report = load_validation_report(period)

    staging_table_id = report["staging_table_id"]

    staging_name = staging_table_id.split(".")[-1]

    validate_staging_name(
        staging_name,
        period,
    )

    if staging_table_id != (
        f"{dataset_id}.{staging_name}"
    ):

        raise RuntimeError(
            "Unexpected staging dataset"
        )

    validation = verify_report(
        report,
        source,
        staging_table_id,
    )

    staging = verify_staging_metadata(
        client,
        staging_table_id,
        source,
    )

    if schema_signature(
        staging.schema
    ) != schema_signature(
        source["schema"]
    ):

        raise RuntimeError(
            "Staging schema mismatch"
        )

    load_job = verify_original_load_job(
        client,
        staging,
        source,
        region,
    )

    if load_job.job_id != report["load_job_id"]:

        raise RuntimeError(
            "Validation report load job mismatch"
        )

    minimum_date = date.fromisoformat(
        validation["minimum_pickup_date"]
    )

    maximum_date = date.fromisoformat(
        validation["maximum_pickup_date"]
    )

    if minimum_date > maximum_date:

        raise RuntimeError(
            "Invalid pickup date range"
        )

    print("\nPUBLICATION PLAN")
    print("-" * 90)

    print(f"Staging table: {staging_table_id}")

    print(
        f"Expected rows: {source['silver_rows']:,}"
    )

    print(
        f"Accepted rows: {source['accepted_rows']:,}"
    )

    print(
        f"Flagged rows: {source['flagged_rows']:,}"
    )

    print(
        "Outside source month rows: "
        f"{validation['outside_source_month_rows']:,}"
    )

    print(f"Minimum pickup date: {minimum_date}")
    print(f"Maximum pickup date: {maximum_date}")

    print("Source manifest: PASSED")
    print("Staging validation report: PASSED")
    print("Original load job: PASSED")
    print("Staging schema: PASSED")
    print("Existing publication: NOT FOUND")

    if not args.apply:

        print("\nNo warehouse records modified.")
        print("No audit records inserted.")
        print("WAREHOUSE PUBLICATION: DRY RUN SUCCESS")

        return 0

    publication_id = str(uuid.uuid4())

    publication_job_id = (
        f"nyc_taxi_publish_"
        f"{period.replace('-', '')}_"
        f"{publication_id.replace('-', '')}"
    )

    sql = build_publication_sql(
        target_table_id,
        staging_table_id,
        audit_table_id,
        source["schema"],
    )

    parameter_values = [
        ("publication_id", "STRING", publication_id),
        ("period", "STRING", period),
        ("processing_run_id", "STRING", source["run_id"]),
        ("manifest_sha256", "STRING", source["manifest_sha256"]),
        ("schema_sha256", "STRING", source["schema_sha256"]),
        ("staging_table_id", "STRING", staging_table_id),
        ("load_job_id", "STRING", load_job.job_id),
        ("publication_job_id", "STRING", publication_job_id),
        ("expected_rows", "INT64", source["silver_rows"]),
        ("accepted_rows", "INT64", source["accepted_rows"]),
        ("flagged_rows", "INT64", source["flagged_rows"]),
        (
            "outside_source_month_rows",
            "INT64",
            validation["outside_source_month_rows"],
        ),
        ("minimum_date", "DATE", minimum_date),
        ("maximum_date", "DATE", maximum_date),
    ]

    query_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                name,
                field_type,
                value,
            )
            for name, field_type, value
            in parameter_values
        ],
    )

    print("\nExecuting atomic publication...")
    print(f"Publication ID: {publication_id}")
    print(f"Publication job ID: {publication_job_id}")

    try:

        job = client.query(
            sql,
            job_config=query_config,
            job_id=publication_job_id,
            job_retry=None,
            location=region,
        )

        result = next(
            iter(job.result(timeout=900))
        )

    except Exception:

        print("\nPublication did not return success.")

        print(
            "Inspect the BigQuery job and audit table "
            "before retrying."
        )

        print(
            "An uncommitted failed transaction "
            "is rolled back by BigQuery."
        )

        raise

    print("\nTRANSACTION RESULT")
    print("-" * 90)

    print(f"Deleted rows: {result.deleted_rows:,}")
    print(f"Inserted rows: {result.inserted_rows:,}")
    print(f"Published rows: {result.published_rows:,}")

    history = get_publication_history(
        client,
        audit_table_id,
        period,
    )

    if history is None:

        raise RuntimeError(
            "Publication audit record missing"
        )

    if history["publication_id"] != publication_id:

        raise RuntimeError(
            "Publication ID mismatch"
        )

    verify_audit_record(history, source)

    warehouse_validation = verify_published_rows(
        client,
        target_table_id,
        source,
        minimum_date,
        maximum_date,
    )

    path = save_report(
        period,
        history,
        warehouse_validation,
        "success",
    )

    print(f"\nPublication report: {path}")

    print(
        f"Duration: {time.monotonic() - started:.2f} seconds"
    )

    print("\n" + "=" * 90)
    print("WAREHOUSE PUBLICATION: SUCCESS")
    print("=" * 90)

    return 0


if __name__ == "__main__":

    raise SystemExit(main())
