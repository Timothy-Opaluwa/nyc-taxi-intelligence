"""Profile annual NYC Taxi bronze datasets using Apache Spark."""

import json
import os
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import storage
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, FloatType

from processing.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]

REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "bronze_profile_2024.json"
)

EXPECTED_ANNUAL_ROWS = 41_169_720

REQUIRED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]

FINANCIAL_COLUMNS = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]


def count_condition(condition, name):
    """Count records satisfying a condition."""

    return F.count(
        F.when(condition, F.lit(1))
    ).alias(name)


def load_manifest(bucket, year, month):
    """Load and verify an ingestion manifest."""

    period = f"{year}-{month:02d}"

    manifest_name = (
        f"metadata/ingestion/yellow/{period}.json"
    )

    manifest_blob = bucket.blob(manifest_name)

    manifest = json.loads(
        manifest_blob.download_as_bytes(
            timeout=60,
            checksum="crc32c",
        )
    )

    expected_filename = (
        f"yellow_tripdata_{period}.parquet"
    )

    expected_object = (
        f"bronze/yellow/year={year}/"
        f"month={month:02d}/{expected_filename}"
    )

    expected_fields = {
        "status": "success",
        "period": period,
        "bucket": bucket.name,
        "filename": expected_filename,
        "object_name": expected_object,
    }

    for field, expected in expected_fields.items():

        if manifest.get(field) != expected:

            raise RuntimeError(
                f"{period}: invalid manifest field {field}"
            )

    remote = bucket.get_blob(
        expected_object,
        timeout=60,
    )

    if remote is None:

        raise RuntimeError(
            f"{period}: bronze object is missing"
        )

    if int(remote.generation) != int(
        manifest["generation"]
    ):

        raise RuntimeError(
            f"{period}: bronze generation mismatch"
        )

    if int(remote.size) != manifest["size_bytes"]:

        raise RuntimeError(
            f"{period}: bronze size mismatch"
        )

    if (
        not remote.crc32c
        or remote.crc32c != manifest["crc32c"]
    ):

        raise RuntimeError(
            f"{period}: bronze CRC32C mismatch"
        )

    if (remote.metadata or {}).get(
        "sha256"
    ) != manifest["sha256"]:

        raise RuntimeError(
            f"{period}: bronze SHA256 metadata mismatch"
        )

    if (
        type(manifest["row_count"]) is not int
        or manifest["row_count"] <= 0
    ):

        raise RuntimeError(
            f"{period}: invalid manifest row count"
        )

    return manifest


def finite_value(column_name):
    """Return a numeric value only when it is finite."""

    column = F.col(column_name)

    valid = (
        column.isNotNull()
        & ~F.isnan(column)
        & (F.abs(column) != F.lit(float("inf")))
    )

    return F.when(valid, column)


def profile_month(spark, bucket, year, month):
    """Profile one manifest-approved bronze dataset."""

    started = time.perf_counter()

    period = f"{year}-{month:02d}"

    manifest = load_manifest(
        bucket,
        year,
        month,
    )

    source_path = (
        f"gs://{bucket.name}/"
        f"{manifest['object_name']}"
    )

    df = spark.read.parquet(source_path)

    missing_columns = sorted(
        set(REQUIRED_COLUMNS) - set(df.columns)
    )

    if missing_columns:

        raise RuntimeError(
            f"{period}: missing columns: "
            f"{missing_columns}"
        )

    schema = {
        field.name: field.dataType.simpleString()
        for field in df.schema.fields
    }

    for column in [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
    ]:

        if schema[column] != "timestamp_ntz":

            raise RuntimeError(
                f"{period}: unexpected timestamp type "
                f"for {column}: {schema[column]}"
            )

    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    distance = F.col("trip_distance")
    passenger = F.col("passenger_count")

    duration_seconds = F.timestamp_diff(
        "SECOND",
        pickup,
        dropoff,
    )

    aggregations = [
        F.count("*").alias("row_count"),

        F.min(pickup).alias("earliest_pickup"),
        F.max(pickup).alias("latest_pickup"),

        F.min(dropoff).alias("earliest_dropoff"),
        F.max(dropoff).alias("latest_dropoff"),

        count_condition(
            dropoff < pickup,
            "dropoff_before_pickup",
        ),

        count_condition(
            dropoff == pickup,
            "zero_duration",
        ),

        count_condition(
            duration_seconds > 86400,
            "duration_over_24_hours",
        ),

        count_condition(
            (F.year(pickup) != year)
            | (F.month(pickup) != month),
            "pickup_outside_source_month",
        ),

        count_condition(
            distance < 0,
            "negative_distance",
        ),

        count_condition(
            distance == 0,
            "zero_distance",
        ),

        count_condition(
            distance > 100,
            "distance_over_100_miles",
        ),

        count_condition(
            passenger < 0,
            "negative_passenger_count",
        ),

        count_condition(
            passenger == 0,
            "zero_passenger_count",
        ),

        count_condition(
            passenger > 6,
            "passenger_count_over_6",
        ),

        count_condition(
            ~F.col("PULocationID").between(1, 265),
            "pickup_location_outside_range",
        ),

        count_condition(
            ~F.col("DOLocationID").between(1, 265),
            "dropoff_location_outside_range",
        ),
    ]

    # Profile null values across every source column.
    for column in df.columns:

        aggregations.append(
            count_condition(
                F.col(column).isNull(),
                f"null__{column}",
            )
        )

    # Profile NaN and infinity in floating-point columns.
    for field in df.schema.fields:

        if isinstance(
            field.dataType,
            (DoubleType, FloatType),
        ):

            column = F.col(field.name)

            aggregations.append(
                count_condition(
                    F.isnan(column)
                    | (
                        F.abs(column)
                        == F.lit(float("inf"))
                    ),
                    f"nonfinite__{field.name}",
                )
            )

    # Profile negative financial values without removing them.
    for column in FINANCIAL_COLUMNS:

        aggregations.append(
            count_condition(
                finite_value(column) < 0,
                f"negative__{column}",
            )
        )

    # Numeric statistics exclude NaN and infinity.
    for column in [
        "trip_distance",
        *FINANCIAL_COLUMNS,
    ]:

        value = finite_value(column)

        aggregations.extend([
            F.min(value).alias(f"min__{column}"),
            F.max(value).alias(f"max__{column}"),
            F.avg(value).alias(f"avg__{column}"),
        ])

    # Execute one combined aggregation for this month.
    metrics = df.agg(
        *aggregations
    ).first().asDict()

    actual_rows = metrics["row_count"]
    expected_rows = manifest["row_count"]

    if actual_rows != expected_rows:

        raise RuntimeError(
            f"{period}: row count mismatch. "
            f"Expected {expected_rows:,}, "
            f"received {actual_rows:,}"
        )

    duration = time.perf_counter() - started

    result = {
        "period": period,
        "source_path": source_path,
        "source_generation": manifest["generation"],
        "expected_rows": expected_rows,
        "column_count": len(df.columns),
        "schema": schema,
        "metrics": metrics,
        "duration_seconds": round(duration, 3),
        "status": "success",
    }

    print(
        f"{period} | "
        f"{actual_rows:>12,} rows | "
        f"{len(df.columns):>2} columns | "
        f"{duration:>7.2f}s | VERIFIED",
        flush=True,
    )

    return result


def summarize_profiles(profiles):
    """Combine monthly anomaly counts into annual totals."""

    totals = {}

    excluded_prefixes = (
        "min__",
        "max__",
        "avg__",
    )

    for profile in profiles:

        for name, value in profile["metrics"].items():

            if name.startswith(excluded_prefixes):
                continue

            if type(value) is int:

                totals[name] = (
                    totals.get(name, 0) + value
                )

    return totals


def detect_schema_drift(profiles):
    """Compare monthly schemas against January."""

    baseline = profiles[0]["schema"]

    differences = []

    for profile in profiles[1:]:

        current = profile["schema"]

        added = sorted(
            set(current) - set(baseline)
        )

        removed = sorted(
            set(baseline) - set(current)
        )

        changed = {
            column: {
                "baseline": baseline[column],
                "current": current[column],
            }
            for column in sorted(
                set(baseline) & set(current)
            )
            if baseline[column] != current[column]
        }

        if added or removed or changed:

            differences.append({
                "period": profile["period"],
                "added_columns": added,
                "removed_columns": removed,
                "changed_types": changed,
            })

    return differences


def save_report(report):
    """Save the profiling report using atomic replacement."""

    REPORT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = REPORT_PATH.with_suffix(
        ".json.tmp"
    )

    try:

        temporary_path.write_text(
            json.dumps(
                report,
                indent=2,
                default=str,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        temporary_path.replace(REPORT_PATH)

    finally:

        temporary_path.unlink(missing_ok=True)


def main():

    started = time.perf_counter()

    project_id = os.environ["GOOGLE_CLOUD_PROJECT"]
    bucket_name = os.environ["GCS_BUCKET_NAME"]

    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    spark = create_spark_session(
        app_name="NYC Taxi Intelligence - Bronze Profiling",
        enable_gcs=True,
        enable_bigquery=False,
    )

    profiles = []

    print("=" * 85)
    print("NYC TAXI INTELLIGENCE - ANNUAL BRONZE PROFILING")
    print("=" * 85)

    try:

        for month in range(1, 13):

            profile = profile_month(
                spark,
                bucket,
                2024,
                month,
            )

            profiles.append(profile)

        totals = summarize_profiles(profiles)

        schema_drift = detect_schema_drift(
            profiles
        )

        total_rows = totals["row_count"]

        if total_rows != EXPECTED_ANNUAL_ROWS:

            raise RuntimeError(
                "Annual row reconciliation failed"
            )

        duration = time.perf_counter() - started

        report = {
            "profiled_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "year": 2024,
            "bucket": bucket_name,
            "spark_version": spark.version,
            "expected_files": 12,
            "profiled_files": len(profiles),
            "expected_rows": EXPECTED_ANNUAL_ROWS,
            "actual_rows": total_rows,
            "schema_drift": schema_drift,
            "annual_metrics": totals,
            "monthly_profiles": profiles,
            "duration_seconds": round(duration, 3),
            "status": "success",
        }

        save_report(report)

        print("\n" + "=" * 85)
        print("ANNUAL PROFILING SUMMARY")
        print("=" * 85)

        print(f"Profiled files: {len(profiles)}")
        print(f"Expected rows: {EXPECTED_ANNUAL_ROWS:,}")
        print(f"Actual rows: {total_rows:,}")
        print(f"Schema drift months: {len(schema_drift)}")

        print("\nDATA QUALITY OBSERVATIONS")
        print("-" * 85)

        for name, value in totals.items():

            if name == "row_count":
                continue

            percentage = (
                value / total_rows * 100
            )

            print(
                f"{name:<48}"
                f"{value:>14,}"
                f"{percentage:>11.4f}%"
            )

        print("\nSCHEMA DRIFT DETAILS")
        print("-" * 85)

        if schema_drift:

            print(
                json.dumps(
                    schema_drift,
                    indent=2,
                )
            )

        else:

            print("No schema drift detected.")

        print("\n" + "-" * 85)
        print(f"Duration: {duration:.2f} seconds")
        print(f"Report: {REPORT_PATH}")
        print("Annual row reconciliation: PASSED")
        print("BRONZE PROFILING: SUCCESS")
        print("=" * 85)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()