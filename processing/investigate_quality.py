"""Investigate relationships between bronze data quality anomalies."""

import json
import os
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import storage
from pyspark.sql import functions as F
from pyspark import StorageLevel

from processing.spark_session import create_spark_session
from processing.profile_bronze import (
    load_manifest,
    FINANCIAL_COLUMNS,
    EXPECTED_ANNUAL_ROWS,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]

REPORT_PATH = (
    PROJECT_ROOT
    / "reports"
    / "bronze_quality_investigation_2024.json"
)

OPTIONAL_COLUMNS = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee",
]


def count_condition(condition, name):
    """Count records matching a condition."""

    return F.count(
        F.when(condition, 1)
    ).alias(name)


def combine_conditions(conditions, operator="or"):
    """Combine multiple Spark boolean expressions."""

    result = F.lit(operator == "and")

    for condition in conditions:

        if operator == "and":
            result = result & condition
        else:
            result = result | condition

    return result


def investigate_month(spark, bucket, year, month):
    """Investigate one manifest-approved monthly dataset."""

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

    # Reuse the monthly dataset across multiple operations.
    # Spill cached partitions to disk when necessary.
    df.persist(StorageLevel.MEMORY_AND_DISK)

    try:

        row_count = df.count()

        if row_count != manifest["row_count"]:

            raise RuntimeError(
                f"{period}: source row count mismatch"
            )

        pickup = F.col("tpep_pickup_datetime")
        dropoff = F.col("tpep_dropoff_datetime")

        distance = F.col("trip_distance")
        fare = F.col("fare_amount")
        total = F.col("total_amount")
        passenger = F.col("passenger_count")

        duration = F.timestamp_diff(
            "SECOND",
            pickup,
            dropoff,
        )

        null_conditions = [
            F.col(column).isNull()
            for column in OPTIONAL_COLUMNS
        ]

        all_optional_null = combine_conditions(
            null_conditions,
            operator="and",
        )

        any_optional_null = combine_conditions(
            null_conditions,
            operator="or",
        )

        any_negative_financial = combine_conditions([
            F.col(column) < 0
            for column in FINANCIAL_COLUMNS
        ])

        # Investigate overlapping quality observations.
        metrics = df.agg(

            count_condition(
                all_optional_null,
                "all_five_optional_null",
            ),

            count_condition(
                any_optional_null,
                "any_optional_null",
            ),

            count_condition(
                any_optional_null
                & ~all_optional_null,
                "partial_optional_null",
            ),

            count_condition(
                any_negative_financial,
                "any_negative_financial",
            ),

            count_condition(
                (fare < 0) & (total < 0),
                "negative_fare_and_total",
            ),

            count_condition(
                (fare < 0) & (total >= 0),
                "negative_fare_nonnegative_total",
            ),

            count_condition(
                (fare >= 0) & (total < 0),
                "nonnegative_fare_negative_total",
            ),

            count_condition(
                (distance == 0) & (total < 0),
                "zero_distance_negative_total",
            ),

            count_condition(
                (distance == 0) & (total > 0),
                "zero_distance_positive_total",
            ),

            count_condition(
                (distance == 0) & (total == 0),
                "zero_distance_zero_total",
            ),

            count_condition(
                (distance == 0) & (duration == 0),
                "zero_distance_and_duration",
            ),

            count_condition(
                (passenger == 0) & (total < 0),
                "zero_passengers_negative_total",
            ),

            count_condition(
                dropoff < pickup,
                "dropoff_before_pickup",
            ),

            count_condition(
                (dropoff < pickup)
                & (F.to_date(pickup) == F.lit("2024-11-03").cast("date"))
                & (F.to_date(dropoff) == F.lit("2024-11-03").cast("date"))
                & (F.hour(pickup) == 1)
                & (F.hour(dropoff) == 1),
                "possible_dst_fallback_records",
            ),

            count_condition(
                (F.year(pickup) != year)
                | (F.month(pickup) != month),
                "pickup_outside_source_month",
            ),

            F.min(distance).alias("min_distance"),
            F.max(distance).alias("max_distance"),

            F.min(duration).alias("min_duration_seconds"),
            F.max(duration).alias("max_duration_seconds"),

            F.min(fare).alias("min_fare"),
            F.max(fare).alias("max_fare"),

            F.min(total).alias("min_total"),
            F.max(total).alias("max_total"),

            F.min(passenger).alias("min_passengers"),
            F.max(passenger).alias("max_passengers"),

        ).first().asDict()

        # Investigate missing values by vendor and payment type.
        vendor_payment = (
            df.groupBy(
                "VendorID",
                "payment_type",
            )
            .agg(
                F.count("*").alias("records"),

                count_condition(
                    all_optional_null,
                    "all_optional_null",
                ),

                count_condition(
                    total < 0,
                    "negative_total",
                ),

                count_condition(
                    distance == 0,
                    "zero_distance",
                ),
            )
            .orderBy(
                "VendorID",
                "payment_type",
            )
            .collect()
        )

        vendor_payment = [
            row.asDict()
            for row in vendor_payment
        ]

        # Examine exact duplicate groups across all source columns.
        duplicate_groups = (
            df.groupBy(*df.columns)
            .count()
            .filter(F.col("count") > 1)
        )

        duplicate_metrics = duplicate_groups.agg(

            F.count("*").alias(
                "duplicate_groups"
            ),

            F.coalesce(
                F.sum("count"),
                F.lit(0),
            ).alias(
                "records_in_duplicate_groups"
            ),

            F.coalesce(
                F.sum(F.col("count") - 1),
                F.lit(0),
            ).alias(
                "excess_duplicate_records"
            ),

            F.coalesce(
                F.max("count"),
                F.lit(0),
            ).alias(
                "largest_duplicate_group"
            ),

        ).first().asDict()

        elapsed = time.perf_counter() - started

        result = {
            "period": period,
            "source_generation": manifest["generation"],
            "row_count": row_count,
            "metrics": metrics,
            "vendor_payment": vendor_payment,
            "duplicates": duplicate_metrics,
            "duration_seconds": round(elapsed, 3),
        }

        print(
            f"{period} | "
            f"{row_count:>12,} rows | "
            f"Duplicate excess: "
            f"{duplicate_metrics['excess_duplicate_records']:>8,} | "
            f"{elapsed:>7.2f}s",
            flush=True,
        )

        return result

    finally:

        df.unpersist(blocking=True)


def summarize_results(results):
    """Combine monthly observations into annual statistics."""

    totals = {
        "row_count": 0,
        "duplicate_groups": 0,
        "records_in_duplicate_groups": 0,
        "excess_duplicate_records": 0,
        "largest_duplicate_group": 0,
    }

    vendor_payment = {}

    for result in results:

        totals["row_count"] += result["row_count"]

        for name, value in result["metrics"].items():

            if name.startswith("min_"):

                if value is not None:

                    totals[name] = min(
                        totals.get(name, value),
                        value,
                    )

            elif name.startswith("max_"):

                if value is not None:

                    totals[name] = max(
                        totals.get(name, value),
                        value,
                    )

            else:

                totals[name] = (
                    totals.get(name, 0) + value
                )

        for name, value in result["duplicates"].items():

            if name == "largest_duplicate_group":

                totals[name] = max(
                    totals[name],
                    value,
                )

            else:

                totals[name] += value

        for row in result["vendor_payment"]:

            key = (
                row["VendorID"],
                row["payment_type"],
            )

            if key not in vendor_payment:

                vendor_payment[key] = {
                    "VendorID": row["VendorID"],
                    "payment_type": row["payment_type"],
                    "records": 0,
                    "all_optional_null": 0,
                    "negative_total": 0,
                    "zero_distance": 0,
                }

            for name in [
                "records",
                "all_optional_null",
                "negative_total",
                "zero_distance",
            ]:

                vendor_payment[key][name] += row[name]

    return totals, list(vendor_payment.values())


def save_report(report):
    """Persist the investigation results."""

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
        app_name="NYC Taxi Intelligence - Quality Investigation",
        enable_gcs=True,
        enable_bigquery=False,
    )

    results = []

    print("=" * 90)
    print("NYC TAXI INTELLIGENCE - ADVANCED QUALITY INVESTIGATION")
    print("=" * 90)

    try:

        for month in range(1, 13):

            results.append(
                investigate_month(
                    spark,
                    bucket,
                    2024,
                    month,
                )
            )

        totals, vendor_payment = summarize_results(
            results
        )

        if totals["row_count"] != EXPECTED_ANNUAL_ROWS:

            raise RuntimeError(
                "Annual row reconciliation failed"
            )

        if sum(
            row["records"]
            for row in vendor_payment
        ) != totals["row_count"]:

            raise RuntimeError(
                "Vendor/payment reconciliation failed"
            )

        if (
            totals["records_in_duplicate_groups"]
            - totals["duplicate_groups"]
            != totals["excess_duplicate_records"]
        ):

            raise RuntimeError(
                "Duplicate count reconciliation failed"
            )

        if (
            totals["all_five_optional_null"]
            + totals["partial_optional_null"]
            != totals["any_optional_null"]
        ):

            raise RuntimeError(
                "Missing-value reconciliation failed"
            )

        elapsed = time.perf_counter() - started

        report = {
            "investigated_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "year": 2024,
            "bucket": bucket_name,
            "duplicate_scope": "within_monthly_source_file",
            "expected_rows": EXPECTED_ANNUAL_ROWS,
            "actual_rows": totals["row_count"],
            "annual_metrics": totals,
            "vendor_payment_summary": vendor_payment,
            "monthly_results": results,
            "duration_seconds": round(elapsed, 3),
            "status": "success",
        }

        save_report(report)

        print("\n" + "=" * 90)
        print("ANNUAL QUALITY INVESTIGATION SUMMARY")
        print("=" * 90)

        for name, value in totals.items():

            if isinstance(value, (int, float)):

                print(
                    f"{name:<48} {value:>20,}"
                )

            else:

                print(f"{name:<48} {value}")

        print("\nVENDOR AND PAYMENT TYPE ANALYSIS")
        print("-" * 90)

        print(
            f"{'Vendor':<10}"
            f"{'Payment':<10}"
            f"{'Records':>15}"
            f"{'Optional null':>17}"
            f"{'Negative total':>18}"
            f"{'Zero distance':>17}"
        )

        for row in vendor_payment:

            print(
                f"{str(row['VendorID']):<10}"
                f"{str(row['payment_type']):<10}"
                f"{row['records']:>15,}"
                f"{row['all_optional_null']:>17,}"
                f"{row['negative_total']:>18,}"
                f"{row['zero_distance']:>17,}"
            )

        print("-" * 90)
        print(f"Duration: {elapsed:.2f} seconds")
        print(f"Report: {REPORT_PATH}")
        print("Annual row reconciliation: PASSED")
        print("Vendor/payment reconciliation: PASSED")
        print("Duplicate count reconciliation: PASSED")
        print("Missing-value reconciliation: PASSED")
        print("QUALITY INVESTIGATION: SUCCESS")
        print("=" * 90)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()