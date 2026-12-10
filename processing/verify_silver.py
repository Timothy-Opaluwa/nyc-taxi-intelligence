"""Verify silver transformations using real January bronze data."""

import os
import time

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from processing.spark_session import create_spark_session
from processing.profile_bronze import (
    load_manifest,
    FINANCIAL_COLUMNS,
)
from processing.quality_rules import load_quality_config

from processing.transform_silver import (
    COLUMN_MAPPING,
    prepare_classified_data,
    build_silver_dataframe,
    build_quarantine_dataframe,
)


def main():

    started = time.perf_counter()

    config = load_quality_config()

    project_id = os.environ["GOOGLE_CLOUD_PROJECT"]
    bucket_name = os.environ["GCS_BUCKET_NAME"]

    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    manifest = load_manifest(
        bucket,
        2024,
        1,
    )

    spark = create_spark_session(
        app_name="NYC Taxi Intelligence - Silver Verification",
        enable_gcs=True,
        enable_bigquery=False,
    )

    classified = None
    silver = None

    try:

        print("=" * 85)
        print("NYC TAXI INTELLIGENCE - SILVER TRANSFORMATION VERIFICATION")
        print("=" * 85)

        source_path = manifest["object_uri"]

        raw = spark.read.parquet(source_path)

        classified = prepare_classified_data(
            raw=raw,
            year=2024,
            month=1,
            manifest=manifest,
            config=config,
        )

        classified.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        silver = build_silver_dataframe(
            classified,
            config,
        )

        quarantine = build_quarantine_dataframe(
            classified
        )

        silver.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        silver_count = silver.count()
        quarantine_count = quarantine.count()

        expected = manifest["row_count"]

        print("\nROW RECONCILIATION")
        print("-" * 85)

        print(f"Bronze records:       {expected:>15,}")
        print(f"Silver records:       {silver_count:>15,}")
        print(f"Quarantine records:   {quarantine_count:>15,}")

        if silver_count + quarantine_count != expected:

            raise RuntimeError(
                "Silver row reconciliation failed"
            )

        if silver_count != 2_964_568:

            raise RuntimeError(
                "Unexpected January silver count"
            )

        if quarantine_count != 56:

            raise RuntimeError(
                "Unexpected January quarantine count"
            )

        print("\nSCHEMA VERIFICATION")
        print("-" * 85)

        for original, standardized in COLUMN_MAPPING.items():

            if original in silver.columns:

                raise RuntimeError(
                    f"Original column still exists: {original}"
                )

            if standardized not in silver.columns:

                raise RuntimeError(
                    f"Missing standardized column: {standardized}"
                )

        expected_decimal = DecimalType(
            config["financial_precision"]["precision"],
            config["financial_precision"]["scale"],
        )

        for original in FINANCIAL_COLUMNS:

            column = COLUMN_MAPPING.get(
                original,
                original,
            )

            actual_type = silver.schema[column].dataType

            if actual_type != expected_decimal:

                raise RuntimeError(
                    f"Incorrect financial type: "
                    f"{column}: {actual_type}"
                )

            print(
                f"{column:<30}"
                f"{actual_type.simpleString()}"
            )

        # Check that every rejected record preserves
        # the original source columns and data types.
        for field in raw.schema.fields:

            if field.name not in quarantine.columns:

                raise RuntimeError(
                    f"Missing quarantine column: {field.name}"
                )

            if (
                quarantine.schema[field.name].dataType
                != field.dataType
            ):

                raise RuntimeError(
                    f"Changed quarantine type: {field.name}"
                )

        print("\nSILVER DATA QUALITY VERIFICATION")
        print("-" * 85)

        checks = {

            "rejected_records_in_silver":
                F.col("quality_status") == "REJECTED",

            "invalid_fingerprints":
                F.col("record_fingerprint").isNull()
                | ~F.col("record_fingerprint").rlike(
                    "^[0-9a-f]{64}$"
                ),

            "missing_source_lineage":
                F.col("source_filename").isNull()
                | F.col("source_generation").isNull()
                | F.col("source_sha256").isNull()
                | F.col("source_object_uri").isNull(),

            "ineligible_financial_value":
                ~F.col("is_financial_metric_eligible")
                & (
                    F.col("eligible_fare_amount").isNotNull()
                    | F.col("eligible_total_amount").isNotNull()
                ),

            "ineligible_distance_value":
                ~F.col("is_distance_metric_eligible")
                & F.col(
                    "eligible_trip_distance_miles"
                ).isNotNull(),

            "ineligible_duration_value":
                ~F.col("is_duration_metric_eligible")
                & F.col(
                    "trip_duration_seconds"
                ).isNotNull(),

            "ineligible_passenger_value":
                ~F.col("is_passenger_metric_eligible")
                & F.col(
                    "eligible_passenger_count"
                ).isNotNull(),

            "negative_derived_duration":
                F.col("trip_duration_seconds") < 0,

            "invalid_pickup_hour":
                ~F.col("pickup_hour").between(0, 23),

            "missing_pickup_date":
                F.col("pickup_date").isNull(),

            "incorrect_source_period":
                F.col("source_period") != "2024-01",
        }

        results = silver.agg(
            *[
                F.count(
                    F.when(condition, 1)
                ).alias(name)
                for name, condition in checks.items()
            ]
        ).first().asDict()

        for name, violations in results.items():

            print(
                f"{name:<45}"
                f"{violations:>10,} violations"
            )

            if violations != 0:

                raise RuntimeError(
                    f"Silver verification failed: {name}"
                )

        print("\nBUSINESS METRIC SUMMARY")
        print("-" * 85)

        summary = silver.agg(

            F.sum(
                "eligible_fare_amount"
            ).alias("eligible_net_fare"),

            F.sum(
                "eligible_total_amount"
            ).alias("eligible_net_total"),

            F.avg(
                "eligible_trip_distance_miles"
            ).alias("average_distance_miles"),

            F.avg(
                "trip_duration_minutes"
            ).alias("average_duration_minutes"),

            F.avg(
                "eligible_passenger_count"
            ).alias("average_passenger_count"),

            F.count(
                F.when(
                    F.col(
                        "is_potential_financial_adjustment"
                    ),
                    1,
                )
            ).alias("potential_adjustment_records"),

        ).first().asDict()

        for name, value in summary.items():

            print(f"{name:<40} {value}")

        print("\nSILVER SAMPLE RECORDS")
        print("-" * 85)

        silver.select(
            "vendor_id",
            "pickup_datetime",
            "trip_distance_miles",
            "trip_duration_minutes",
            "fare_amount",
            "fare_per_mile",
            "average_speed_mph",
            "quality_status",
        ).show(5, truncate=False)

        print("\nQUARANTINE SAMPLE RECORDS")
        print("-" * 85)

        quarantine.select(
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "rejection_reasons",
        ).show(5, truncate=False)

        elapsed = time.perf_counter() - started

        print("\n" + "=" * 85)
        print(f"Bronze columns: {len(raw.columns)}")
        print(f"Silver columns: {len(silver.columns)}")
        print(f"Quarantine columns: {len(quarantine.columns)}")
        print("Row reconciliation: PASSED")
        print("Column standardization: PASSED")
        print("Financial data types: PASSED")
        print("Quarantine schema preservation: PASSED")
        print("Silver quality checks: PASSED")
        print(f"Duration: {elapsed:.2f} seconds")
        print("SILVER TRANSFORMATION VERIFICATION: SUCCESS")
        print("=" * 85)

    finally:

        if silver is not None:

            silver.unpersist(blocking=True)

        if classified is not None:

            classified.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
