"""Verify the quality engine against January 2024 bronze data."""

import os
import time

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.profile_bronze import load_manifest

from processing.quality_rules import (
    load_quality_config,
    apply_quality_rules,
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

    source_path = (
        f"gs://{bucket_name}/"
        f"{manifest['object_name']}"
    )

    spark = create_spark_session(
        app_name="NYC Taxi Intelligence - Quality Verification",
        enable_gcs=True,
        enable_bigquery=False,
    )

    classified = None

    try:

        print("=" * 80)
        print("NYC TAXI INTELLIGENCE - QUALITY ENGINE VERIFICATION")
        print("=" * 80)

        print(
            "Quality policy version:",
            config["policy_version"],
        )

        print(f"Source: {source_path}")

        raw = spark.read.parquet(source_path)

        classified = apply_quality_rules(
            raw,
            year=2024,
            month=1,
            config=config,
        )

        classified.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        summary = (
            classified
            .groupBy("quality_status")
            .count()
            .collect()
        )

        counts = {
            row["quality_status"]: row["count"]
            for row in summary
        }

        accepted = counts.get("ACCEPTED", 0)
        flagged = counts.get("FLAGGED", 0)
        rejected = counts.get("REJECTED", 0)

        total = accepted + flagged + rejected

        expected = manifest["row_count"]

        print("\nRECORD CLASSIFICATION")
        print("-" * 80)

        print(f"Source records:       {expected:>15,}")
        print(f"Accepted records:     {accepted:>15,}")
        print(f"Flagged records:      {flagged:>15,}")
        print(f"Rejected records:     {rejected:>15,}")
        print(f"Silver candidates:   {accepted + flagged:>15,}")
        print(f"Classified records:   {total:>15,}")

        if total != expected:

            raise RuntimeError(
                "Record classification reconciliation failed"
            )

        if set(counts) - {
            "ACCEPTED",
            "FLAGGED",
            "REJECTED",
        }:

            raise RuntimeError(
                "Unexpected quality status"
            )

        inconsistent = classified.filter(

            (
                (F.col("quality_status") == "REJECTED")
                & (F.size("rejection_reasons") == 0)
            )

            | (
                (F.col("quality_status") != "REJECTED")
                & (F.size("rejection_reasons") > 0)
            )

            | (
                (F.col("quality_status") == "ACCEPTED")
                & (F.size("quality_warnings") > 0)
            )

            | (
                (F.col("quality_status") == "FLAGGED")
                & (F.size("quality_warnings") == 0)
            )

        ).count()

        if inconsistent != 0:

            raise RuntimeError(
                "Quality classification consistency failed"
            )

        print("\nREJECTION REASONS")
        print("-" * 80)

        (
            classified
            .select(
                F.explode(
                    "rejection_reasons"
                ).alias("reason")
            )
            .groupBy("reason")
            .count()
            .orderBy(F.desc("count"))
            .show(50, truncate=False)
        )

        print("\nQUALITY WARNINGS")
        print("-" * 80)

        (
            classified
            .select(
                F.explode(
                    "quality_warnings"
                ).alias("warning")
            )
            .groupBy("warning")
            .count()
            .orderBy(F.desc("count"))
            .show(50, truncate=False)
        )

        eligibility_columns = [
            "is_financial_metric_eligible",
            "is_distance_metric_eligible",
            "is_duration_metric_eligible",
            "is_passenger_metric_eligible",
        ]

        eligibility = classified.agg(
            *[
                F.count(
                    F.when(F.col(column), 1)
                ).alias(column)
                for column in eligibility_columns
            ]
        ).first().asDict()

        print("\nMETRIC ELIGIBILITY")
        print("-" * 80)

        for name, count in eligibility.items():

            print(
                f"{name:<45}"
                f"{count:>15,}"
            )

        rejected_eligible = classified.filter(
            (F.col("quality_status") == "REJECTED")
            & (
                F.col("is_financial_metric_eligible")
                | F.col("is_distance_metric_eligible")
                | F.col("is_duration_metric_eligible")
                | F.col("is_passenger_metric_eligible")
            )
        ).count()

        if rejected_eligible != 0:

            raise RuntimeError(
                "Rejected records are incorrectly metric eligible"
            )

        print("\nSAMPLE FLAGGED RECORDS")
        print("-" * 80)

        (
            classified
            .filter(
                F.col("quality_status") == "FLAGGED"
            )
            .select(
                "VendorID",
                "payment_type",
                "trip_distance",
                "fare_amount",
                "quality_status",
                "quality_warnings",
            )
            .show(5, truncate=False)
        )

        elapsed = time.perf_counter() - started

        print("=" * 80)
        print("Source row reconciliation: PASSED")
        print("Classification consistency: PASSED")
        print("Rejected record eligibility: PASSED")
        print(f"Duration: {elapsed:.2f} seconds")
        print("QUALITY ENGINE VERIFICATION: SUCCESS")
        print("=" * 80)

    finally:

        if classified is not None:

            classified.unpersist(blocking=True)

        spark.stop()


if __name__ == "__main__":
    main()
