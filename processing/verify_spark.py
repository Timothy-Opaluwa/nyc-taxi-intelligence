"""Verify Spark execution and bronze-layer connectivity."""

import os
import time

from processing.spark_session import create_spark_session


def main() -> None:

    started = time.perf_counter()

    bucket = os.environ["GCS_BUCKET_NAME"]

    bronze_path = (
        f"gs://{bucket}/bronze/yellow/"
        "year=2024/month=01/"
        "yellow_tripdata_2024-01.parquet"
    )

    spark = create_spark_session(
        app_name="NYC Taxi Intelligence - Spark Verification",
        enable_gcs=True,
        enable_bigquery=False,
    )

    try:

        print("=" * 70)
        print("NYC TAXI INTELLIGENCE - SPARK VERIFICATION")
        print("=" * 70)

        print(f"Spark version: {spark.version}")
        print(f"Spark master: {spark.sparkContext.master}")

        print(
            "Driver memory:",
            spark.sparkContext.getConf().get(
                "spark.driver.memory",
                "Not explicitly configured",
            ),
        )

        print(
            "Shuffle partitions:",
            spark.conf.get("spark.sql.shuffle.partitions"),
        )

        print(
            "Default parallelism:",
            spark.sparkContext.defaultParallelism,
        )

        print(
            "Adaptive execution:",
            spark.conf.get("spark.sql.adaptive.enabled"),
        )

        print(
            "Session timezone:",
            spark.conf.get("spark.sql.session.timeZone"),
        )

        print("-" * 70)

        # Verify local Spark computation.
        test_count = spark.range(1000).count()

        if test_count != 1000:
            raise RuntimeError("Local Spark computation failed")

        print("Local Spark computation: PASSED")

        # Read the actual bronze dataset from GCS.
        print(f"\nReading: {bronze_path}")

        df = spark.read.parquet(bronze_path)

        row_count = df.count()
        column_count = len(df.columns)

        expected_rows = 2_964_624
        expected_columns = 19

        print("\nBRONZE DATASET VERIFICATION")
        print("-" * 70)

        print(f"Expected rows: {expected_rows:,}")
        print(f"Actual rows: {row_count:,}")
        print(f"Expected columns: {expected_columns}")
        print(f"Actual columns: {column_count}")

        if row_count != expected_rows:
            raise RuntimeError("Bronze row count mismatch")

        if column_count != expected_columns:
            raise RuntimeError("Bronze column count mismatch")

        print("\nBRONZE SCHEMA")
        df.printSchema()

        print("\nSAMPLE RECORDS")

        df.select(
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "trip_distance",
            "fare_amount",
            "total_amount",
        ).show(5, truncate=False)

        duration = time.perf_counter() - started

        print("=" * 70)
        print("Local Spark execution: PASSED")
        print("GCS connectivity: PASSED")
        print("Bronze row reconciliation: PASSED")
        print("Bronze column reconciliation: PASSED")
        print(f"Duration: {duration:.2f} seconds")
        print("-" * 70)
        print("SPARK VERIFICATION: SUCCESS")
        print("=" * 70)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
