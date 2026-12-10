"""Monthly bronze-to-silver processing pipeline."""

import argparse
import hashlib
import json
import os
import time
import uuid

from datetime import datetime, timezone

from google.cloud import storage
from pyspark import StorageLevel
from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session,
)

from processing.profile_bronze import (
    load_manifest,
)

from processing.quality_rules import (
    load_quality_config,
)

from processing.transform_silver import (
    TRANSFORMATION_VERSION,
    prepare_classified_data,
    build_silver_dataframe,
    build_quarantine_dataframe,
)

from processing.silver_storage import (
    SilverStorage,
    ProcessingConflictError,
)


def parse_period(value: str):

    try:

        if len(value) != 7:

            raise ValueError

        parsed = datetime.strptime(
            value,
            "%Y-%m",
        )

        return parsed.year, parsed.month

    except ValueError as error:

        raise argparse.ArgumentTypeError(
            "Period must use YYYY-MM format"
        ) from error


def config_fingerprint(config: dict) -> str:

    canonical = json.dumps(
        config,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def verify_source_object(
    bucket,
    manifest: dict,
) -> None:

    if manifest.get("status") != "success":

        raise RuntimeError(
            "Source ingestion is not successful"
        )

    blob = bucket.get_blob(
        manifest["object_name"],
        timeout=60,
    )

    if blob is None:

        raise RuntimeError(
            "Bronze source object is missing"
        )

    if str(blob.generation) != str(
        manifest["generation"]
    ):

        raise RuntimeError(
            "Bronze generation mismatch"
        )

    if int(blob.size) != manifest["size_bytes"]:

        raise RuntimeError(
            "Bronze size mismatch"
        )

    if blob.crc32c != manifest["crc32c"]:

        raise RuntimeError(
            "Bronze CRC32C mismatch"
        )

    if (blob.metadata or {}).get(
        "sha256"
    ) != manifest["sha256"]:

        raise RuntimeError(
            "Bronze SHA-256 metadata mismatch"
        )


def run_pipeline(
    year: int,
    month: int,
) -> dict:

    started = time.perf_counter()

    started_at = (
        datetime.now(timezone.utc)
        .isoformat()
    )

    period = f"{year}-{month:02d}"
    run_id = str(uuid.uuid4())

    config = load_quality_config()

    policy_hash = config_fingerprint(
        config
    )

    project_id = os.environ[
        "GOOGLE_CLOUD_PROJECT"
    ]

    bucket_name = os.environ[
        "GCS_BUCKET_NAME"
    ]

    client = storage.Client(
        project=project_id
    )

    bucket = client.bucket(
        bucket_name
    )

    cloud = SilverStorage(
        project_id=project_id,
        bucket_name=bucket_name,
    )

    manifest = load_manifest(
        bucket,
        year,
        month,
    )

    expected_uri = (
        f"gs://{bucket_name}/"
        f"{manifest['object_name']}"
    )

    if manifest["object_uri"] != expected_uri:

        raise RuntimeError(
            "Unexpected bronze source URI"
        )

    if manifest["period"] != period:

        raise RuntimeError(
            "Source manifest period mismatch"
        )

    verify_source_object(
        bucket,
        manifest,
    )

    paths = cloud.build_paths(
        year,
        month,
        run_id,
    )

    print("=" * 85)
    print("NYC TAXI INTELLIGENCE - SILVER PROCESSING")
    print("=" * 85)
    print(f"Period: {period}")
    print(f"Run ID: {run_id}")

    existing = cloud.get_manifest(
        paths["manifest_name"]
    )

    if existing is not None:

        same_source = (
            str(existing.get("source_generation"))
            == str(manifest["generation"])
            and existing.get("source_sha256")
            == manifest["sha256"]
            and existing.get("source_object_uri")
            == expected_uri
        )

        same_policy = (
            existing.get("quality_policy_sha256")
            == policy_hash
            and existing.get("transformation_version")
            == TRANSFORMATION_VERSION
        )

        if (
            existing.get("status") == "success"
            and same_source
            and same_policy
        ):

            for name in [
                "silver",
                "quarantine",
            ]:

                recorded = existing[name]

                current = cloud.inspect_output(
                    recorded["uri"]
                )

                if (
                    current["files"]
                    != recorded["files"]
                ):

                    raise ProcessingConflictError(
                        f"Published {name} files changed"
                    )

            print(
                "Existing published outputs verified."
            )

            print("PROCESSING STATUS: SKIPPED")

            return existing

        raise ProcessingConflictError(
            "Existing manifest has a different "
            "source or transformation policy. "
            "Explicit revision is required."
        )

    spark = create_spark_session(
        app_name=(
            f"NYC Taxi Intelligence - Silver {period}"
        ),
        enable_gcs=True,
        enable_bigquery=False,
    )

    classified = None

    try:

        raw = spark.read.parquet(
            expected_uri
        )

        classified = prepare_classified_data(
            raw=raw,
            year=year,
            month=month,
            manifest=manifest,
            config=config,
        )

        classified.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        counts = {
            row["quality_status"]: row["count"]
            for row in (
                classified
                .groupBy("quality_status")
                .count()
                .collect()
            )
        }

        allowed_statuses = {
            "ACCEPTED",
            "FLAGGED",
            "REJECTED",
        }

        if set(counts) - allowed_statuses:

            raise RuntimeError(
                "Unexpected quality classification"
            )

        accepted = counts.get("ACCEPTED", 0)
        flagged = counts.get("FLAGGED", 0)
        rejected = counts.get("REJECTED", 0)

        silver_count = accepted + flagged
        expected_rows = manifest["row_count"]

        if silver_count + rejected != expected_rows:

            raise RuntimeError(
                "Source reconciliation failed"
            )

        print("\nCLASSIFICATION SUMMARY")
        print("-" * 85)
        print(f"Bronze:     {expected_rows:>15,}")
        print(f"Accepted:   {accepted:>15,}")
        print(f"Flagged:    {flagged:>15,}")
        print(f"Rejected:   {rejected:>15,}")
        print(f"Silver:     {silver_count:>15,}")

        silver = build_silver_dataframe(
            classified,
            config,
        )

        quarantine = build_quarantine_dataframe(
            classified
        )

        print("\nWriting silver Parquet...")

        cloud.write_parquet(
            df=silver,
            uri=paths["silver_uri"],
            partitions=8,
        )

        print("Writing quarantine Parquet...")

        cloud.write_parquet(
            df=quarantine,
            uri=paths["quarantine_uri"],
            partitions=1,
        )

        classified.unpersist(
            blocking=True
        )

        classified = None

        print("\nVerifying stored silver output...")

        silver_metadata = cloud.verify_output(
            spark=spark,
            uri=paths["silver_uri"],
            expected_rows=silver_count,
            expected_columns=silver.columns,
            allowed_statuses=[
                "ACCEPTED",
                "FLAGGED",
            ],
        )

        print("Verifying stored quarantine output...")

        quarantine_metadata = cloud.verify_output(
            spark=spark,
            uri=paths["quarantine_uri"],
            expected_rows=rejected,
            expected_columns=quarantine.columns,
            allowed_statuses=["REJECTED"],
        )

        # Compare stored column names and data types.
        for original, stored_metadata in [
            (silver, silver_metadata),
            (quarantine, quarantine_metadata),
        ]:

            expected_schema = [
                (field.name, field.dataType.jsonValue())
                for field in original.schema.fields
            ]

            stored_schema = [
                (field["name"], field["type"])
                for field in stored_metadata[
                    "schema"
                ]["fields"]
            ]

            if expected_schema != stored_schema:

                raise RuntimeError(
                    "Stored column type mismatch"
                )

        stored_total = (
            silver_metadata["row_count"]
            + quarantine_metadata["row_count"]
        )

        if stored_total != expected_rows:

            raise RuntimeError(
                "Stored row reconciliation failed"
            )

        # Ensure the source object did not change
        # during the processing run.
        verify_source_object(
            bucket,
            manifest,
        )

        payload = {
            "run_id": run_id,
            "period": period,
            "project_id": project_id,
            "bucket": bucket_name,
            "source_object_uri": expected_uri,
            "source_generation": str(
                manifest["generation"]
            ),
            "source_sha256": manifest["sha256"],
            "source_ingestion_run_id": manifest[
                "run_id"
            ],
            "quality_policy_version": config[
                "policy_version"
            ],
            "quality_policy_sha256": policy_hash,
            "transformation_version": (
                TRANSFORMATION_VERSION
            ),
            "bronze_rows": expected_rows,
            "accepted_rows": accepted,
            "flagged_rows": flagged,
            "rejected_rows": rejected,
            "silver": silver_metadata,
            "quarantine": quarantine_metadata,
            "started_at": started_at,
            "duration_seconds": round(
                time.perf_counter() - started,
                3,
            ),
        }

        print("\nPublishing processing manifest...")

        cloud.publish_manifest(
            paths["manifest_name"],
            payload,
        )

        print("\n" + "=" * 85)
        print("PROCESSING SUMMARY")
        print("=" * 85)

        print(
            f"Silver rows: "
            f"{silver_metadata['row_count']:,}"
        )

        print(
            f"Silver files: "
            f"{silver_metadata['file_count']}"
        )

        print(
            f"Silver size: "
            f"{silver_metadata['size_bytes'] / 1024**2:.2f} MiB"
        )

        print(
            f"Quarantine rows: "
            f"{quarantine_metadata['row_count']:,}"
        )

        print(
            f"Quarantine files: "
            f"{quarantine_metadata['file_count']}"
        )

        print(
            f"Quarantine size: "
            f"{quarantine_metadata['size_bytes'] / 1024**2:.4f} MiB"
        )

        print(f"Silver URI: {paths['silver_uri']}")

        print(
            f"Quarantine URI: "
            f"{paths['quarantine_uri']}"
        )

        print(
            f"Manifest: "
            f"{paths['manifest_name']}"
        )

        print("Source reconciliation: PASSED")
        print("Stored row reconciliation: PASSED")
        print("Stored schema verification: PASSED")
        print("Manifest publication: PASSED")

        print(
            f"Duration: "
            f"{time.perf_counter() - started:.2f} seconds"
        )

        print("SILVER PROCESSING: SUCCESS")
        print("=" * 85)

        return cloud.get_manifest(
            paths["manifest_name"]
        )

    except Exception:

        print("\nSILVER PROCESSING: FAILED")

        print(
            "Run outputs may exist without "
            "a published manifest."
        )

        print(f"Run ID: {run_id}")

        raise

    finally:

        if classified is not None:

            classified.unpersist(
                blocking=True
            )

        spark.stop()


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Process one monthly bronze dataset"
        )
    )

    parser.add_argument(
        "--period",
        required=True,
        type=parse_period,
    )

    args = parser.parse_args()

    year, month = args.period

    run_pipeline(
        year=year,
        month=month,
    )


if __name__ == "__main__":
    main()
