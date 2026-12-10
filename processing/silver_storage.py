"""Cloud storage and publication for silver processing outputs."""

import json
import re

from datetime import datetime, timezone

from google.api_core.exceptions import (
    NotFound,
    PreconditionFailed,
)

from google.cloud import storage

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


class ProcessingConflictError(RuntimeError):
    """Raised when a processing manifest conflicts."""


class SilverStorage:
    """Manage immutable processing runs and publication."""

    def __init__(
        self,
        project_id: str,
        bucket_name: str,
    ):

        self.bucket_name = bucket_name

        self.client = storage.Client(
            project=project_id
        )

        self.bucket = self.client.bucket(
            bucket_name
        )

    def build_paths(
        self,
        year: int,
        month: int,
        run_id: str,
    ) -> dict:

        if not 1 <= month <= 12:
            raise ValueError("Invalid month")

        if not 1 <= year <= 9999:
            raise ValueError("Invalid year")

        if not re.fullmatch(
            r"[0-9a-f-]{36}",
            run_id,
        ):
            raise ValueError("Invalid run ID")

        partition = (
            f"yellow/year={year}/"
            f"month={month:02d}/"
            f"run_id={run_id}"
        )

        return {
            "silver_uri": (
                f"gs://{self.bucket_name}/"
                f"silver/{partition}"
            ),
            "quarantine_uri": (
                f"gs://{self.bucket_name}/"
                f"quarantine/{partition}"
            ),
            "manifest_name": (
                f"metadata/processing/yellow/"
                f"{year}-{month:02d}.json"
            ),
        }

    def get_manifest(
        self,
        manifest_name: str,
    ) -> dict | None:

        blob = self.bucket.blob(
            manifest_name
        )

        try:

            content = blob.download_as_bytes(
                timeout=60,
                checksum="crc32c",
            )

        except NotFound:

            return None

        payload = json.loads(
            content.decode("utf-8")
        )

        if not isinstance(payload, dict):

            raise ProcessingConflictError(
                "Invalid processing manifest"
            )

        return payload

    def write_parquet(
        self,
        df: DataFrame,
        uri: str,
        partitions: int,
    ) -> None:

        if partitions < 1:

            raise ValueError(
                "Partitions must be positive"
            )

        (
            df
            .coalesce(partitions)
            .write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(uri)
        )

    def inspect_output(
        self,
        uri: str,
    ) -> dict:

        expected_prefix = (
            f"gs://{self.bucket_name}/"
        )

        if not uri.startswith(expected_prefix):

            raise ValueError(
                "Unexpected storage bucket"
            )

        prefix = (
            uri[len(expected_prefix):]
            .rstrip("/")
            + "/"
        )

        objects = list(
            self.client.list_blobs(
                self.bucket_name,
                prefix=prefix,
            )
        )

        parquet_files = [
            blob
            for blob in objects
            if blob.name.endswith(".parquet")
        ]

        success_marker = any(
            blob.name == prefix + "_SUCCESS"
            for blob in objects
        )

        if not success_marker:

            raise RuntimeError(
                f"Missing success marker: {uri}"
            )

        if not parquet_files:

            raise RuntimeError(
                f"No Parquet files found: {uri}"
            )

        return {
            "uri": uri,
            "file_count": len(parquet_files),
            "size_bytes": sum(
                int(blob.size or 0)
                for blob in parquet_files
            ),
            "success_marker": success_marker,
            "files": [
                {
                    "object_name": blob.name,
                    "generation": str(
                        blob.generation
                    ),
                    "size_bytes": int(
                        blob.size or 0
                    ),
                    "crc32c": blob.crc32c,
                }
                for blob in sorted(
                    parquet_files,
                    key=lambda item: item.name,
                )
            ],
        }

    def verify_output(
        self,
        spark: SparkSession,
        uri: str,
        expected_rows: int,
        expected_columns: list[str],
        allowed_statuses: list[str],
    ) -> dict:

        metadata = self.inspect_output(uri)

        stored = (
            spark.read
            .option("recursiveFileLookup", "true")
            .parquet(uri)
        )

        if stored.columns != expected_columns:

            raise RuntimeError(
                f"Stored schema mismatch: {uri}"
            )

        summary = stored.agg(

            F.count("*").alias("row_count"),

            F.count(
                F.when(
                    F.col("quality_status").isNull()
                    | ~F.col("quality_status").isin(
                        *allowed_statuses
                    ),
                    1,
                )
            ).alias("invalid_statuses"),

        ).first().asDict()

        actual_rows = summary["row_count"]

        if actual_rows != expected_rows:

            raise RuntimeError(
                f"Stored row count mismatch: "
                f"expected={expected_rows}, "
                f"actual={actual_rows}"
            )

        if summary["invalid_statuses"] != 0:

            raise RuntimeError(
                f"Invalid stored quality status: {uri}"
            )

        metadata["row_count"] = actual_rows
        metadata["column_count"] = len(
            stored.columns
        )

        metadata["schema"] = (
            stored.schema.jsonValue()
        )

        return metadata

    def publish_manifest(
        self,
        manifest_name: str,
        payload: dict,
    ) -> None:

        document = {
            **payload,
            "manifest_version": 1,
            "status": "success",
            "published_at": (
                datetime.now(timezone.utc)
                .isoformat()
            ),
        }

        content = json.dumps(
            document,
            indent=2,
            sort_keys=True,
            allow_nan=False,
        )

        blob = self.bucket.blob(
            manifest_name
        )

        try:

            blob.upload_from_string(
                content.encode("utf-8"),
                content_type="application/json",
                checksum="crc32c",
                if_generation_match=0,
                timeout=60,
            )

        except PreconditionFailed as error:

            raise ProcessingConflictError(
                f"Processing manifest already exists: "
                f"{manifest_name}"
            ) from error

        published = self.get_manifest(
            manifest_name
        )

        if published != document:

            raise ProcessingConflictError(
                "Published manifest verification failed"
            )
