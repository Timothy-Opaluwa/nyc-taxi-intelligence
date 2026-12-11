"""Validate published silver manifests for warehouse loading."""

import hashlib
import json
import re
from datetime import datetime

from warehouse.inspect_schema import (
    load_processing_manifest,
)

from warehouse.schema_mapper import (
    map_spark_schema,
    validate_required_fields,
    schema_fingerprint,
)


class SourceManifestError(RuntimeError):
    """Raised when a published source is invalid."""


def parse_period(period):

    if not isinstance(period, str):

        raise SourceManifestError(
            "Period must be a string"
        )

    if not re.fullmatch(r"\d{4}-\d{2}", period):

        raise SourceManifestError(
            f"Invalid period: {period}"
        )

    try:

        datetime.strptime(period, "%Y-%m")

    except ValueError as exc:

        raise SourceManifestError(
            f"Invalid period: {period}"
        ) from exc

    return period


def validate_count(value, name):

    if type(value) is not int or value < 0:

        raise SourceManifestError(
            f"Invalid {name}: {value}"
        )

    return value


def manifest_fingerprint(manifest):

    canonical = json.dumps(
        manifest,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )

    return hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def validate_manifest(
    manifest,
    period,
    bucket_name,
):

    parse_period(period)

    if manifest.get("status") != "success":

        raise SourceManifestError(
            "Processing manifest is not successful"
        )

    if manifest.get("period") != period:

        raise SourceManifestError(
            "Manifest period mismatch"
        )

    if manifest.get("bucket") != bucket_name:

        raise SourceManifestError(
            "Manifest bucket mismatch"
        )

    run_id = manifest.get("run_id")

    if not isinstance(run_id, str):

        raise SourceManifestError(
            "Missing processing run ID"
        )

    if not re.fullmatch(
        r"[0-9a-f]{8}-[0-9a-f]{4}-"
        r"[0-9a-f]{4}-[0-9a-f]{4}-"
        r"[0-9a-f]{12}",
        run_id,
    ):

        raise SourceManifestError(
            f"Invalid processing run ID: {run_id}"
        )

    silver = manifest["silver"]

    quarantine = manifest["quarantine"]

    bronze_rows = validate_count(
        manifest["bronze_rows"],
        "bronze rows",
    )

    accepted_rows = validate_count(
        manifest["accepted_rows"],
        "accepted rows",
    )

    flagged_rows = validate_count(
        manifest["flagged_rows"],
        "flagged rows",
    )

    rejected_rows = validate_count(
        manifest["rejected_rows"],
        "rejected rows",
    )

    silver_rows = validate_count(
        silver["row_count"],
        "silver rows",
    )

    quarantine_rows = validate_count(
        quarantine["row_count"],
        "quarantine rows",
    )

    if silver_rows == 0:

        raise SourceManifestError(
            "Silver dataset is empty"
        )

    if accepted_rows + flagged_rows != silver_rows:

        raise SourceManifestError(
            "Silver classification reconciliation failed"
        )

    if rejected_rows != quarantine_rows:

        raise SourceManifestError(
            "Quarantine reconciliation failed"
        )

    if silver_rows + quarantine_rows != bronze_rows:

        raise SourceManifestError(
            "Bronze reconciliation failed"
        )

    year, month = period.split("-")

    expected_prefix = (
        f"silver/yellow/year={year}/"
        f"month={month}/run_id={run_id}/"
    )

    expected_uri = (
        f"gs://{bucket_name}/"
        f"{expected_prefix.rstrip('/')}"
    )

    if silver["uri"].rstrip("/") != expected_uri:

        raise SourceManifestError(
            "Unexpected silver output URI"
        )

    files = silver.get("files")

    if not isinstance(files, list) or not files:

        raise SourceManifestError(
            "No published silver files"
        )

    file_count = validate_count(
        silver["file_count"],
        "file count",
    )

    if file_count != len(files):

        raise SourceManifestError(
            "Published file count mismatch"
        )

    seen_names = set()

    total_bytes = 0

    source_uris = []

    for file in files:

        object_name = file["object_name"]

        if not isinstance(object_name, str):

            raise SourceManifestError(
                "Invalid object name"
            )

        if not object_name.startswith(
            expected_prefix
        ):

            raise SourceManifestError(
                f"Unexpected object path: {object_name}"
            )

        if not object_name.endswith(".parquet"):

            raise SourceManifestError(
                f"Unexpected file format: {object_name}"
            )

        if "*" in object_name:

            raise SourceManifestError(
                "Wildcard object names are prohibited"
            )

        if object_name in seen_names:

            raise SourceManifestError(
                f"Duplicate file: {object_name}"
            )

        seen_names.add(object_name)

        generation = str(file["generation"])

        if not generation.isdigit():

            raise SourceManifestError(
                f"Invalid generation: {object_name}"
            )

        if not file.get("crc32c"):

            raise SourceManifestError(
                f"Missing checksum: {object_name}"
            )

        size_bytes = validate_count(
            file["size_bytes"],
            "file size",
        )

        if size_bytes == 0:

            raise SourceManifestError(
                f"Empty file: {object_name}"
            )

        total_bytes += size_bytes

        source_uris.append(
            f"gs://{bucket_name}/{object_name}"
        )

    if total_bytes != silver["size_bytes"]:

        raise SourceManifestError(
            "Total published file size mismatch"
        )

    schema = map_spark_schema(
        silver["schema"]
    )

    validate_required_fields(schema)

    if len(schema) != 59:

        raise SourceManifestError(
            f"Unexpected schema size: {len(schema)}"
        )

    return {
        "period": period,
        "run_id": run_id,
        "bronze_rows": bronze_rows,
        "accepted_rows": accepted_rows,
        "flagged_rows": flagged_rows,
        "rejected_rows": rejected_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantine_rows,
        "file_count": file_count,
        "size_bytes": total_bytes,
        "source_uris": sorted(source_uris),
        "schema": schema,
        "schema_sha256": schema_fingerprint(schema),
        "manifest_sha256": manifest_fingerprint(
            manifest
        ),
    }


def verify_source_objects(bucket, manifest):

    verified_files = 0

    for file in manifest["silver"]["files"]:

        object_name = file["object_name"]

        blob = bucket.get_blob(
            object_name,
            timeout=60,
        )

        if blob is None:

            raise SourceManifestError(
                f"Missing published file: {object_name}"
            )

        if str(blob.generation) != str(
            file["generation"]
        ):

            raise SourceManifestError(
                f"Generation mismatch: {object_name}"
            )

        if blob.size != file["size_bytes"]:

            raise SourceManifestError(
                f"File size mismatch: {object_name}"
            )

        if blob.crc32c != file["crc32c"]:

            raise SourceManifestError(
                f"Checksum mismatch: {object_name}"
            )

        verified_files += 1

    return verified_files


def get_verified_source(bucket, period):

    parse_period(period)

    manifest = load_processing_manifest(
        bucket,
        period,
    )

    source = validate_manifest(
        manifest,
        period,
        bucket.name,
    )

    verified_files = verify_source_objects(
        bucket,
        manifest,
    )

    if verified_files != source["file_count"]:

        raise SourceManifestError(
            "Source file verification incomplete"
        )

    source["verified_files"] = verified_files

    return source
