
"""Stable workload identity for historical dbt validation."""

from __future__ import annotations

import hashlib
import json


IDENTITY_VERSION = "1.0.0"


class WorkloadIdentityError(RuntimeError):
    """Raised when a workload identity cannot be established."""


def require_text(value, field_name: str) -> str:
    """Require a nonempty string."""

    if not isinstance(value, str) or not value.strip():

        raise WorkloadIdentityError(
            f"Invalid text field: {field_name}"
        )

    return value


def require_integer(value, field_name: str) -> int:
    """Require a nonnegative integer."""

    if type(value) is not int or value < 0:

        raise WorkloadIdentityError(
            f"Invalid integer field: {field_name}"
        )

    return value


def build_workload_identity(report: dict) -> dict:
    """Extract stable characteristics from a validated plan."""

    if not isinstance(report, dict):

        raise WorkloadIdentityError(
            "Validation report must be a dictionary"
        )

    if report.get("full_workload") is not True:

        raise WorkloadIdentityError(
            "Full historical workload required"
        )

    identity = {
        "identity_version": IDENTITY_VERSION,
        "project_id": require_text(
            report["project_id"],
            "project_id",
        ),
        "location": require_text(
            report["location"],
            "location",
        ),
        "warehouse_dataset": require_text(
            report["warehouse_dataset"],
            "warehouse_dataset",
        ),
        "warehouse_table": require_text(
            report["warehouse_table"],
            "warehouse_table",
        ),
        "warehouse_rows": require_integer(
            report["warehouse_rows"],
            "warehouse_rows",
        ),
        "expected_null_partition_rows": require_integer(
            report["expected_null_partition_rows"],
            "expected_null_partition_rows",
        ),
        "batches": [],
        "queries": [],
    }

    batch_ids = set()

    for batch in report["batches"]:

        batch_id = require_integer(
            batch["batch_id"],
            "batch_id",
        )

        if batch_id == 0 or batch_id in batch_ids:

            raise WorkloadIdentityError(
                f"Invalid or duplicate batch: {batch_id}"
            )

        batch_ids.add(batch_id)

        identity["batches"].append(
            {
                "batch_id": batch_id,
                "start_date": require_text(
                    batch["start_date"],
                    "start_date",
                ),
                "end_date": require_text(
                    batch["end_date"],
                    "end_date",
                ),
                "partition_count": require_integer(
                    batch["partition_count"],
                    "partition_count",
                ),
                "expected_rows": require_integer(
                    batch["expected_rows"],
                    "expected_rows",
                ),
                "logical_bytes": require_integer(
                    batch["logical_bytes"],
                    "logical_bytes",
                ),
            }
        )

    if not identity["batches"]:

        raise WorkloadIdentityError(
            "No historical batches available"
        )

    query_names = set()

    for query in report["queries"]:

        query_name = require_text(
            query["query_name"],
            "query_name",
        )

        if query_name in query_names:

            raise WorkloadIdentityError(
                f"Duplicate query: {query_name}"
            )

        query_names.add(query_name)

        sql = require_text(
            query["sql"],
            "sql",
        ).strip()

        query_type = require_text(
            query["query_type"],
            "query_type",
        )

        batch_id = query["batch_id"]

        if query_type == "null_partition":

            if (
                batch_id is not None
                or query_name != "null_partition"
            ):

                raise WorkloadIdentityError(
                    "Invalid null-partition query identity"
                )

        elif query_type in ("quality", "coverage"):

            require_integer(batch_id, "batch_id")

            if (
                batch_id not in batch_ids
                or query_name != f"batch_{batch_id}_{query_type}"
            ):

                raise WorkloadIdentityError(
                    f"Invalid query identity: {query_name}"
                )

        else:

            raise WorkloadIdentityError(
                f"Unexpected query type: {query_type}"
            )

        identity["queries"].append(
            {
                "query_name": query_name,
                "query_type": query_type,
                "batch_id": batch_id,
                "sql": sql,
            }
        )

    expected_query_names = {"null_partition"}

    for batch_id in batch_ids:

        expected_query_names.add(
            f"batch_{batch_id}_quality"
        )

        expected_query_names.add(
            f"batch_{batch_id}_coverage"
        )

    if query_names != expected_query_names:

        raise WorkloadIdentityError(
            "Incomplete workload query coverage"
        )

    expected_rows = sum(
        batch["expected_rows"]
        for batch in identity["batches"]
    )

    if (
        expected_rows
        + identity["expected_null_partition_rows"]
        != identity["warehouse_rows"]
    ):

        raise WorkloadIdentityError(
            "Workload row reconciliation failed"
        )

    identity["batches"].sort(
        key=lambda batch: batch["batch_id"]
    )

    identity["queries"].sort(
        key=lambda query: query["query_name"]
    )

    return identity


def canonical_identity_json(identity: dict) -> str:
    """Serialize workload identity deterministically."""

    return json.dumps(
        identity,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def calculate_workload_fingerprint(report: dict) -> str:
    """Calculate a stable SHA-256 workload fingerprint."""

    identity = build_workload_identity(report)

    serialized = canonical_identity_json(
        identity
    )

    return hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()
