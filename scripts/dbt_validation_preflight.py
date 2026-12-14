
"""Pre-execution safety checks for historical dbt validation."""

from __future__ import annotations

import hashlib
import json

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from scripts.validate_dbt_history import (
    PROJECT_ID,
    LOCATION,
    WAREHOUSE_DATASET,
    WAREHOUSE_TABLE,
    ValidationBatch,
    discover_partitions,
    validate_batch_plan,
)

from scripts.dbt_validation_estimator import (
    GIB,
    DEFAULT_TOTAL_BUDGET,
    calculate_budgeted_bytes,
    compile_quality_test,
    build_quality_query,
    build_coverage_query,
    build_null_partition_query,
)


SUPPORTED_REPORT_VERSION = "1.0.0"

MAX_PLAN_AGE_HOURS = 24


def require(condition: bool, message: str) -> None:
    """Reject an invalid pre-execution condition."""

    if not condition:
        raise RuntimeError(message)


def require_integer(value, field_name: str) -> int:
    """Require a nonnegative integer."""

    require(
        type(value) is int and value >= 0,
        f"Invalid integer field: {field_name}",
    )

    return value


def load_validation_plan(
    report_path: Path,
) -> tuple[dict, str]:
    """Load a report and calculate its SHA-256 fingerprint."""

    require(
        report_path.is_file(),
        f"Validation plan not found: {report_path}",
    )

    raw_content = report_path.read_bytes()

    fingerprint = hashlib.sha256(
        raw_content
    ).hexdigest()

    report = json.loads(
        raw_content.decode("utf-8")
    )

    require(
        isinstance(report, dict),
        "Validation plan must contain a JSON object",
    )

    return report, fingerprint


def validate_report_header(
    report: dict,
) -> None:
    """Verify report identity and execution eligibility."""

    expected_fields = {
        "report_version": SUPPORTED_REPORT_VERSION,
        "status": "ESTIMATED",
        "mode": "DRY_RUN",
        "project_id": PROJECT_ID,
        "location": LOCATION,
        "warehouse_dataset": WAREHOUSE_DATASET,
        "warehouse_table": WAREHOUSE_TABLE,
        "individual_budget_check": "PASS",
        "cumulative_budget_check": "PASS",
        "individual_budget_bytes": GIB,
        "cumulative_budget_bytes": DEFAULT_TOTAL_BUDGET,
    }

    for field, expected_value in expected_fields.items():

        require(
            report.get(field) == expected_value,
            f"Unexpected report field: {field}",
        )

    require(
        report.get("full_workload") is True,
        "Full historical workload required",
    )

    require(
        report.get(
            "historical_data_queries_executed"
        ) is False,
        "Expected an estimation-only report",
    )

    run_id = report.get("run_id")

    require(
        isinstance(run_id, str)
        and len(run_id) == 32
        and all(
            character in "0123456789abcdef"
            for character in run_id
        ),
        "Invalid report run identifier",
    )


def validate_report_age(
    report: dict,
    now: datetime | None = None,
) -> None:
    """Reject expired or future-dated plans."""

    created_at = datetime.fromisoformat(
        report["created_at"]
    )

    require(
        created_at.tzinfo is not None,
        "Report timestamp must include a timezone",
    )

    current_time = (
        now
        if now is not None
        else datetime.now(timezone.utc)
    )

    age = current_time - created_at

    require(
        age >= timedelta(0),
        "Report timestamp is in the future",
    )

    require(
        age <= timedelta(
            hours=MAX_PLAN_AGE_HOURS
        ),
        "Validation plan has expired",
    )


def validate_report_batches(
    report: dict,
) -> list[ValidationBatch]:
    """Verify batch identities, intervals and totals."""

    raw_batches = report["batches"]

    require(
        isinstance(raw_batches, list)
        and bool(raw_batches),
        "No historical batches available",
    )

    batch_days = require_integer(
        report["batch_days"],
        "batch_days",
    )

    require(
        batch_days >= 1,
        "Invalid batch size",
    )

    batches = []
    previous_end = None

    for expected_id, raw in enumerate(
        raw_batches,
        start=1,
    ):

        batch_id = require_integer(
            raw["batch_id"],
            "batch_id",
        )

        require(
            batch_id == expected_id,
            "Missing or unexpected batch identifier",
        )

        start_date = date.fromisoformat(
            raw["start_date"]
        )

        end_date = date.fromisoformat(
            raw["end_date"]
        )

        interval_days = (
            end_date - start_date
        ).days

        require(
            1 <= interval_days <= batch_days,
            f"Invalid interval for batch {batch_id}",
        )

        partition_count = require_integer(
            raw["partition_count"],
            "partition_count",
        )

        require(
            partition_count == interval_days,
            f"Partition count mismatch: batch {batch_id}",
        )

        if previous_end is not None:

            require(
                start_date >= previous_end,
                "Overlapping or unordered batches",
            )

        batch = ValidationBatch(
            batch_id=batch_id,
            start_date=start_date,
            end_date=end_date,
            partition_count=partition_count,
            expected_rows=require_integer(
                raw["expected_rows"],
                "expected_rows",
            ),
            logical_bytes=require_integer(
                raw["logical_bytes"],
                "logical_bytes",
            ),
        )

        batches.append(batch)

        previous_end = end_date

    require(
        len(batches)
        == report["selected_batches"]
        == report["total_historical_batches"],
        "Batch count reconciliation failed",
    )

    planned_rows = sum(
        batch.expected_rows
        for batch in batches
    )

    null_rows = require_integer(
        report["expected_null_partition_rows"],
        "expected_null_partition_rows",
    )

    warehouse_rows = require_integer(
        report["warehouse_rows"],
        "warehouse_rows",
    )

    require(
        planned_rows
        == report["selected_expected_rows"],
        "Selected row reconciliation failed",
    )

    require(
        planned_rows + null_rows
        == warehouse_rows,
        "Warehouse row reconciliation failed",
    )

    require(
        sum(
            batch.partition_count
            for batch in batches
        ) == report["dated_partitions"],
        "Dated partition reconciliation failed",
    )

    return batches


def validate_report_queries(
    report: dict,
    batches: list[ValidationBatch],
) -> None:
    """Verify query identities and processing budgets."""

    queries = report["queries"]

    require(
        isinstance(queries, list),
        "Invalid query collection",
    )

    expected_queries = {}

    for batch in batches:

        for query_type in ("quality", "coverage"):

            query_name = (
                f"batch_{batch.batch_id}_{query_type}"
            )

            expected_queries[query_name] = (
                batch.batch_id,
                query_type,
            )

    expected_queries["null_partition"] = (
        None,
        "null_partition",
    )

    require(
        len(queries)
        == len(expected_queries)
        == report["expected_query_count"]
        == report["estimated_query_count"],
        "Query count reconciliation failed",
    )

    seen_queries = set()
    processed_total = 0
    budgeted_total = 0
    maximum_budgeted = 0

    batch_lookup = {
        batch.batch_id: batch
        for batch in batches
    }

    query_lookup = {}

    for query in queries:

        name = query["query_name"]

        require(
            name in expected_queries,
            f"Unexpected query: {name}",
        )

        require(
            name not in seen_queries,
            f"Duplicate query: {name}",
        )

        seen_queries.add(name)

        require(
            (
                query["batch_id"],
                query["query_type"],
            ) == expected_queries[name],
            f"Query identity mismatch: {name}",
        )

        processed = require_integer(
            query["processed_bytes"],
            "processed_bytes",
        )

        budgeted = require_integer(
            query["budgeted_bytes"],
            "budgeted_bytes",
        )

        require(
            budgeted
            == calculate_budgeted_bytes(processed),
            f"Incorrect processing allowance: {name}",
        )

        require(
            budgeted <= GIB,
            f"Individual query budget exceeded: {name}",
        )

        sql = query["sql"]

        require(
            isinstance(sql, str)
            and bool(sql.strip()),
            f"Missing SQL: {name}",
        )

        if query["query_type"] == "coverage":

            batch = batch_lookup[
                query["batch_id"]
            ]

            expected_sql = build_coverage_query(
                batch.start_date,
                batch.end_date,
            )

            require(
                sql.strip() == expected_sql.strip(),
                f"Coverage SQL mismatch: {name}",
            )

        elif query["query_type"] == "null_partition":

            require(
                sql.strip()
                == build_null_partition_query().strip(),
                "Null-partition SQL mismatch",
            )

        query_lookup[name] = query

        processed_total += processed
        budgeted_total += budgeted

        maximum_budgeted = max(
            maximum_budgeted,
            budgeted,
        )

    require(
        seen_queries == set(expected_queries),
        "Incomplete query coverage",
    )

    require(
        processed_total
        == report["total_processed_bytes"],
        "Processed bytes reconciliation failed",
    )

    require(
        budgeted_total
        == report["total_budgeted_bytes"],
        "Budgeted bytes reconciliation failed",
    )

    require(
        budgeted_total <= DEFAULT_TOTAL_BUDGET,
        "Cumulative budget exceeded",
    )

    require(
        maximum_budgeted
        == report["maximum_individual_budgeted_bytes"],
        "Maximum query allowance mismatch",
    )

    require(
        DEFAULT_TOTAL_BUDGET - budgeted_total
        == report["remaining_budget_bytes"],
        "Remaining budget reconciliation failed",
    )

    require(
        query_lookup["null_partition"]["budgeted_bytes"]
        == report["null_partition_budgeted_bytes"],
        "Null-partition budget mismatch",
    )

    for raw in report["batches"]:

        batch_id = raw["batch_id"]

        quality = query_lookup[
            f"batch_{batch_id}_quality"
        ]

        coverage = query_lookup[
            f"batch_{batch_id}_coverage"
        ]

        require(
            raw["quality_processed_bytes"]
            == quality["processed_bytes"],
            f"Quality estimate mismatch: batch {batch_id}",
        )

        require(
            raw["coverage_processed_bytes"]
            == coverage["processed_bytes"],
            f"Coverage estimate mismatch: batch {batch_id}",
        )

        require(
            raw["total_budgeted_bytes"]
            == quality["budgeted_bytes"]
            + coverage["budgeted_bytes"],
            f"Batch budget mismatch: batch {batch_id}",
        )


def validate_quality_sql(
    query: dict,
    batch: ValidationBatch,
) -> str:
    """Recompile trusted dbt SQL before execution."""

    require(
        query["query_type"] == "quality"
        and query["batch_id"] == batch.batch_id,
        "Quality query identity mismatch",
    )

    compiled_sql = compile_quality_test(
        batch.start_date,
        batch.end_date,
    )

    expected_sql = build_quality_query(
        compiled_sql
    )

    require(
        query["sql"].strip()
        == expected_sql.strip(),
        f"Quality SQL mismatch: batch {batch.batch_id}",
    )

    return expected_sql


def validate_live_warehouse(
    client,
    report: dict,
    batches: list[ValidationBatch],
) -> None:
    """Compare the saved plan with current metadata."""

    partitions = discover_partitions(client)

    validate_batch_plan(
        partitions,
        batches,
    )

    table = client.get_table(
        f"{PROJECT_ID}."
        f"{WAREHOUSE_DATASET}."
        f"{WAREHOUSE_TABLE}"
    )

    require(
        table.require_partition_filter is True,
        "Warehouse partition protection disabled",
    )

    require(
        table.time_partitioning is not None
        and table.time_partitioning.field
        == "pickup_date"
        and table.time_partitioning.type_ == "DAY",
        "Warehouse partition configuration changed",
    )

    require(
        table.num_rows == report["warehouse_rows"],
        "Warehouse row count changed",
    )

    require(
        len(partitions) == report["total_partitions"],
        "Warehouse partition count changed",
    )

    require(
        sum(
            partition.pickup_date is not None
            for partition in partitions
        ) == report["dated_partitions"],
        "Dated partition count changed",
    )

    require(
        sum(
            partition.total_rows
            for partition in partitions
        ) == table.num_rows,
        "Live metadata row reconciliation failed",
    )

    null_rows = sum(
        partition.total_rows
        for partition in partitions
        if partition.pickup_date is None
    )

    require(
        null_rows
        == report["expected_null_partition_rows"],
        "Null-partition row count changed",
    )

    partition_lookup = {
        partition.pickup_date: partition
        for partition in partitions
        if partition.pickup_date is not None
    }

    for batch in batches:

        current_date = batch.start_date
        actual_rows = 0
        actual_bytes = 0
        actual_partitions = 0

        while current_date < batch.end_date:

            partition = partition_lookup[
                current_date
            ]

            actual_rows += partition.total_rows

            actual_bytes += partition.logical_bytes

            actual_partitions += 1

            current_date += timedelta(days=1)

        require(
            actual_rows == batch.expected_rows,
            f"Live row count changed: batch {batch.batch_id}",
        )

        require(
            actual_bytes == batch.logical_bytes,
            f"Live logical bytes changed: batch {batch.batch_id}",
        )

        require(
            actual_partitions == batch.partition_count,
            f"Live partition count changed: batch {batch.batch_id}",
        )


def preflight_validation(
    client,
    report_path: Path,
) -> tuple[dict, str, list[ValidationBatch]]:
    """Perform structural and live metadata checks."""

    report, fingerprint = load_validation_plan(
        report_path
    )

    validate_report_header(report)

    validate_report_age(report)

    batches = validate_report_batches(report)

    validate_report_queries(
        report,
        batches,
    )

    validate_live_warehouse(
        client,
        report,
        batches,
    )

    return report, fingerprint, batches
