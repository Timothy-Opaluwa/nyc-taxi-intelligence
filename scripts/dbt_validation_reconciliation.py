
"""Quality and coverage reconciliation for historical validation."""

from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import date, timedelta

from scripts.validate_dbt_history import (
    ValidationBatch,
)

from scripts.dbt_validation_executor import (
    QueryExecutionResult,
)

from scripts.dbt_validation_runtime import (
    require_nonnegative_integer,
)


class ReconciliationError(RuntimeError):
    """Raised when validation evidence violates its contract."""


def require(condition: bool, message: str) -> None:
    """Stop reconciliation when a requirement is violated."""

    if not condition:

        raise ReconciliationError(message)


def require_fields(
    result: dict,
    expected_fields: set[str],
) -> None:
    """Verify that a result contains exactly the required fields."""

    require(
        isinstance(result, dict),
        "Validation result must be a dictionary",
    )

    actual_fields = set(result)

    missing_fields = expected_fields - actual_fields

    unexpected_fields = actual_fields - expected_fields

    require(
        not missing_fields,
        f"Missing result fields: {sorted(missing_fields)}",
    )

    require(
        not unexpected_fields,
        f"Unexpected result fields: {sorted(unexpected_fields)}",
    )


def require_date(
    value,
    field_name: str,
) -> date:
    """Require a BigQuery DATE result."""

    require(
        type(value) is date,
        f"Invalid date field: {field_name}",
    )

    return value


def require_boolean(
    value,
    field_name: str,
) -> bool:
    """Require an actual Boolean result."""

    require(
        type(value) is bool,
        f"Invalid Boolean field: {field_name}",
    )

    return value


@dataclass(frozen=True)
class BatchValidationResult:
    """Reconciled validation evidence for one historical batch."""

    batch_id: int
    start_date: date
    end_date: date
    expected_rows: int
    validated_rows: int
    days_covered: int
    accepted_records: int
    flagged_records: int
    quality_failures: int
    quality_job_id: str
    coverage_job_id: str
    actual_billed_bytes: int
    status: str


@dataclass(frozen=True)
class WarehouseValidationResult:
    """Reconciled evidence for the complete warehouse workload."""

    expected_rows: int
    validated_rows: int
    expected_batches: int
    completed_batches: int
    days_covered: int
    accepted_records: int
    flagged_records: int
    quality_failures: int
    null_pickup_date_records: int
    completed_queries: int
    actual_billed_bytes: int
    status: str


def validate_quality_result(
    evidence: QueryExecutionResult,
    batch: ValidationBatch,
) -> int:
    """Verify that the dbt quality query passed."""

    expected_name = (
        f"batch_{batch.batch_id}_quality"
    )

    require(
        evidence.query_name == expected_name,
        "Quality query identity mismatch",
    )

    result = evidence.result

    require_fields(
        result,
        {
            "failures",
            "should_warn",
            "should_error",
        },
    )

    failures = result["failures"]

    require_nonnegative_integer(
        failures,
        "failures",
    )

    should_warn = require_boolean(
        result["should_warn"],
        "should_warn",
    )

    should_error = require_boolean(
        result["should_error"],
        "should_error",
    )

    require(
        should_warn == (failures != 0),
        "Quality warning flag is inconsistent",
    )

    require(
        should_error == (failures != 0),
        "Quality error flag is inconsistent",
    )

    require(
        failures == 0,
        (
            f"Quality validation failed: "
            f"batch {batch.batch_id}, "
            f"{failures} violations"
        ),
    )

    return failures


def validate_coverage_result(
    evidence: QueryExecutionResult,
    batch: ValidationBatch,
) -> dict:
    """Verify historical batch coverage and record counts."""

    expected_name = (
        f"batch_{batch.batch_id}_coverage"
    )

    require(
        evidence.query_name == expected_name,
        "Coverage query identity mismatch",
    )

    result = evidence.result

    require_fields(
        result,
        {
            "total_records",
            "days_covered",
            "first_date",
            "last_date",
            "accepted_records",
            "flagged_records",
        },
    )

    for field in (
        "total_records",
        "days_covered",
        "accepted_records",
        "flagged_records",
    ):

        require_nonnegative_integer(
            result[field],
            field,
        )

    require(
        batch.expected_rows > 0,
        "Historical batch must contain records",
    )

    require(
        result["total_records"] == batch.expected_rows,
        (
            f"Batch row count mismatch: "
            f"batch {batch.batch_id}"
        ),
    )

    require(
        result["days_covered"] == batch.partition_count,
        (
            f"Batch partition coverage mismatch: "
            f"batch {batch.batch_id}"
        ),
    )

    first_date = require_date(
        result["first_date"],
        "first_date",
    )

    last_date = require_date(
        result["last_date"],
        "last_date",
    )

    require(
        first_date == batch.start_date,
        (
            f"Batch first date mismatch: "
            f"batch {batch.batch_id}"
        ),
    )

    require(
        last_date == batch.end_date - timedelta(days=1),
        (
            f"Batch last date mismatch: "
            f"batch {batch.batch_id}"
        ),
    )

    require(
        (
            result["accepted_records"]
            + result["flagged_records"]
        ) == result["total_records"],
        (
            f"Quality status reconciliation failed: "
            f"batch {batch.batch_id}"
        ),
    )

    return dict(result)


def validate_null_partition_result(
    evidence: QueryExecutionResult,
    expected_null_rows: int,
) -> int:
    """Verify that no records have a missing pickup date."""

    require(
        evidence.query_name == "null_partition",
        "Null-partition query identity mismatch",
    )

    require_nonnegative_integer(
        expected_null_rows,
        "expected_null_rows",
    )

    require_fields(
        evidence.result,
        {"null_pickup_date_records"},
    )

    actual_null_rows = evidence.result[
        "null_pickup_date_records"
    ]

    require_nonnegative_integer(
        actual_null_rows,
        "null_pickup_date_records",
    )

    require(
        actual_null_rows == expected_null_rows,
        "Null-partition row count mismatch",
    )

    require(
        actual_null_rows == 0,
        "Unexpected records with null pickup dates",
    )

    return actual_null_rows


def validate_billing_evidence(
    evidence: QueryExecutionResult,
) -> int:
    """Verify confirmed billing evidence."""

    require(
        isinstance(evidence.job_id, str)
        and bool(evidence.job_id.strip()),
        "Missing BigQuery job identifier",
    )

    require_nonnegative_integer(
        evidence.actual_billed_bytes,
        "actual_billed_bytes",
    )

    require_nonnegative_integer(
        evidence.reserved_bytes,
        "reserved_bytes",
    )

    require(
        evidence.actual_billed_bytes
        <= evidence.reserved_bytes,
        "Actual billing exceeded reserved allowance",
    )

    return evidence.actual_billed_bytes


def reconcile_batch(
    batch: ValidationBatch,
    quality_evidence: QueryExecutionResult,
    coverage_evidence: QueryExecutionResult,
) -> BatchValidationResult:
    """Combine quality and coverage evidence for one batch."""

    failures = validate_quality_result(
        quality_evidence,
        batch,
    )

    coverage = validate_coverage_result(
        coverage_evidence,
        batch,
    )

    quality_billed = validate_billing_evidence(
        quality_evidence,
    )

    coverage_billed = validate_billing_evidence(
        coverage_evidence,
    )

    require(
        quality_evidence.job_id
        != coverage_evidence.job_id,
        "Duplicate BigQuery job identifier",
    )

    return BatchValidationResult(
        batch_id=batch.batch_id,
        start_date=batch.start_date,
        end_date=batch.end_date,
        expected_rows=batch.expected_rows,
        validated_rows=coverage["total_records"],
        days_covered=coverage["days_covered"],
        accepted_records=coverage["accepted_records"],
        flagged_records=coverage["flagged_records"],
        quality_failures=failures,
        quality_job_id=quality_evidence.job_id,
        coverage_job_id=coverage_evidence.job_id,
        actual_billed_bytes=(
            quality_billed + coverage_billed
        ),
        status="PASS",
    )


def reconcile_warehouse(
    planned_batches: list[ValidationBatch],
    completed_batches: list[BatchValidationResult],
    null_evidence: QueryExecutionResult,
    expected_warehouse_rows: int,
    expected_null_rows: int,
    runtime_budget_snapshot: dict,
) -> WarehouseValidationResult:
    """Reconcile the complete historical validation workload."""

    require_nonnegative_integer(
        expected_warehouse_rows,
        "expected_warehouse_rows",
    )

    require(
        bool(planned_batches),
        "No historical batches planned",
    )

    planned_lookup = {
        batch.batch_id: batch
        for batch in planned_batches
    }

    require(
        len(planned_lookup) == len(planned_batches),
        "Duplicate planned batch identifier",
    )

    completed_lookup = {
        batch.batch_id: batch
        for batch in completed_batches
    }

    require(
        len(completed_lookup) == len(completed_batches),
        "Duplicate completed batch identifier",
    )

    require(
        set(planned_lookup) == set(completed_lookup),
        "Incomplete historical batch coverage",
    )

    require(
        (
            sum(
                batch.expected_rows
                for batch in planned_batches
            )
            + expected_null_rows
        ) == expected_warehouse_rows,
        "Planned warehouse row count mismatch",
    )

    null_rows = validate_null_partition_result(
        null_evidence,
        expected_null_rows,
    )

    null_billed = validate_billing_evidence(
        null_evidence,
    )

    job_ids = {null_evidence.job_id}

    validated_rows = 0

    accepted_records = 0

    flagged_records = 0

    quality_failures = 0

    days_covered = 0

    actual_billed_bytes = null_billed

    for batch_id, planned in planned_lookup.items():

        completed = completed_lookup[batch_id]

        require(
            completed.status == "PASS",
            f"Batch validation not passed: {batch_id}",
        )

        require(
            completed.start_date == planned.start_date
            and completed.end_date == planned.end_date,
            f"Completed batch date mismatch: {batch_id}",
        )

        for field in (
            "expected_rows",
            "validated_rows",
            "days_covered",
            "accepted_records",
            "flagged_records",
            "quality_failures",
            "actual_billed_bytes",
        ):

            require_nonnegative_integer(
                getattr(completed, field),
                field,
            )

        require(
            completed.expected_rows == planned.expected_rows
            and completed.validated_rows == planned.expected_rows,
            f"Completed batch row mismatch: {batch_id}",
        )

        require(
            completed.days_covered == planned.partition_count,
            f"Completed batch coverage mismatch: {batch_id}",
        )

        require(
            completed.quality_failures == 0,
            f"Completed batch has quality failures: {batch_id}",
        )

        require(
            (
                completed.accepted_records
                + completed.flagged_records
            ) == completed.validated_rows,
            f"Completed batch status mismatch: {batch_id}",
        )

        for job_id in (
            completed.quality_job_id,
            completed.coverage_job_id,
        ):

            require(
                isinstance(job_id, str)
                and bool(job_id.strip()),
                "Missing completed job identifier",
            )

            require(
                job_id not in job_ids,
                "Duplicate BigQuery job identifier",
            )

            job_ids.add(job_id)

        validated_rows += completed.validated_rows

        accepted_records += completed.accepted_records

        flagged_records += completed.flagged_records

        quality_failures += completed.quality_failures

        days_covered += completed.days_covered

        actual_billed_bytes += completed.actual_billed_bytes

    validated_rows += null_rows

    require(
        validated_rows == expected_warehouse_rows,
        "Final warehouse row reconciliation failed",
    )

    require(
        accepted_records + flagged_records == validated_rows,
        "Final quality status reconciliation failed",
    )

    expected_query_count = (
        2 * len(planned_batches) + 1
    )

    require(
        len(job_ids) == expected_query_count,
        "Final job count reconciliation failed",
    )

    require(
        runtime_budget_snapshot["blocked"] is False,
        "Runtime budget is blocked",
    )

    for field in (
        "actual_billed_bytes",
        "reserved_bytes",
        "uncertain_bytes",
        "completed_queries",
        "remaining_bytes",
        "total_budget_bytes",
    ):

        require_nonnegative_integer(
            runtime_budget_snapshot[field],
            field,
        )

    require(
        runtime_budget_snapshot["reserved_bytes"] == 0,
        "Unsettled query reservation remains",
    )

    require(
        runtime_budget_snapshot["uncertain_bytes"] == 0,
        "Uncertain billing allowance remains",
    )

    require(
        runtime_budget_snapshot["active_query"] is None,
        "An active query remains",
    )

    require(
        runtime_budget_snapshot["uncertain_queries"] == [],
        "Uncertain query identities remain",
    )

    require(
        runtime_budget_snapshot["completed_queries"]
        == expected_query_count,
        "Runtime completed query count mismatch",
    )

    require(
        runtime_budget_snapshot["actual_billed_bytes"]
        == actual_billed_bytes,
        "Final billing reconciliation failed",
    )

    require(
        (
            actual_billed_bytes
            + runtime_budget_snapshot["remaining_bytes"]
        ) == runtime_budget_snapshot["total_budget_bytes"],
        "Final budget accounting mismatch",
    )

    return WarehouseValidationResult(
        expected_rows=expected_warehouse_rows,
        validated_rows=validated_rows,
        expected_batches=len(planned_batches),
        completed_batches=len(completed_batches),
        days_covered=days_covered,
        accepted_records=accepted_records,
        flagged_records=flagged_records,
        quality_failures=quality_failures,
        null_pickup_date_records=null_rows,
        completed_queries=expected_query_count,
        actual_billed_bytes=actual_billed_bytes,
        status="PASS",
    )


def result_to_dict(
    result: BatchValidationResult | WarehouseValidationResult,
) -> dict:
    """Convert reconciled evidence into a dictionary."""

    return asdict(result)
