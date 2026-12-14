
"""Controlled orchestration of historical dbt validation."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from scripts.dbt_validation_estimator import (
    build_coverage_query,
    build_null_partition_query,
)

from scripts.dbt_validation_preflight import (
    preflight_validation,
    validate_quality_sql,
    validate_live_warehouse,
)

from scripts.dbt_validation_runtime import (
    RuntimeBudget,
)

from scripts.dbt_validation_executor import (
    execute_validation_query,
)

from scripts.dbt_validation_reconciliation import (
    reconcile_batch,
    reconcile_warehouse,
    validate_quality_result,
    validate_null_partition_result,
    result_to_dict,
)

from scripts.dbt_validation_audit import (
    ExecutionAuditJournal,
    AUDIT_DIRECTORY,
    inspect_execution_state,
)


from scripts.dbt_validation_identity import (
    calculate_workload_fingerprint,
)

from scripts.dbt_validation_lock import (
    HistoricalExecutionLock,
    LOCK_DIRECTORY,
)


class OrchestrationError(RuntimeError):
    """Raised when controlled orchestration cannot proceed."""


@dataclass(frozen=True)
class HistoricalValidationResult:
    """Final evidence from a historical validation execution."""

    execution_id: str

    plan_fingerprint: str

    audit_path: str

    warehouse_result: dict

    runtime_budget: dict


def index_planned_queries(report: dict) -> dict:
    """Index previously validated query definitions."""

    indexed = {}

    for query in report["queries"]:

        query_name = query["query_name"]

        if query_name in indexed:

            raise OrchestrationError(
                f"Duplicate planned query: {query_name}"
            )

        indexed[query_name] = query

    return indexed


def prepare_trusted_queries(
    report: dict,
    batches: list,
) -> dict[str, str]:
    """Regenerate and verify SQL before query execution."""

    planned_queries = index_planned_queries(
        report
    )

    trusted_queries = {}

    for batch in batches:

        quality_name = (
            f"batch_{batch.batch_id}_quality"
        )

        coverage_name = (
            f"batch_{batch.batch_id}_coverage"
        )

        quality_sql = validate_quality_sql(
            planned_queries[quality_name],
            batch,
        )

        coverage_sql = build_coverage_query(
            batch.start_date,
            batch.end_date,
        )

        if (
            coverage_sql.strip()
            != planned_queries[coverage_name]["sql"].strip()
        ):

            raise OrchestrationError(
                f"Coverage SQL mismatch: {coverage_name}"
            )

        trusted_queries[quality_name] = quality_sql

        trusted_queries[coverage_name] = coverage_sql

    null_sql = build_null_partition_query()

    if (
        null_sql.strip()
        != planned_queries["null_partition"]["sql"].strip()
    ):

        raise OrchestrationError(
            "Null partition SQL mismatch"
        )

    trusted_queries["null_partition"] = null_sql

    if set(trusted_queries) != set(planned_queries):

        raise OrchestrationError(
            "Trusted query coverage mismatch"
        )

    return trusted_queries


def execute_historical_validation(
    client,
    report_path: Path,
    *,
    authorize_execution: bool = False,
    audit_directory: Path = AUDIT_DIRECTORY,
    lock_directory: Path = LOCK_DIRECTORY,
) -> HistoricalValidationResult:
    """Coordinate the complete historical validation workload."""

    # Fail before preflight or query submission unless
    # execution has been explicitly authorized.

    if authorize_execution is not True:

        raise OrchestrationError(
            "Historical execution has not been authorized"
        )

    report, fingerprint, batches = (
        preflight_validation(
            client,
            Path(report_path),
        )
    )

    if report["expected_null_partition_rows"] != 0:

        raise OrchestrationError(
            "Unexpected null partition records in plan"
        )

    trusted_queries = prepare_trusted_queries(
        report,
        batches,
    )

    expected_query_count = (
        2 * len(batches) + 1
    )

    if len(trusted_queries) != expected_query_count:

        raise OrchestrationError(
            "Unexpected trusted query count"
        )

    workload_fingerprint = calculate_workload_fingerprint(report)

    execution_id = uuid4().hex

    budget = RuntimeBudget(
        total_budget=report[
            "cumulative_budget_bytes"
        ],
        individual_budget=report[
            "individual_budget_bytes"
        ],
    )

    execution_lock = HistoricalExecutionLock(
        plan_fingerprint=fingerprint,
        directory=Path(lock_directory),
        workload_fingerprint=workload_fingerprint,
    )

    with execution_lock:

        # Recheck warehouse metadata while holding
        # exclusive execution ownership.

        validate_live_warehouse(
            client,
            report,
            batches,
        )

        journal = ExecutionAuditJournal(
            execution_id=execution_id,
            plan_fingerprint=fingerprint,
            directory=Path(audit_directory),
        )

        completed_batches = []

        def execute_query(query_name):

            execution_lock.verify_ownership()

            return execute_validation_query(
                client=client,
                budget=budget,
                execution_id=execution_id,
                query_name=query_name,
                trusted_sql=trusted_queries[query_name],
                record_event=journal.record_event,
            )

        try:

            # Validate the null partition first.

            null_evidence = execute_query(
                "null_partition"
            )

            validate_null_partition_result(
                null_evidence,
                report["expected_null_partition_rows"],
            )

            # Execute historical batches sequentially.

            for batch in batches:

                quality_name = (
                    f"batch_{batch.batch_id}_quality"
                )

                coverage_name = (
                    f"batch_{batch.batch_id}_coverage"
                )

                quality_evidence = execute_query(
                    quality_name
                )

                # Stop immediately if quality validation fails.

                validate_quality_result(
                    quality_evidence,
                    batch,
                )

                coverage_evidence = execute_query(
                    coverage_name
                )

                batch_result = reconcile_batch(
                    batch,
                    quality_evidence,
                    coverage_evidence,
                )

                journal.record_event(
                    {
                        "event": "BATCH_RECONCILED",
                        "batch_id": batch.batch_id,
                        "result": result_to_dict(
                            batch_result
                        ),
                    }
                )

                completed_batches.append(
                    batch_result
                )

            # Verify that warehouse metadata remains consistent.

            validate_live_warehouse(
                client,
                report,
                batches,
            )

            budget_snapshot = budget.snapshot()

            warehouse_result = reconcile_warehouse(
                planned_batches=batches,
                completed_batches=completed_batches,
                null_evidence=null_evidence,
                expected_warehouse_rows=report[
                    "warehouse_rows"
                ],
                expected_null_rows=report[
                    "expected_null_partition_rows"
                ],
                runtime_budget_snapshot=budget_snapshot,
            )

            warehouse_data = result_to_dict(
                warehouse_result
            )

            # Verify the journal before recording success.

            audit_state = inspect_execution_state(
                journal.path
            )

            if audit_state["unresolved_queries"]:

                raise OrchestrationError(
                    "Unresolved queries remain in audit journal"
                )

            if set(audit_state["completed_queries"]) != set(
                trusted_queries
            ):

                raise OrchestrationError(
                    "Audit query coverage mismatch"
                )

            if audit_state["reconciled_batches"] != len(
                batches
            ):

                raise OrchestrationError(
                    "Audit batch coverage mismatch"
                )

            execution_lock.verify_ownership()

            journal.record_event(
                {
                    "event": "EXECUTION_COMPLETED",
                    "warehouse_result": warehouse_data,
                    "runtime_budget": budget_snapshot,
                }
            )

        except BaseException as error:

            # Preserve failure evidence where storage remains
            # available. Never hide the original exception.

            try:

                journal.record_event(
                    {
                        "event": "EXECUTION_FAILED",
                        "error_type": type(error).__name__,
                        "error_message": str(error),
                        "runtime_budget": budget.snapshot(),
                        "completed_batches": len(
                            completed_batches
                        ),
                    }
                )

            except BaseException as audit_error:

                error.add_note(
                    "Failure evidence could not be persisted: "
                    f"{type(audit_error).__name__}: "
                    f"{audit_error}"
                )

            raise

        return HistoricalValidationResult(
            execution_id=execution_id,
            plan_fingerprint=fingerprint,
            audit_path=str(journal.path),
            warehouse_result=warehouse_data,
            runtime_budget=budget_snapshot,
        )
