
"""Automated historical dbt validation workload planner."""

from __future__ import annotations

import argparse
import json
import logging

from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from scripts.validate_dbt_history import (
    create_client,
    discover_partitions,
    build_batch_plan,
    validate_batch_plan,
    PROJECT_ID,
    LOCATION,
    WAREHOUSE_DATASET,
    WAREHOUSE_TABLE,
)

from scripts.dbt_validation_estimator import (
    compile_quality_test,
    build_quality_query,
    build_coverage_query,
    build_null_partition_query,
    estimate_query,
    enforce_query_budget,
    enforce_total_budget,
    DEFAULT_TOTAL_BUDGET,
    MIB,
    GIB,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
REPORT_DIRECTORY = PROJECT_ROOT / "reports"

LOGGER = logging.getLogger(__name__)


def save_report(report: dict) -> Path:
    """Save a machine-readable estimation report."""

    REPORT_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    report_path = REPORT_DIRECTORY / (
        f"dbt_validation_plan_{report['run_id']}.json"
    )

    temporary_path = report_path.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(
            report,
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(report_path)

    return report_path


def plan_workload(
    client,
    batch_days: int = 7,
    batch_limit: int | None = None,
) -> dict:
    """Discover, compile and estimate historical queries."""

    if batch_days < 1:
        raise ValueError(
            "batch_days must be at least 1"
        )

    if batch_limit is not None and batch_limit < 1:
        raise ValueError(
            "batch_limit must be at least 1"
        )

    partitions = discover_partitions(client)

    batches = build_batch_plan(
        partitions,
        batch_days=batch_days,
    )

    validate_batch_plan(
        partitions,
        batches,
    )

    table = client.get_table(
        f"{PROJECT_ID}."
        f"{WAREHOUSE_DATASET}."
        f"{WAREHOUSE_TABLE}"
    )

    total_rows = sum(
        partition.total_rows
        for partition in partitions
    )

    null_rows = sum(
        partition.total_rows
        for partition in partitions
        if partition.pickup_date is None
    )

    planned_rows = sum(
        batch.expected_rows
        for batch in batches
    )

    if total_rows != table.num_rows:
        raise RuntimeError(
            "Warehouse metadata reconciliation failed"
        )

    if planned_rows + null_rows != total_rows:
        raise RuntimeError(
            "Historical batch reconciliation failed"
        )

    if not table.require_partition_filter:
        raise RuntimeError(
            "Warehouse partition protection is disabled"
        )

    if (
        table.time_partitioning is None
        or table.time_partitioning.field != "pickup_date"
    ):
        raise RuntimeError(
            "Unexpected warehouse partition configuration"
        )

    selected_batches = (
        batches
        if batch_limit is None
        else batches[:batch_limit]
    )

    if not selected_batches:
        raise RuntimeError(
            "No dated validation batches available"
        )

    full_workload = (
        len(selected_batches) == len(batches)
    )

    LOGGER.info(
        "Warehouse rows: %s",
        f"{total_rows:,}",
    )

    LOGGER.info(
        "Total historical batches: %s",
        len(batches),
    )

    LOGGER.info(
        "Selected historical batches: %s",
        len(selected_batches),
    )

    estimates = []
    query_details = []
    batch_details = []

    def estimate_and_register(
        query_name: str,
        sql: str,
        batch_id: int | None,
        query_type: str,
    ):
        """Estimate and enforce both processing budgets."""

        estimate = estimate_query(
            client,
            query_name,
            sql,
        )

        enforce_query_budget(estimate)

        estimates.append(estimate)

        cumulative_bytes = enforce_total_budget(
            estimates
        )

        query_details.append({
            "batch_id": batch_id,
            "query_type": query_type,
            "query_name": estimate.query_name,
            "processed_bytes": estimate.processed_bytes,
            "budgeted_bytes": estimate.budgeted_bytes,
            "sql": sql,
        })

        LOGGER.info(
            "%s | Estimated: %.2f MiB | "
            "Budgeted: %.2f MiB | "
            "Cumulative: %.4f GiB",
            query_name,
            estimate.processed_bytes / MIB,
            estimate.budgeted_bytes / MIB,
            cumulative_bytes / GIB,
        )

        return estimate

    for index, batch in enumerate(
        selected_batches,
        start=1,
    ):
        LOGGER.info(
            "Estimating batch %s/%s | "
            "%s to %s (exclusive) | "
            "Expected rows: %s",
            index,
            len(selected_batches),
            batch.start_date,
            batch.end_date,
            f"{batch.expected_rows:,}",
        )

        compiled_sql = compile_quality_test(
            batch.start_date,
            batch.end_date,
        )

        quality_estimate = estimate_and_register(
            query_name=f"batch_{batch.batch_id}_quality",
            sql=build_quality_query(compiled_sql),
            batch_id=batch.batch_id,
            query_type="quality",
        )

        coverage_estimate = estimate_and_register(
            query_name=f"batch_{batch.batch_id}_coverage",
            sql=build_coverage_query(
                batch.start_date,
                batch.end_date,
            ),
            batch_id=batch.batch_id,
            query_type="coverage",
        )

        batch_details.append({
            **asdict(batch),
            "quality_processed_bytes": (
                quality_estimate.processed_bytes
            ),
            "coverage_processed_bytes": (
                coverage_estimate.processed_bytes
            ),
            "total_budgeted_bytes": (
                quality_estimate.budgeted_bytes
                + coverage_estimate.budgeted_bytes
            ),
        })

    null_estimate = estimate_and_register(
        query_name="null_partition",
        sql=build_null_partition_query(),
        batch_id=None,
        query_type="null_partition",
    )

    expected_query_count = (
        len(selected_batches) * 2 + 1
    )

    if len(estimates) != expected_query_count:
        raise RuntimeError(
            "Query count reconciliation failed"
        )

    total_budgeted_bytes = enforce_total_budget(
        estimates
    )

    total_processed_bytes = sum(
        estimate.processed_bytes
        for estimate in estimates
    )

    selected_rows = sum(
        batch.expected_rows
        for batch in selected_batches
    )

    if full_workload:
        if selected_rows + null_rows != total_rows:
            raise RuntimeError(
                "Full workload row reconciliation failed"
            )

    report = {
        "report_version": "1.0.0",
        "run_id": uuid4().hex,
        "created_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "ESTIMATED",
        "mode": "DRY_RUN",
        "project_id": PROJECT_ID,
        "location": LOCATION,
        "warehouse_dataset": WAREHOUSE_DATASET,
        "warehouse_table": WAREHOUSE_TABLE,
        "batch_days": batch_days,
        "full_workload": full_workload,
        "warehouse_rows": total_rows,
        "total_partitions": len(partitions),
        "dated_partitions": sum(
            partition.pickup_date is not None
            for partition in partitions
        ),
        "total_historical_batches": len(batches),
        "selected_batches": len(selected_batches),
        "selected_expected_rows": selected_rows,
        "expected_null_partition_rows": null_rows,
        "expected_query_count": expected_query_count,
        "estimated_query_count": len(estimates),
        "total_processed_bytes": total_processed_bytes,
        "total_budgeted_bytes": total_budgeted_bytes,
        "maximum_individual_budgeted_bytes": max(
            estimate.budgeted_bytes
            for estimate in estimates
        ),
        "individual_budget_bytes": GIB,
        "cumulative_budget_bytes": DEFAULT_TOTAL_BUDGET,
        "remaining_budget_bytes": (
            DEFAULT_TOTAL_BUDGET
            - total_budgeted_bytes
        ),
        "null_partition_budgeted_bytes": (
            null_estimate.budgeted_bytes
        ),
        "individual_budget_check": "PASS",
        "cumulative_budget_check": "PASS",
        "historical_data_queries_executed": False,
        "batches": batch_details,
        "queries": query_details,
    }

    return report


def print_summary(report: dict) -> None:
    """Display the workload estimation summary."""

    print("\nHISTORICAL VALIDATION ESTIMATION")
    print("=" * 60)

    print(
        "Full workload:",
        report["full_workload"],
    )

    print(
        "Warehouse rows:",
        f"{report['warehouse_rows']:,}",
    )

    print(
        "Selected batches:",
        report["selected_batches"],
    )

    print(
        "Selected expected rows:",
        f"{report['selected_expected_rows']:,}",
    )

    print(
        "Estimated queries:",
        report["estimated_query_count"],
    )

    print(
        "Estimated processing GiB:",
        round(
            report["total_processed_bytes"] / GIB,
            4,
        ),
    )

    print(
        "Budgeted processing GiB:",
        round(
            report["total_budgeted_bytes"] / GIB,
            4,
        ),
    )

    print(
        "Largest individual query MiB:",
        round(
            report[
                "maximum_individual_budgeted_bytes"
            ] / MIB,
            2,
        ),
    )

    print(
        "Cumulative budget GiB:",
        report["cumulative_budget_bytes"] / GIB,
    )

    print(
        "Remaining budget GiB:",
        round(
            report["remaining_budget_bytes"] / GIB,
            4,
        ),
    )

    print(
        "Individual budget check:",
        report["individual_budget_check"],
    )

    print(
        "Cumulative budget check:",
        report["cumulative_budget_check"],
    )

    print(
        "Historical data queries executed:",
        report["historical_data_queries_executed"],
    )


def main() -> None:

    parser = argparse.ArgumentParser(
        description=(
            "Estimate historical dbt validation workloads "
            "without executing trip validation queries."
        )
    )

    parser.add_argument(
        "--batch-days",
        type=int,
        default=7,
        help="Maximum consecutive dates per batch.",
    )

    parser.add_argument(
        "--limit-batches",
        type=int,
        default=None,
        help="Estimate only the first N batches.",
    )

    args = parser.parse_args()

    if args.batch_days < 1:
        parser.error(
            "--batch-days must be at least 1"
        )

    if (
        args.limit_batches is not None
        and args.limit_batches < 1
    ):
        parser.error(
            "--limit-batches must be at least 1"
        )

    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | "
            "%(levelname)s | %(message)s"
        ),
    )

    client = create_client()

    try:
        report = plan_workload(
            client,
            batch_days=args.batch_days,
            batch_limit=args.limit_batches,
        )

        report_path = save_report(report)

        print_summary(report)

        print(
            "\nReport saved:",
            report_path,
        )

    finally:
        client.close()


if __name__ == "__main__":
    main()
