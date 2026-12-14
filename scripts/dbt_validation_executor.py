
"""Controlled BigQuery execution for historical dbt validation."""

from __future__ import annotations

import hashlib
import re

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from google.cloud import bigquery

from scripts.dbt_validation_estimator import (
    PROJECT_ID,
    LOCATION,
    estimate_query,
)

from scripts.dbt_validation_runtime import (
    RuntimeBudget,
    require_nonnegative_integer,
)


QUERY_TIMEOUT_SECONDS = 300


def utc_now() -> str:
    """Return a timezone-aware UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class QueryExecutionResult:
    """Confirmed execution evidence for one query."""

    query_name: str
    job_id: str
    estimated_processed_bytes: int
    reserved_bytes: int
    actual_processed_bytes: int
    actual_billed_bytes: int
    started_at: str
    completed_at: str
    result: dict


def build_job_id(
    execution_id: str,
    query_name: str,
) -> str:
    """Generate a deterministic BigQuery job identifier."""

    if (
        not isinstance(execution_id, str)
        or re.fullmatch(
            r"[0-9a-f]{32}",
            execution_id,
        ) is None
    ):

        raise ValueError(
            "Invalid execution identifier"
        )

    if (
        not isinstance(query_name, str)
        or re.fullmatch(
            r"[a-z0-9_]{1,100}",
            query_name,
        ) is None
    ):

        raise ValueError(
            "Invalid query name"
        )

    identity = (
        f"{execution_id}:{query_name}"
    )

    fingerprint = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()

    return (
        f"nyc_taxi_validation_"
        f"{fingerprint}"
    )


def build_execution_config(
    maximum_bytes_billed: int,
) -> bigquery.QueryJobConfig:
    """Configure a controlled BigQuery query."""

    require_nonnegative_integer(
        maximum_bytes_billed,
        "maximum_bytes_billed",
    )

    if maximum_bytes_billed == 0:

        raise ValueError(
            "Query billing limit must be positive"
        )

    from scripts.dbt_validation_estimator import GIB

    if maximum_bytes_billed > GIB:

        raise ValueError(
            "Query billing limit exceeds 1 GiB"
        )

    return bigquery.QueryJobConfig(
        dry_run=False,
        use_query_cache=False,
        use_legacy_sql=False,
        maximum_bytes_billed=maximum_bytes_billed,
        priority=bigquery.QueryPriority.INTERACTIVE,
        labels={
            "application": "nyc-taxi-intelligence",
            "component": "historical-validation",
        },
    )


def validate_query_identity(
    query_name: str,
    trusted_sql: str,
) -> None:
    """Perform basic input checks before estimation."""

    if (
        not isinstance(query_name, str)
        or re.fullmatch(
            r"(batch_[1-9][0-9]*_(quality|coverage)"
            r"|null_partition)",
            query_name,
        ) is None
    ):

        raise ValueError(
            "Unexpected validation query name"
        )

    if (
        not isinstance(trusted_sql, str)
        or not trusted_sql.strip()
    ):

        raise ValueError(
            "Trusted SQL must not be empty"
        )

    if not trusted_sql.lstrip().upper().startswith(
        "SELECT"
    ):

        raise ValueError(
            "Expected a SELECT validation query"
        )


def execute_validation_query(
    client: bigquery.Client,
    budget: RuntimeBudget,
    execution_id: str,
    query_name: str,
    trusted_sql: str,
    record_event: Callable[[dict], None],
) -> QueryExecutionResult:
    """Execute one previously verified validation query."""

    if budget.blocked:

        raise RuntimeError(
            "Runtime budget is blocked"
        )

    if not callable(record_event):

        raise ValueError(
            "Execution event recorder is required"
        )

    validate_query_identity(
        query_name,
        trusted_sql,
    )

    job_id = build_job_id(
        execution_id,
        query_name,
    )

    estimate = estimate_query(
        client,
        query_name,
        trusted_sql,
    )

    reservation = budget.reserve(
        estimate
    )

    started_at = utc_now()

    try:

        job_config = build_execution_config(
            reservation.reserved_bytes
        )

        record_event(
            {
                "event": "SUBMISSION_INTENT",
                "execution_id": execution_id,
                "query_name": query_name,
                "job_id": job_id,
                "project_id": PROJECT_ID,
                "location": LOCATION,
                "timestamp": started_at,
                "estimated_processed_bytes": (
                    estimate.processed_bytes
                ),
                "maximum_bytes_billed": (
                    reservation.reserved_bytes
                ),
                "budget": budget.snapshot(),
            }
        )

    except BaseException:

        budget.release_unsubmitted(
            query_name
        )

        raise

    try:

        job = client.query(
            trusted_sql,
            job_config=job_config,
            job_id=job_id,
            project=PROJECT_ID,
            location=LOCATION,
            job_retry=None,
        )

        if job.job_id != job_id:

            raise RuntimeError(
                "Unexpected BigQuery job identifier"
            )

        rows = list(
            job.result(
                timeout=QUERY_TIMEOUT_SECONDS,
                job_retry=None,
            )
        )

        if job.state != "DONE":

            raise RuntimeError(
                "BigQuery job completion not confirmed"
            )

        if job.error_result is not None:

            raise RuntimeError(
                "BigQuery reported a job error"
            )

        actual_processed = (
            job.total_bytes_processed
        )

        actual_billed = (
            job.total_bytes_billed
        )

        require_nonnegative_integer(
            actual_processed,
            "actual_processed_bytes",
        )

        require_nonnegative_integer(
            actual_billed,
            "actual_billed_bytes",
        )

        budget.settle(
            query_name,
            actual_billed,
        )

    except BaseException as error:

        if (
            budget.snapshot()["active_query"]
            == query_name
        ):

            budget.mark_uncertain(
                query_name
            )

        record_event(
            {
                "event": "QUERY_EXECUTION_FAILED",
                "execution_id": execution_id,
                "query_name": query_name,
                "job_id": job_id,
                "timestamp": utc_now(),
                "error_type": type(error).__name__,
                "error": str(error),
                "budget": budget.snapshot(),
            }
        )

        raise

    completed_at = utc_now()

    try:

        if len(rows) != 1:

            raise RuntimeError(
                "Expected exactly one validation result row"
            )

        result = dict(
            rows[0].items()
        )

        evidence = QueryExecutionResult(
            query_name=query_name,
            job_id=job_id,
            estimated_processed_bytes=(
                estimate.processed_bytes
            ),
            reserved_bytes=(
                reservation.reserved_bytes
            ),
            actual_processed_bytes=(
                actual_processed
            ),
            actual_billed_bytes=(
                actual_billed
            ),
            started_at=started_at,
            completed_at=completed_at,
            result=result,
        )

    except BaseException as error:

        record_event(
            {
                "event": "QUERY_RESULT_INVALID",
                "execution_id": execution_id,
                "query_name": query_name,
                "job_id": job_id,
                "timestamp": utc_now(),
                "error": str(error),
                "actual_billed_bytes": actual_billed,
                "budget": budget.snapshot(),
            }
        )

        raise

    record_event(
        {
            "event": "QUERY_COMPLETED",
            "execution_id": execution_id,
            "query_name": query_name,
            "job_id": job_id,
            "timestamp": completed_at,
            "actual_processed_bytes": actual_processed,
            "actual_billed_bytes": actual_billed,
            "result": result,
            "budget": budget.snapshot(),
        }
    )

    return evidence
