
"""Cost estimation for historical dbt data quality validation."""

from __future__ import annotations

import shutil
import subprocess
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from google.cloud import bigquery


PROJECT_ID = "stellar-polymer-513812-r1"
LOCATION = "us-central1"
ANALYTICS_DATASET = "nyc_taxi_analytics"

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DBT_PROJECT_DIR = (
    PROJECT_ROOT / "dbt" / "nyc_taxi_analytics"
)

TEST_NAME = "assert_stg_yellow_trips_quality"

COMPILED_TEST_PATH = (
    DBT_PROJECT_DIR
    / "target"
    / "compiled"
    / "nyc_taxi_analytics"
    / "tests"
    / f"{TEST_NAME}.sql"
)

MIB = 1024 ** 2
GIB = 1024 ** 3

MAXIMUM_BYTES_BILLED = GIB
DEFAULT_TOTAL_BUDGET = 25 * GIB


@dataclass(frozen=True)
class QueryEstimate:
    """Estimated processing and billing allowance."""

    query_name: str
    processed_bytes: int
    budgeted_bytes: int


def validate_date_interval(
    start_date: date,
    end_date: date,
) -> None:
    """Reject invalid historical date intervals."""

    if type(start_date) is not date:
        raise TypeError("start_date must be a date")

    if type(end_date) is not date:
        raise TypeError("end_date must be a date")

    if start_date >= end_date:
        raise ValueError(
            "start_date must precede end_date"
        )


def compile_quality_test(
    start_date: date,
    end_date: date,
) -> str:
    """Compile the existing dbt test for one date interval."""

    validate_date_interval(start_date, end_date)

    dbt_executable = shutil.which("dbt")

    if dbt_executable is None:
        raise RuntimeError(
            "dbt executable not found"
        )

    variables = (
        "{"
        f"quality_start_date: '{start_date.isoformat()}', "
        f"quality_end_date: '{end_date.isoformat()}'"
        "}"
    )

    command = [
        dbt_executable,
        "compile",
        "--select",
        TEST_NAME,
        "--target",
        "portfolio",
        "--vars",
        variables,
    ]

    # Prevent accidental reuse of stale compiled SQL.
    COMPILED_TEST_PATH.unlink(missing_ok=True)

    result = subprocess.run(
        command,
        cwd=DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
        check=False,
    )

    if result.returncode != 0:
        raise RuntimeError(
            "dbt compilation failed:\n"
            f"{result.stdout}\n"
            f"{result.stderr}"
        )

    if not COMPILED_TEST_PATH.is_file():
        raise RuntimeError(
            "Compiled dbt test was not generated"
        )

    sql = COMPILED_TEST_PATH.read_text(
        encoding="utf-8"
    ).strip().rstrip(";")

    normalized_sql = " ".join(
        sql.lower().split()
    )

    expected_start = (
        f"pickup_date >= date '{start_date.isoformat()}'"
    )

    expected_end = (
        f"pickup_date < date '{end_date.isoformat()}'"
    )

    if expected_start not in normalized_sql:
        raise RuntimeError(
            "Compiled SQL start date verification failed"
        )

    if expected_end not in normalized_sql:
        raise RuntimeError(
            "Compiled SQL end date verification failed"
        )

    return sql


def build_quality_query(test_sql: str) -> str:
    """Wrap the compiled test in a failure-count query."""

    if not test_sql.strip():
        raise ValueError("Compiled test SQL is empty")

    return f"""
        SELECT
            COUNT(*) AS failures,
            COUNT(*) != 0 AS should_warn,
            COUNT(*) != 0 AS should_error
        FROM (
            {test_sql.strip().rstrip(";")}
        ) AS validation_result
    """


def build_coverage_query(
    start_date: date,
    end_date: date,
) -> str:
    """Build a partition-aware coverage query."""

    validate_date_interval(start_date, end_date)

    return f"""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT pickup_date) AS days_covered,
            MIN(pickup_date) AS first_date,
            MAX(pickup_date) AS last_date,
            COUNTIF(
                quality_status = 'ACCEPTED'
            ) AS accepted_records,
            COUNTIF(
                quality_status = 'FLAGGED'
            ) AS flagged_records
        FROM
            `{PROJECT_ID}.{ANALYTICS_DATASET}.stg_yellow_trips`
        WHERE
            pickup_date >= DATE '{start_date.isoformat()}'
            AND pickup_date < DATE '{end_date.isoformat()}'
    """


def build_null_partition_query() -> str:
    """Check records excluded from ordinary date intervals."""

    return f"""
        SELECT
            COUNT(*) AS null_pickup_date_records
        FROM
            `{PROJECT_ID}.{ANALYTICS_DATASET}.stg_yellow_trips`
        WHERE pickup_date IS NULL
    """


def calculate_budgeted_bytes(
    processed_bytes: int,
) -> int:
    """Apply a planning allowance for billing minimums."""

    if processed_bytes < 0:
        raise ValueError(
            "Processed bytes cannot be negative"
        )

    rounded_bytes = (
        (processed_bytes + MIB - 1) // MIB
    ) * MIB

    return max(10 * MIB, rounded_bytes)


def estimate_query(
    client: bigquery.Client,
    query_name: str,
    sql: str,
) -> QueryEstimate:
    """Estimate processing without executing a data query."""

    if not sql.strip():
        raise ValueError("Query SQL cannot be empty")

    job_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
    )

    job = client.query(
        sql,
        job_config=job_config,
        location=LOCATION,
    )

    processed_bytes = job.total_bytes_processed

    if processed_bytes is None:
        raise RuntimeError(
            f"No processing estimate for {query_name}"
        )

    processed_bytes = int(processed_bytes)

    budgeted_bytes = calculate_budgeted_bytes(
        processed_bytes
    )

    return QueryEstimate(
        query_name=query_name,
        processed_bytes=processed_bytes,
        budgeted_bytes=budgeted_bytes,
    )


def enforce_query_budget(
    estimate: QueryEstimate,
    maximum_bytes: int = MAXIMUM_BYTES_BILLED,
) -> None:
    """Reject queries exceeding the individual allowance."""

    if maximum_bytes <= 0:
        raise ValueError(
            "Maximum query allowance must be positive"
        )

    if estimate.budgeted_bytes > maximum_bytes:
        raise RuntimeError(
            f"Query {estimate.query_name} exceeds "
            f"the individual processing allowance: "
            f"{estimate.budgeted_bytes} > {maximum_bytes}"
        )


def enforce_total_budget(
    estimates: list[QueryEstimate],
    total_budget: int = DEFAULT_TOTAL_BUDGET,
) -> int:
    """Reject workloads exceeding the cumulative allowance."""

    if total_budget <= 0:
        raise ValueError(
            "Total processing budget must be positive"
        )

    total_bytes = sum(
        estimate.budgeted_bytes
        for estimate in estimates
    )

    if total_bytes > total_budget:
        raise RuntimeError(
            "Cumulative processing budget exceeded: "
            f"{total_bytes} > {total_budget}"
        )

    return total_bytes
