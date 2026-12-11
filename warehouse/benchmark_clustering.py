"""Measure actual BigQuery clustering-filter performance."""

import json
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from ingestion.config import load_config


PROJECT_ROOT = Path(__file__).resolve().parents[1]

MAXIMUM_BYTES_BILLED = 256 * 1024**2

MIB = 1024**2


def build_queries(table_id):

    base_query = f"""
        SELECT
            COUNT(*) AS trip_count,
            SUM(eligible_total_amount)
                AS total_amount
        FROM `{table_id}`
        WHERE pickup_date >= DATE '2024-01-01'
          AND pickup_date < DATE '2024-02-01'
    """

    return [
        {
            "name": "A - January without location filter",
            "sql": base_query,
        },
        {
            "name": "B - January with JFK location filter",
            "sql": (
                base_query
                + "\nAND pickup_location_id = 132"
            ),
        },
    ]


def execute_benchmark(client, scenario):

    started = time.monotonic()

    dry_job = client.query(
        scenario["sql"],
        job_config=bigquery.QueryJobConfig(
            dry_run=True,
            use_query_cache=False,
        ),
    )

    estimated_bytes = dry_job.total_bytes_processed

    if estimated_bytes is None:
        raise RuntimeError(
            "Missing dry-run estimate"
        )

    if estimated_bytes > MAXIMUM_BYTES_BILLED:
        raise RuntimeError(
            "Query exceeds benchmark safety limit"
        )

    job = client.query(
        scenario["sql"],
        job_config=bigquery.QueryJobConfig(
            maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
            use_query_cache=False,
            labels={
                "project": "nyc-taxi-intelligence",
                "purpose": "benchmark",
            },
        ),
    )

    rows = list(job.result(timeout=120))

    if len(rows) != 1:
        raise RuntimeError(
            "Unexpected benchmark result"
        )

    row = dict(rows[0].items())

    result = {
        "scenario": scenario["name"],
        "job_id": job.job_id,
        "estimated_bytes": estimated_bytes,
        "actual_bytes_processed": (
            job.total_bytes_processed
        ),
        "actual_bytes_billed": (
            job.total_bytes_billed
        ),
        "slot_milliseconds": job.slot_millis,
        "cache_hit": job.cache_hit,
        "trip_count": row["trip_count"],
        "total_amount": str(row["total_amount"]),
        "duration_seconds": round(
            time.monotonic() - started, 2
        ),
    }

    print("\n" + "-" * 85)
    print(scenario["name"])
    print("-" * 85)

    print(
        f"Estimated MiB: "
        f"{estimated_bytes / MIB:,.4f}"
    )

    print(
        f"Actual MiB processed: "
        f"{result['actual_bytes_processed'] / MIB:,.4f}"
    )

    print(
        f"Actual MiB billed: "
        f"{result['actual_bytes_billed'] / MIB:,.4f}"
    )

    print(
        f"Trip count: "
        f"{result['trip_count']:,}"
    )

    print(
        f"Total amount: "
        f"{result['total_amount']}"
    )

    print(
        f"Slot milliseconds: "
        f"{result['slot_milliseconds']}"
    )

    print(f"Cache hit: {result['cache_hit']}")

    print(
        f"Duration: "
        f"{result['duration_seconds']:.2f} seconds"
    )

    return result


def percentage_reduction(baseline, current):

    if baseline <= 0:
        return None

    return round(
        (1 - current / baseline) * 100,
        4,
    )


def save_report(report):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = (
        reports_dir
        / "warehouse_clustering_benchmark.json"
    )

    temporary_path = path.with_suffix(".json.tmp")

    temporary_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def main():

    config = load_config()

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    table_id = (
        f"{config.project_id}."
        f"{dataset_name}."
        "silver_yellow_trips"
    )

    client = bigquery.Client(
        project=config.project_id,
        location=config.region,
    )

    print("=" * 85)
    print("NYC TAXI INTELLIGENCE - CLUSTERING BENCHMARK")
    print("=" * 85)

    print(f"Table: {table_id}")
    print("Mode: CONTROLLED READ-ONLY EXECUTION")
    print("Query cache: DISABLED")
    print("Maximum billed bytes per query: 256 MiB")

    results = [
        execute_benchmark(client, scenario)
        for scenario in build_queries(table_id)
    ]

    baseline = results[0]

    filtered = results[1]

    scan_reduction = percentage_reduction(
        baseline["actual_bytes_processed"],
        filtered["actual_bytes_processed"],
    )

    billed_reduction = percentage_reduction(
        baseline["actual_bytes_billed"],
        filtered["actual_bytes_billed"],
    )

    checks = {
        "Both queries returned trips": (
            baseline["trip_count"] > 0
            and filtered["trip_count"] > 0
        ),
        "Filtered result is a subset by count": (
            filtered["trip_count"]
            <= baseline["trip_count"]
        ),
        "Query cache disabled": all(
            result["cache_hit"] is False
            for result in results
        ),
        "Billing safety limits respected": all(
            result["actual_bytes_billed"]
            <= MAXIMUM_BYTES_BILLED
            for result in results
        ),
    }

    print("\nBENCHMARK SUMMARY")
    print("-" * 85)

    print(
        f"Actual scan reduction: "
        f"{scan_reduction}%"
    )

    print(
        f"Actual billed-byte reduction: "
        f"{billed_reduction}%"
    )

    total_billed = sum(
        result["actual_bytes_billed"]
        for result in results
    )

    print(
        f"Total benchmark MiB billed: "
        f"{total_billed / MIB:,.4f}"
    )

    print("\nBENCHMARK CHECKS")
    print("-" * 85)

    for name, passed in checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<55}{status}")

    passed = all(checks.values())

    report = {
        "status": "success" if passed else "failed",
        "table_id": table_id,
        "scenarios": results,
        "actual_scan_reduction_pct": scan_reduction,
        "actual_billed_reduction_pct": billed_reduction,
        "total_bytes_billed": total_billed,
        "checks": checks,
        "verified_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    report_path = save_report(report)

    print(f"\nReport: {report_path}")

    print(
        "\nNOTE: The queries return different "
        "business scopes."
    )

    print(
        "This measures the effect of adding a "
        "cluster-key filter, not clustering alone."
    )

    print("\n" + "=" * 85)

    if passed:
        print("CLUSTERING BENCHMARK: SUCCESS")
    else:
        print("CLUSTERING BENCHMARK: FAILED")

    print("=" * 85)

    return 0 if passed else 1


if __name__ == "__main__":

    raise SystemExit(main())
