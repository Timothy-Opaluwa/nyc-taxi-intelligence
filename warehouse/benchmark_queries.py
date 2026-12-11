"""Benchmark BigQuery warehouse query optimization."""

import json
import time

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from ingestion.config import load_config


PROJECT_ROOT = Path(__file__).resolve().parents[1]

GIB = 1024**3

MIB = 1024**2


def build_queries(table_id):

    return [
        {
            "name": "A - Full historical scan",
            "sql": f"""
                SELECT *
                FROM `{table_id}`
                WHERE pickup_date BETWEEN
                    DATE '0001-01-01'
                    AND DATE '9999-12-31'
            """,
        },
        {
            "name": "B - Monthly partition pruning",
            "sql": f"""
                SELECT *
                FROM `{table_id}`
                WHERE pickup_date >= DATE '2024-01-01'
                  AND pickup_date < DATE '2024-02-01'
            """,
        },
        {
            "name": "C - Partition and column pruning",
            "sql": f"""
                SELECT
                    pickup_date,
                    pickup_location_id,
                    dropoff_location_id,
                    eligible_total_amount
                FROM `{table_id}`
                WHERE pickup_date >= DATE '2024-01-01'
                  AND pickup_date < DATE '2024-02-01'
            """,
        },
        {
            "name": "D - Partition, column and cluster filter",
            "sql": f"""
                SELECT
                    pickup_date,
                    pickup_location_id,
                    dropoff_location_id,
                    eligible_total_amount
                FROM `{table_id}`
                WHERE pickup_date >= DATE '2024-01-01'
                  AND pickup_date < DATE '2024-02-01'
                  AND pickup_location_id = 132
            """,
        },
    ]


def estimate_query(client, query):

    job_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
    )

    job = client.query(
        query,
        job_config=job_config,
    )

    if job.total_bytes_processed is None:

        raise RuntimeError(
            "BigQuery did not return a scan estimate"
        )

    return job.total_bytes_processed


def percentage_reduction(baseline, current):

    if baseline <= 0:
        return 0.0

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
        / "warehouse_query_benchmark.json"
    )

    temporary_path = path.with_suffix(".json.tmp")

    temporary_path.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def main():

    started = time.monotonic()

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

    table = client.get_table(table_id)

    print("=" * 90)
    print("NYC TAXI INTELLIGENCE - QUERY BENCHMARK")
    print("=" * 90)

    print(f"Table: {table_id}")
    print("Mode: DRY RUN ONLY")
    print(f"Table rows: {table.num_rows:,}")
    print(f"Table columns: {len(table.schema)}")
    print(f"Logical table bytes: {table.num_bytes:,}")

    print(
        f"Logical table size: "
        f"{table.num_bytes / GIB:.4f} GiB"
    )

    print(
        f"Partition column: "
        f"{table.time_partitioning.field}"
    )

    print(
        f"Clustering columns: "
        f"{table.clustering_fields}"
    )

    print(
        f"Required partition filter: "
        f"{table.require_partition_filter}"
    )

    results = []

    baseline = None

    for scenario in build_queries(table_id):

        print("\n" + "-" * 90)
        print(scenario["name"])
        print("-" * 90)

        estimated_bytes = estimate_query(
            client,
            scenario["sql"],
        )

        if baseline is None:
            baseline = estimated_bytes

        reduction = percentage_reduction(
            baseline,
            estimated_bytes,
        )

        result = {
            "scenario": scenario["name"],
            "estimated_bytes": estimated_bytes,
            "estimated_mib": round(
                estimated_bytes / MIB,
                4,
            ),
            "estimated_gib": round(
                estimated_bytes / GIB,
                4,
            ),
            "reduction_vs_baseline_pct": reduction,
        }

        results.append(result)

        print(
            f"Estimated bytes: "
            f"{estimated_bytes:,}"
        )

        print(
            f"Estimated MiB: "
            f"{result['estimated_mib']:,.4f}"
        )

        print(
            f"Estimated GiB: "
            f"{result['estimated_gib']:,.4f}"
        )

        print(
            f"Reduction vs baseline: "
            f"{reduction:.4f}%"
        )

    full_scan = results[0]["estimated_bytes"]

    monthly_scan = results[1]["estimated_bytes"]

    column_scan = results[2]["estimated_bytes"]

    clustered_scan = results[3]["estimated_bytes"]

    partition_reduction = percentage_reduction(
        full_scan,
        monthly_scan,
    )

    column_reduction = percentage_reduction(
        monthly_scan,
        column_scan,
    )

    combined_reduction = percentage_reduction(
        full_scan,
        column_scan,
    )

    checks = {
        "Nonzero baseline estimate": full_scan > 0,
        "Partition pruning reduces scan": (
            monthly_scan < full_scan
        ),
        "Column pruning reduces scan": (
            column_scan < monthly_scan
        ),
    }

    print("\nBENCHMARK SUMMARY")
    print("-" * 90)

    print(
        f"{'Partition pruning reduction:':<50}"
        f"{partition_reduction:>12.4f}%"
    )

    print(
        f"{'Additional column pruning reduction:':<50}"
        f"{column_reduction:>12.4f}%"
    )

    print(
        f"{'Combined scan reduction:':<50}"
        f"{combined_reduction:>12.4f}%"
    )

    print(
        f"{'Cluster-filter dry-run estimate (MiB):':<50}"
        f"{clustered_scan / MIB:>12.4f}"
    )

    print("\nBENCHMARK CHECKS")
    print("-" * 90)

    for name, passed in checks.items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<50}{status}")

    print(
        "\nNOTE: Clustered-table dry-run estimates "
        "may not reflect actual block pruning."
    )

    print(
        "Actual clustering benefits require "
        "a controlled query execution."
    )

    passed = all(checks.values())

    duration = time.monotonic() - started

    report = {
        "status": "success" if passed else "failed",
        "table_id": table_id,
        "mode": "dry_run",
        "table_rows": table.num_rows,
        "table_columns": len(table.schema),
        "logical_table_bytes": table.num_bytes,
        "partition_column": (
            table.time_partitioning.field
        ),
        "clustering_columns": (
            table.clustering_fields
        ),
        "scenarios": results,
        "partition_reduction_pct": (
            partition_reduction
        ),
        "column_reduction_pct": (
            column_reduction
        ),
        "combined_reduction_pct": (
            combined_reduction
        ),
        "checks": checks,
        "verified_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "duration_seconds": round(duration, 2),
    }

    report_path = save_report(report)

    print(f"\nReport: {report_path}")
    print(f"Duration: {duration:.2f} seconds")
    print("Analytical queries executed: 0")
    print("Query processing charges: 0")

    print("\n" + "=" * 90)

    if passed:
        print("WAREHOUSE BENCHMARK: SUCCESS")
    else:
        print("WAREHOUSE BENCHMARK: FAILED")

    print("=" * 90)

    return 0 if passed else 1


if __name__ == "__main__":

    raise SystemExit(main())
