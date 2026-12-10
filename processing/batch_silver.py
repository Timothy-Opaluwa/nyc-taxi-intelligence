"""Incremental batch coordinator for monthly silver processing."""

import argparse
import json
import os
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from processing.silver_pipeline import (
    parse_period,
    run_pipeline,
)

from processing.silver_storage import SilverStorage


PROJECT_ROOT = Path(__file__).resolve().parents[1]

EXPECTED_2024_ROWS = 41_169_720


def discover_periods(start, end):
    """Generate an inclusive range of monthly periods."""

    if start > end:
        raise ValueError(
            "Start period must not exceed end period"
        )

    year, month = start

    periods = []

    while (year, month) <= end:

        periods.append((year, month))

        if month == 12:

            year += 1
            month = 1

        else:

            month += 1

    return periods


def save_report(report):
    """Write a unique local batch processing report."""

    report_directory = PROJECT_ROOT / "reports"

    report_directory.mkdir(
        parents=True,
        exist_ok=True,
    )

    destination = (
        report_directory
        / f"silver_batch_{report['batch_id']}.json"
    )

    temporary = destination.with_suffix(
        ".json.tmp"
    )

    try:

        temporary.write_text(
            json.dumps(
                report,
                indent=2,
                default=str,
                allow_nan=False,
            ),
            encoding="utf-8",
        )

        temporary.replace(destination)

    finally:

        temporary.unlink(missing_ok=True)

    return destination


def validate_month_result(result, period):
    """Validate the returned processing manifest."""

    if result.get("status") != "success":

        raise RuntimeError(
            f"{period}: unsuccessful processing manifest"
        )

    if result.get("period") != period:

        raise RuntimeError(
            f"{period}: manifest period mismatch"
        )

    bronze_rows = result["bronze_rows"]
    accepted_rows = result["accepted_rows"]
    flagged_rows = result["flagged_rows"]
    rejected_rows = result["rejected_rows"]

    silver_rows = result["silver"]["row_count"]

    quarantine_rows = result[
        "quarantine"
    ]["row_count"]

    counts = [
        bronze_rows,
        accepted_rows,
        flagged_rows,
        rejected_rows,
        silver_rows,
        quarantine_rows,
    ]

    if any(
        type(value) is not int or value < 0
        for value in counts
    ):

        raise RuntimeError(
            f"{period}: invalid manifest row counts"
        )

    if bronze_rows <= 0:

        raise RuntimeError(
            f"{period}: empty bronze dataset"
        )

    if accepted_rows + flagged_rows != silver_rows:

        raise RuntimeError(
            f"{period}: silver reconciliation failed"
        )

    if rejected_rows != quarantine_rows:

        raise RuntimeError(
            f"{period}: quarantine reconciliation failed"
        )

    if silver_rows + quarantine_rows != bronze_rows:

        raise RuntimeError(
            f"{period}: total reconciliation failed"
        )

    return {
        "bronze_rows": bronze_rows,
        "accepted_rows": accepted_rows,
        "flagged_rows": flagged_rows,
        "silver_rows": silver_rows,
        "quarantine_rows": quarantine_rows,
        "silver_files": result["silver"]["file_count"],
        "quarantine_files": result[
            "quarantine"
        ]["file_count"],
        "silver_bytes": result["silver"]["size_bytes"],
        "quarantine_bytes": result[
            "quarantine"
        ]["size_bytes"],
    }


def run_batch(
    start,
    end,
    fail_fast=False,
):

    started = time.perf_counter()

    periods = discover_periods(
        start,
        end,
    )

    batch_id = str(uuid.uuid4())

    project_id = os.environ[
        "GOOGLE_CLOUD_PROJECT"
    ]

    bucket_name = os.environ[
        "GCS_BUCKET_NAME"
    ]

    cloud = SilverStorage(
        project_id=project_id,
        bucket_name=bucket_name,
    )

    report = {
        "batch_id": batch_id,
        "started_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "project_id": project_id,
        "bucket": bucket_name,
        "start_period": (
            f"{start[0]}-{start[1]:02d}"
        ),
        "end_period": (
            f"{end[0]}-{end[1]:02d}"
        ),
        "expected_months": len(periods),
        "processed_months": 0,
        "skipped_months": 0,
        "failed_months": 0,
        "unprocessed_months": 0,
        "bronze_rows": 0,
        "accepted_rows": 0,
        "flagged_rows": 0,
        "silver_rows": 0,
        "quarantine_rows": 0,
        "silver_files": 0,
        "quarantine_files": 0,
        "silver_bytes": 0,
        "quarantine_bytes": 0,
        "months": [],
    }

    print("=" * 90)
    print("NYC TAXI INTELLIGENCE - INCREMENTAL SILVER BATCH")
    print("=" * 90)

    print(f"Batch ID: {batch_id}")

    print(
        f"Requested range: "
        f"{report['start_period']} "
        f"to {report['end_period']}"
    )

    print(f"Expected months: {len(periods)}")
    print(f"Fail fast: {fail_fast}")

    for year, month in periods:

        month_started = time.perf_counter()

        period = f"{year}-{month:02d}"

        month_report = {
            "period": period,
        }

        print("\n" + "-" * 90)
        print(f"PROCESSING PERIOD: {period}")
        print("-" * 90)

        try:

            manifest_name = (
                f"metadata/processing/yellow/"
                f"{period}.json"
            )

            existing = cloud.get_manifest(
                manifest_name
            )

            result = run_pipeline(
                year=year,
                month=month,
            )

            metrics = validate_month_result(
                result,
                period,
            )

            if existing is not None:

                if (
                    result["run_id"]
                    != existing["run_id"]
                ):

                    raise RuntimeError(
                        "Published run ID changed"
                    )

                status = "skipped"

            else:

                status = "processed"

            month_report.update({
                "status": status,
                "run_id": result["run_id"],
                "manifest_name": manifest_name,
                "source_generation": result[
                    "source_generation"
                ],
                "silver_uri": result[
                    "silver"
                ]["uri"],
                "quarantine_uri": result[
                    "quarantine"
                ]["uri"],
                **metrics,
            })

            if status == "skipped":

                report["skipped_months"] += 1

            else:

                report["processed_months"] += 1

            for name, value in metrics.items():

                report[name] += value

            print(
                f"\n{period}: "
                f"{status.upper()} | "
                f"Silver: {metrics['silver_rows']:,} | "
                f"Quarantine: "
                f"{metrics['quarantine_rows']:,}"
            )

        except Exception as error:

            report["failed_months"] += 1

            month_report.update({
                "status": "failed",
                "error_type": type(error).__name__,
                "error_message": str(error),
            })

            print(
                f"\n{period}: FAILED | "
                f"{type(error).__name__}: {error}"
            )

            if fail_fast:

                print("Fail-fast mode activated.")
                break

        finally:

            month_report["duration_seconds"] = round(
                time.perf_counter() - month_started,
                3,
            )

            report["months"].append(
                month_report
            )

    report["unprocessed_months"] = (
        len(periods)
        - len(report["months"])
    )

    successful_months = (
        report["processed_months"]
        + report["skipped_months"]
    )

    month_reconciliation = (
        successful_months
        + report["failed_months"]
        + report["unprocessed_months"]
        == report["expected_months"]
    )

    row_reconciliation = (
        report["silver_rows"]
        + report["quarantine_rows"]
        == report["bronze_rows"]
    )

    classification_reconciliation = (
        report["accepted_rows"]
        + report["flagged_rows"]
        == report["silver_rows"]
    )

    full_2024 = (
        start == (2024, 1)
        and end == (2024, 12)
    )

    annual_reconciliation = None

    if full_2024:

        annual_reconciliation = (
            report["bronze_rows"]
            == EXPECTED_2024_ROWS
        )

    report["reconciliation"] = {
        "months": month_reconciliation,
        "rows": row_reconciliation,
        "classification": classification_reconciliation,
        "annual_2024": annual_reconciliation,
    }

    success = (
        report["failed_months"] == 0
        and report["unprocessed_months"] == 0
        and successful_months == len(periods)
        and month_reconciliation
        and row_reconciliation
        and classification_reconciliation
        and annual_reconciliation is not False
    )

    report["status"] = (
        "success" if success else "failed"
    )

    report["finished_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    report["duration_seconds"] = round(
        time.perf_counter() - started,
        3,
    )

    report_path = save_report(report)

    print("\n" + "=" * 90)
    print("ANNUAL SILVER BATCH SUMMARY")
    print("=" * 90)

    print(
        f"{'Period':<12}"
        f"{'Status':<14}"
        f"{'Bronze':>15}"
        f"{'Silver':>15}"
        f"{'Quarantine':>15}"
    )

    print("-" * 90)

    for item in report["months"]:

        print(
            f"{item['period']:<12}"
            f"{item['status'].upper():<14}"
            f"{item.get('bronze_rows', 0):>15,}"
            f"{item.get('silver_rows', 0):>15,}"
            f"{item.get('quarantine_rows', 0):>15,}"
        )

    print("-" * 90)

    print(
        f"Expected months:       "
        f"{report['expected_months']:>15,}"
    )

    print(
        f"Processed months:      "
        f"{report['processed_months']:>15,}"
    )

    print(
        f"Skipped months:        "
        f"{report['skipped_months']:>15,}"
    )

    print(
        f"Failed months:         "
        f"{report['failed_months']:>15,}"
    )

    print(
        f"Unprocessed months:    "
        f"{report['unprocessed_months']:>15,}"
    )

    print(
        f"Bronze records:        "
        f"{report['bronze_rows']:>15,}"
    )

    print(
        f"Accepted records:      "
        f"{report['accepted_rows']:>15,}"
    )

    print(
        f"Flagged records:       "
        f"{report['flagged_rows']:>15,}"
    )

    print(
        f"Silver records:        "
        f"{report['silver_rows']:>15,}"
    )

    print(
        f"Quarantine records:    "
        f"{report['quarantine_rows']:>15,}"
    )

    print(
        f"Silver files:          "
        f"{report['silver_files']:>15,}"
    )

    print(
        f"Quarantine files:      "
        f"{report['quarantine_files']:>15,}"
    )

    print(
        f"Silver storage:        "
        f"{report['silver_bytes'] / 1024**3:>12.3f} GiB"
    )

    print(
        f"Quarantine storage:    "
        f"{report['quarantine_bytes'] / 1024**2:>12.4f} MiB"
    )

    print("\nRECONCILIATION")

    for name, passed in report[
        "reconciliation"
    ].items():

        if passed is None:

            status = "NOT APPLICABLE"

        else:

            status = (
                "PASSED" if passed else "FAILED"
            )

        print(f"{name:<30} {status}")

    print("-" * 90)

    print(
        f"Duration: "
        f"{report['duration_seconds']:.2f} seconds"
    )

    print(f"Report: {report_path}")

    print(
        f"BATCH SILVER PROCESSING: "
        f"{report['status'].upper()}"
    )

    print("=" * 90)

    return report


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Incrementally process monthly "
            "bronze datasets into silver"
        )
    )

    parser.add_argument(
        "--start",
        required=True,
        type=parse_period,
    )

    parser.add_argument(
        "--end",
        required=True,
        type=parse_period,
    )

    parser.add_argument(
        "--fail-fast",
        action="store_true",
    )

    args = parser.parse_args()

    report = run_batch(
        start=args.start,
        end=args.end,
        fail_fast=args.fail_fast,
    )

    return (
        0 if report["status"] == "success"
        else 1
    )


if __name__ == "__main__":

    raise SystemExit(main())
