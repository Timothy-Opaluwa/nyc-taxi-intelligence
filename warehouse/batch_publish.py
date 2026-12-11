"""Coordinate monthly BigQuery warehouse publications."""

import argparse
import json
import re
import subprocess
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from ingestion.config import load_config

from warehouse.create_audit_table import (
    AUDIT_TABLE_NAME,
)

from warehouse.publish_silver import (
    get_publication_history,
)

from warehouse.source_manifest import (
    parse_period,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def discover_periods(start, end):

    start = parse_period(start)
    end = parse_period(end)

    if start > end:
        raise ValueError(
            "Start period must not exceed end period"
        )

    year, month = map(int, start.split("-"))

    periods = []

    while True:

        period = f"{year:04d}-{month:02d}"

        if period > end:
            break

        periods.append(period)

        month += 1

        if month == 13:
            month = 1
            year += 1

    return periods


def run_module(module, arguments):

    command = [
        sys.executable,
        "-u",
        "-m",
        module,
        *arguments,
    ]

    print("\nExecuting:")
    print(" ".join(command))
    print("-" * 90)

    output = []

    with subprocess.Popen(
        command,
        cwd=PROJECT_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=build_subprocess_environment(),
    ) as process:

        for line in process.stdout:

            print(line, end="", flush=True)

            output.append(line)

        return_code = process.wait()

    combined_output = "".join(output)

    if return_code != 0:

        raise RuntimeError(
            f"{module} failed with "
            f"exit code {return_code}"
        )

    return combined_output


def build_subprocess_environment():

    import os

    environment = os.environ.copy()

    environment["PYTHONIOENCODING"] = "utf-8"
    environment["PYTHONUNBUFFERED"] = "1"

    return environment


def extract_staging_table(output, period):

    period_suffix = period.replace("-", "")

    pattern = (
        rf"^Staging table:\s+"
        rf"[^\r\n]*\."
        rf"(stg_yellow_{period_suffix}_"
        rf"[0-9a-f]{{32}})\s*$"
    )

    matches = re.findall(
        pattern,
        output,
        flags=re.MULTILINE,
    )

    unique_matches = set(matches)

    if len(unique_matches) != 1:

        raise RuntimeError(
            "Unable to identify a unique staging table"
        )

    return unique_matches.pop()


def read_publication_report(period):

    path = (
        PROJECT_ROOT
        / "reports"
        / f"warehouse_publication_{period}.json"
    )

    report = json.loads(
        path.read_text(encoding="utf-8-sig")
    )

    if report.get("period") != period:

        raise RuntimeError(
            "Publication report period mismatch"
        )

    if report.get("status") not in {
        "success",
        "skipped",
    }:

        raise RuntimeError(
            "Publication report is not successful"
        )

    publication = report["publication"]
    validation = report["validation"]

    expected_rows = publication["expected_rows"]
    actual_rows = validation["total_rows"]

    if expected_rows != actual_rows:

        raise RuntimeError(
            "Publication row count mismatch"
        )

    accepted_rows = validation["accepted_rows"]
    flagged_rows = validation["flagged_rows"]

    if accepted_rows + flagged_rows != actual_rows:

        raise RuntimeError(
            "Quality status reconciliation failed"
        )

    if accepted_rows != publication["accepted_rows"]:

        raise RuntimeError(
            "Accepted row reconciliation failed"
        )

    if flagged_rows != publication["flagged_rows"]:

        raise RuntimeError(
            "Flagged row reconciliation failed"
        )

    return {
        "period": period,
        "status": report["status"],
        "published_rows": actual_rows,
        "accepted_rows": accepted_rows,
        "flagged_rows": flagged_rows,
        "publication_id": publication["publication_id"],
        "manifest_sha256": publication["manifest_sha256"],
        "staging_table_id": publication["staging_table_id"],
    }


def publish_month(
    client,
    audit_table_id,
    period,
):

    started = time.monotonic()

    print("\n" + "=" * 90)
    print(f"PROCESSING SOURCE PERIOD: {period}")
    print("=" * 90)

    history = get_publication_history(
        client,
        audit_table_id,
        period,
    )

    if history is not None:

        print(
            "Existing publication detected. "
            "Verifying and skipping."
        )

        run_module(
            "warehouse.publish_silver",
            [
                "--period",
                period,
                "--apply",
            ],
        )

    else:

        print("Source period not yet published.")

        load_output = run_module(
            "warehouse.load_staging",
            [
                "--period",
                period,
                "--apply",
            ],
        )

        staging_table = extract_staging_table(
            load_output,
            period,
        )

        print(
            f"\nValidated staging table: "
            f"{staging_table}"
        )

        run_module(
            "warehouse.recover_staging",
            [
                "--period",
                period,
                "--table",
                staging_table,
            ],
        )

        run_module(
            "warehouse.publish_silver",
            [
                "--period",
                period,
                "--apply",
            ],
        )

    result = read_publication_report(period)

    result["duration_seconds"] = round(
        time.monotonic() - started,
        2,
    )

    print("\nMONTHLY PUBLICATION RESULT")
    print("-" * 90)

    print(f"Period: {period}")
    print(f"Status: {result['status'].upper()}")

    print(
        f"Published rows: "
        f"{result['published_rows']:,}"
    )

    print(
        f"Duration: "
        f"{result['duration_seconds']:.2f} seconds"
    )

    return result


def build_summary(periods, results):

    successful = [
        result
        for result in results
        if result["status"] in {
            "success",
            "skipped",
        }
    ]

    newly_published = [
        result
        for result in results
        if result["status"] == "success"
    ]

    skipped = [
        result
        for result in results
        if result["status"] == "skipped"
    ]

    failed = [
        result
        for result in results
        if result["status"] == "failed"
    ]

    attempted_periods = {
        result["period"]
        for result in results
    }

    unprocessed = [
        period
        for period in periods
        if period not in attempted_periods
    ]

    total_rows = sum(
        result["published_rows"]
        for result in successful
    )

    accepted_rows = sum(
        result["accepted_rows"]
        for result in successful
    )

    flagged_rows = sum(
        result["flagged_rows"]
        for result in successful
    )

    new_rows = sum(
        result["published_rows"]
        for result in newly_published
    )

    checks = {
        "period_accounting": (
            len(newly_published)
            + len(skipped)
            + len(failed)
            + len(unprocessed)
            == len(periods)
        ),
        "quality_reconciliation": (
            accepted_rows + flagged_rows
            == total_rows
        ),
        "all_periods_successful": (
            len(successful) == len(periods)
        ),
    }

    return {
        "requested_periods": len(periods),
        "successful_periods": len(successful),
        "newly_published_periods": len(newly_published),
        "skipped_periods": len(skipped),
        "failed_periods": len(failed),
        "unprocessed_periods": len(unprocessed),
        "unprocessed_period_list": unprocessed,
        "published_rows": total_rows,
        "newly_published_rows": new_rows,
        "accepted_rows": accepted_rows,
        "flagged_rows": flagged_rows,
        "checks": checks,
    }


def save_batch_report(
    batch_id,
    periods,
    results,
    summary,
    started_at,
    duration,
):

    reports_dir = PROJECT_ROOT / "reports"

    reports_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    path = (
        reports_dir
        / f"warehouse_batch_{batch_id}.json"
    )

    status = (
        "success"
        if all(summary["checks"].values())
        else "failed"
    )

    report = {
        "batch_id": batch_id,
        "status": status,
        "start_period": periods[0],
        "end_period": periods[-1],
        "started_at": started_at,
        "completed_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "duration_seconds": round(duration, 2),
        "summary": summary,
        "monthly_results": results,
    }

    temporary_path = path.with_suffix(
        ".json.tmp"
    )

    temporary_path.write_text(
        json.dumps(
            report,
            indent=2,
            sort_keys=True,
            default=str,
        ),
        encoding="utf-8",
    )

    temporary_path.replace(path)

    return path


def print_summary(summary):

    print("\n" + "=" * 90)
    print("ANNUAL WAREHOUSE BATCH SUMMARY")
    print("=" * 90)

    metrics = [
        ("Requested periods", "requested_periods"),
        ("Successful periods", "successful_periods"),
        ("Newly published periods", "newly_published_periods"),
        ("Skipped periods", "skipped_periods"),
        ("Failed periods", "failed_periods"),
        ("Unprocessed periods", "unprocessed_periods"),
        ("Total published rows", "published_rows"),
        ("Newly published rows", "newly_published_rows"),
        ("Accepted rows", "accepted_rows"),
        ("Flagged rows", "flagged_rows"),
    ]

    for label, key in metrics:

        print(
            f"{label:<40}"
            f"{summary[key]:,}"
        )

    print("\nBATCH RECONCILIATION")
    print("-" * 90)

    for name, passed in summary["checks"].items():

        status = "PASSED" if passed else "FAILED"

        print(f"{name:<40}{status}")


def main():

    parser = argparse.ArgumentParser(
        description=(
            "Publish monthly silver datasets "
            "into the BigQuery warehouse."
        )
    )

    parser.add_argument(
        "--start",
        required=True,
    )

    parser.add_argument(
        "--end",
        required=True,
    )

    parser.add_argument(
        "--apply",
        action="store_true",
    )

    parser.add_argument(
        "--fail-fast",
        action="store_true",
    )

    args = parser.parse_args()

    started = time.monotonic()

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    batch_id = str(uuid.uuid4())

    periods = discover_periods(
        args.start,
        args.end,
    )

    config = load_config()

    dataset_name = config.settings[
        "bigquery"
    ]["warehouse_dataset"]

    audit_table_id = (
        f"{config.project_id}."
        f"{dataset_name}."
        f"{AUDIT_TABLE_NAME}"
    )

    client = bigquery.Client(
        project=config.project_id,
        location=config.region,
    )

    print("=" * 90)
    print("NYC TAXI INTELLIGENCE - WAREHOUSE BATCH")
    print("=" * 90)

    print(f"Batch ID: {batch_id}")
    print(f"Project: {config.project_id}")
    print(f"Region: {config.region}")
    print(f"Start period: {periods[0]}")
    print(f"End period: {periods[-1]}")
    print(f"Requested periods: {len(periods)}")
    print(f"Fail fast: {args.fail_fast}")

    print(
        "Mode: "
        + ("APPLY" if args.apply else "DRY RUN")
    )

    print("\nBATCH PUBLICATION PLAN")
    print("-" * 90)

    for period in periods:

        history = get_publication_history(
            client,
            audit_table_id,
            period,
        )

        action = (
            "VERIFY AND SKIP"
            if history is not None
            else "LOAD, VALIDATE AND PUBLISH"
        )

        print(f"{period:<15}{action}")

    if not args.apply:

        print("\nNo staging tables created.")
        print("No warehouse records modified.")
        print("No audit records inserted.")
        print("WAREHOUSE BATCH: DRY RUN SUCCESS")

        return 0

    results = []

    for period in periods:

        try:

            result = publish_month(
                client,
                audit_table_id,
                period,
            )

        except Exception as error:

            result = {
                "period": period,
                "status": "failed",
                "error_type": type(error).__name__,
                "error": str(error),
            }

            print(f"\nFAILED PERIOD: {period}")
            print(f"Error: {error}")

        results.append(result)

        summary = build_summary(
            periods,
            results,
        )

        save_batch_report(
            batch_id,
            periods,
            results,
            summary,
            started_at,
            time.monotonic() - started,
        )

        if (
            result["status"] == "failed"
            and args.fail_fast
        ):

            print(
                "\nFail-fast enabled. "
                "Stopping remaining publications."
            )

            break

    summary = build_summary(
        periods,
        results,
    )

    print_summary(summary)

    duration = time.monotonic() - started

    path = save_batch_report(
        batch_id,
        periods,
        results,
        summary,
        started_at,
        duration,
    )

    print(f"\nBatch report: {path}")
    print(f"Duration: {duration:.2f} seconds")

    success = all(
        summary["checks"].values()
    )

    print("\n" + "=" * 90)

    print(
        "WAREHOUSE BATCH: "
        + ("SUCCESS" if success else "FAILED")
    )

    print("=" * 90)

    return 0 if success else 1


if __name__ == "__main__":

    raise SystemExit(main())
