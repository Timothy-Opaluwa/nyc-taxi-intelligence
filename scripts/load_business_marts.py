"""Load partitioned business marts in monthly batches."""

import argparse
import json
import subprocess
import sys

from datetime import date
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DBT_PROJECT = (
    PROJECT_ROOT / "dbt" / "nyc_taxi_analytics"
)

DBT_EXECUTABLE = Path(sys.executable).with_name("dbt.exe")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--model",
        required=True,
        choices=[
            "mart_daily_revenue",
            "mart_location_performance",
            "mart_trip_performance",
        ],
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    print(f"Loading model: {args.model}")
    print("Reporting year: 2024")
    print("Total monthly batches: 12")
    print()

    for month in range(1, 13):

        start = date(2024, month, 1)

        if month == 12:
            end = date(2025, 1, 1)
        else:
            end = date(2024, month + 1, 1)

        variables = json.dumps({
            "fact_start_date": start.isoformat(),
            "fact_end_date": end.isoformat(),
            "mart_start_date": start.isoformat(),
            "mart_end_date": end.isoformat(),
        })

        command = [
            str(DBT_EXECUTABLE),
            "run",
            "--select",
            args.model,
            "--target",
            "portfolio",
            "--vars",
            variables,
        ]

        print(
            f"Batch {month}/12: "
            f"{start} to {end} (exclusive)",
            flush=True,
        )

        if args.execute:

            subprocess.run(
                command,
                cwd=DBT_PROJECT,
                check=True,
            )

            print("Batch completed successfully.")
            print()

    if args.execute:
        print(f"{args.model}: COMPLETED")
    else:
        print("Planning mode only. No data loaded.")


if __name__ == "__main__":
    main()
