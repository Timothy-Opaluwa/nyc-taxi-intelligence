"""Load historical NYC taxi fact table partitions."""

import argparse
import json
import subprocess
import sys

from datetime import date, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DBT_PROJECT = (
    PROJECT_ROOT / "dbt" / "nyc_taxi_analytics"
)

BATCH_DAYS = 7

HISTORICAL_RANGES = [
    (date(2024, 1, 1), date(2024, 1, 7)),
    (date(2024, 1, 21), date(2025, 1, 1)),
]

EXCEPTION_DATES = [
    date(2002, 12, 31),
    date(2008, 12, 31),
    date(2009, 1, 1),
    date(2023, 12, 31),
    date(2025, 1, 6),
    date(2025, 1, 16),
    date(2025, 2, 9),
    date(2025, 3, 2),
    date(2025, 3, 23),
    date(2026, 6, 26),
]


def create_batches():

    batches = []

    for range_start, range_end in HISTORICAL_RANGES:

        start = range_start

        while start < range_end:

            end = min(
                start + timedelta(days=BATCH_DAYS),
                range_end,
            )

            batches.append((start, end))

            start = end

    for exception_date in EXCEPTION_DATES:

        batches.append(
            (
                exception_date,
                exception_date + timedelta(days=1),
            )
        )

    return sorted(batches)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--execute",
        action="store_true",
        help="Execute historical fact table loading.",
    )

    args = parser.parse_args()

    batches = create_batches()

    print("NYC Taxi Intelligence")
    print("Historical fact table loading")
    print(f"Total batches: {len(batches)}")
    print()

    for index, (start, end) in enumerate(batches, 1):

        variables = json.dumps(
            {
                "fact_start_date": start.isoformat(),
                "fact_end_date": end.isoformat(),
            }
        )

        command = [
            str(Path(sys.executable).with_name("dbt.exe")),
            "run",
            "--select",
            "fct_taxi_trips",
            "--target",
            "portfolio",
            "--vars",
            variables,
        ]

        print(
            f"Batch {index}/{len(batches)}: "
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

        print("Historical fact table loading: COMPLETED")

    else:

        print()
        print("Planning mode only.")
        print("No BigQuery loading operations executed.")


if __name__ == "__main__":

    main()
