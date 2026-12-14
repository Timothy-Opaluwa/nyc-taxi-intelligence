"""Execute the approved historical validation plan."""

import argparse
import json

from dataclasses import asdict
from pathlib import Path

from google.cloud import bigquery

from scripts.dbt_validation_estimator import (
    PROJECT_ID,
    LOCATION,
)

from scripts.dbt_validation_orchestrator import (
    execute_historical_validation,
)


def main():

    parser = argparse.ArgumentParser(
        description="Execute historical dbt validation"
    )

    parser.add_argument(
        "--plan",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    if not args.execute:
        parser.error(
            "Explicit --execute authorization is required."
        )

    client = bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )

    print("Starting historical validation...", flush=True)

    try:
        result = execute_historical_validation(
            client=client,
            report_path=args.plan,
            authorize_execution=True,
        )

        print(
            json.dumps(
                asdict(result),
                indent=2,
                default=str,
            )
        )

        print("Historical validation: COMPLETED")

    finally:
        client.close()


if __name__ == "__main__":
    main()
