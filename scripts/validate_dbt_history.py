
"""NYC Taxi Intelligence historical dbt validation framework."""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from google.cloud import bigquery


PROJECT_ID = "stellar-polymer-513812-r1"
LOCATION = "us-central1"
WAREHOUSE_DATASET = "nyc_taxi_warehouse"
WAREHOUSE_TABLE = "silver_yellow_trips"

MAXIMUM_BYTES_BILLED = 1024 ** 3
DEFAULT_BATCH_DAYS = 7

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Partition:
    """Metadata for one physical BigQuery partition."""

    partition_id: str
    pickup_date: date | None
    total_rows: int
    logical_bytes: int


@dataclass(frozen=True)
class ValidationBatch:
    """A non-overlapping historical validation interval."""

    batch_id: int
    start_date: date
    end_date: date
    partition_count: int
    expected_rows: int
    logical_bytes: int


def create_client() -> bigquery.Client:
    """Initialize the BigQuery client."""

    return bigquery.Client(
        project=PROJECT_ID,
        location=LOCATION,
    )


def discover_partitions(
    client: bigquery.Client,
) -> list[Partition]:
    """Discover physical partitions using warehouse metadata."""

    sql = f"""
        SELECT
            partition_id,
            SUM(total_rows) AS total_rows,
            SUM(total_logical_bytes) AS logical_bytes
        FROM
            `{PROJECT_ID}.{WAREHOUSE_DATASET}.INFORMATION_SCHEMA.PARTITIONS`
        WHERE table_name = @table_name
        GROUP BY partition_id
        ORDER BY partition_id
    """

    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAXIMUM_BYTES_BILLED,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "table_name",
                "STRING",
                WAREHOUSE_TABLE,
            )
        ],
    )

    rows = client.query(
        sql,
        job_config=job_config,
        location=LOCATION,
    ).result()

    partitions = []

    for row in rows:
        partition_id = row.partition_id

        if partition_id == "__NULL__":
            pickup_date = None

        elif (
            partition_id
            and len(partition_id) == 8
            and partition_id.isdigit()
        ):
            pickup_date = datetime.strptime(
                partition_id,
                "%Y%m%d",
            ).date()

        else:
            raise ValueError(
                f"Unexpected partition identifier: {partition_id}"
            )

        partition = Partition(
            partition_id=partition_id,
            pickup_date=pickup_date,
            total_rows=int(row.total_rows or 0),
            logical_bytes=int(row.logical_bytes or 0),
        )

        if partition.total_rows < 0:
            raise ValueError("Negative partition row count")

        if partition.logical_bytes < 0:
            raise ValueError("Negative partition byte count")

        partitions.append(partition)

    if not partitions:
        raise RuntimeError("No warehouse partitions discovered")

    return partitions


def build_batch_plan(
    partitions: list[Partition],
    batch_days: int = DEFAULT_BATCH_DAYS,
) -> list[ValidationBatch]:
    """Group consecutive dated partitions into bounded batches."""

    if batch_days < 1:
        raise ValueError("batch_days must be at least 1")

    dated_partitions = sorted(
        (
            partition
            for partition in partitions
            if partition.pickup_date is not None
        ),
        key=lambda partition: partition.pickup_date,
    )

    batches = []
    current_group = []

    def append_batch(group: list[Partition]) -> None:
        if not group:
            return

        batches.append(
            ValidationBatch(
                batch_id=len(batches) + 1,
                start_date=group[0].pickup_date,
                end_date=(
                    group[-1].pickup_date
                    + timedelta(days=1)
                ),
                partition_count=len(group),
                expected_rows=sum(
                    item.total_rows for item in group
                ),
                logical_bytes=sum(
                    item.logical_bytes for item in group
                ),
            )
        )

    for partition in dated_partitions:

        if current_group:
            previous_date = current_group[-1].pickup_date

            consecutive = (
                partition.pickup_date
                == previous_date + timedelta(days=1)
            )

            if (
                len(current_group) >= batch_days
                or not consecutive
            ):
                append_batch(current_group)
                current_group = []

        current_group.append(partition)

    append_batch(current_group)

    return batches


def validate_batch_plan(
    partitions: list[Partition],
    batches: list[ValidationBatch],
) -> None:
    """Verify exact partition coverage and row reconciliation."""

    expected_dates = [
        partition.pickup_date
        for partition in partitions
        if partition.pickup_date is not None
    ]

    if len(expected_dates) != len(set(expected_dates)):
        raise RuntimeError("Duplicate partition dates discovered")

    planned_dates = []

    for batch in batches:

        if batch.start_date >= batch.end_date:
            raise RuntimeError("Invalid batch date interval")

        current_date = batch.start_date

        while current_date < batch.end_date:
            planned_dates.append(current_date)
            current_date += timedelta(days=1)

    if len(planned_dates) != len(set(planned_dates)):
        raise RuntimeError("Overlapping validation batches")

    if set(planned_dates) != set(expected_dates):
        raise RuntimeError("Incomplete partition coverage")

    expected_rows = sum(
        partition.total_rows
        for partition in partitions
        if partition.pickup_date is not None
    )

    planned_rows = sum(
        batch.expected_rows for batch in batches
    )

    if planned_rows != expected_rows:
        raise RuntimeError("Batch row reconciliation failed")


def main() -> None:
    """Discover partitions and display the validation plan."""

    parser = argparse.ArgumentParser(
        description="Plan historical dbt data quality validation."
    )

    parser.add_argument(
        "--batch-days",
        type=int,
        default=DEFAULT_BATCH_DAYS,
        help="Maximum consecutive dates per validation batch.",
    )

    args = parser.parse_args()

    if args.batch_days < 1:
        parser.error("--batch-days must be at least 1")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    client = create_client()

    try:
        partitions = discover_partitions(client)

        batches = build_batch_plan(
            partitions,
            batch_days=args.batch_days,
        )

        validate_batch_plan(partitions, batches)

        dated_partitions = [
            partition
            for partition in partitions
            if partition.pickup_date is not None
        ]

        null_partitions = [
            partition
            for partition in partitions
            if partition.pickup_date is None
        ]

        total_rows = sum(
            partition.total_rows
            for partition in partitions
        )

        null_rows = sum(
            partition.total_rows
            for partition in null_partitions
        )

        planned_rows = sum(
            batch.expected_rows
            for batch in batches
        )

        table = client.get_table(
            f"{PROJECT_ID}.{WAREHOUSE_DATASET}.{WAREHOUSE_TABLE}"
        )

        if total_rows != table.num_rows:
            raise RuntimeError(
                "Partition metadata does not reconcile "
                "with warehouse table metadata"
            )

        if planned_rows + null_rows != total_rows:
            raise RuntimeError("Total row reconciliation failed")

        LOGGER.info("Partition discovery completed")
        LOGGER.info("Total partitions: %s", len(partitions))
        LOGGER.info("Dated partitions: %s", len(dated_partitions))
        LOGGER.info("Null partitions: %s", len(null_partitions))
        LOGGER.info("Null partition rows: %s", null_rows)
        LOGGER.info("Total warehouse rows: %s", total_rows)
        LOGGER.info("Validation batches: %s", len(batches))
        LOGGER.info("Planned rows: %s", planned_rows)
        LOGGER.info("Partition coverage verification: PASS")
        LOGGER.info("Row reconciliation: PASS")

        print("\nHISTORICAL VALIDATION BATCH PLAN\n")

        print(
            f"{'Batch':>5} "
            f"{'Start date':<12} "
            f"{'End exclusive':<14} "
            f"{'Days':>5} "
            f"{'Rows':>12} "
            f"{'Logical MiB':>14}"
        )

        print("-" * 70)

        for batch in batches:
            print(
                f"{batch.batch_id:>5} "
                f"{str(batch.start_date):<12} "
                f"{str(batch.end_date):<14} "
                f"{batch.partition_count:>5} "
                f"{batch.expected_rows:>12,} "
                f"{batch.logical_bytes / 1024**2:>14.2f}"
            )

        LOGGER.info(
            "Planning only: no trip data quality tests executed"
        )

    finally:
        client.close()


if __name__ == "__main__":
    main()
