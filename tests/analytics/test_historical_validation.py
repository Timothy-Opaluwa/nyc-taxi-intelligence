
"""Unit tests for historical dbt validation planning."""

import unittest
from dataclasses import replace
from datetime import date, timedelta
from unittest.mock import MagicMock

from scripts.validate_dbt_history import (
    Partition,
    build_batch_plan,
    validate_batch_plan,
    discover_partitions,
)


def make_partition(
    pickup_date,
    rows=100,
    logical_bytes=1024,
):
    """Create artificial partition metadata."""

    partition_id = (
        pickup_date.strftime("%Y%m%d")
        if pickup_date is not None
        else "__NULL__"
    )

    return Partition(
        partition_id=partition_id,
        pickup_date=pickup_date,
        total_rows=rows,
        logical_bytes=logical_bytes,
    )


class TestHistoricalBatchPlanning(unittest.TestCase):

    def setUp(self):
        self.start_date = date(2024, 1, 1)

    def make_consecutive_partitions(self, days):
        return [
            make_partition(
                self.start_date + timedelta(days=index)
            )
            for index in range(days)
        ]

    def test_single_partition(self):
        partitions = self.make_consecutive_partitions(1)

        batches = build_batch_plan(partitions)

        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].partition_count, 1)
        self.assertEqual(batches[0].expected_rows, 100)
        self.assertEqual(
            batches[0].end_date,
            date(2024, 1, 2),
        )

    def test_exact_seven_day_batch(self):
        partitions = self.make_consecutive_partitions(7)

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].partition_count, 7)
        self.assertEqual(batches[0].expected_rows, 700)

    def test_eight_days_create_two_batches(self):
        partitions = self.make_consecutive_partitions(8)

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(len(batches), 2)
        self.assertEqual(batches[0].partition_count, 7)
        self.assertEqual(batches[1].partition_count, 1)

    def test_multiple_complete_batches(self):
        partitions = self.make_consecutive_partitions(21)

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(len(batches), 3)

        for batch in batches:
            self.assertEqual(batch.partition_count, 7)

    def test_half_open_date_intervals(self):
        partitions = self.make_consecutive_partitions(14)

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(
            batches[0].end_date,
            batches[1].start_date,
        )

    def test_missing_dates_create_separate_batches(self):
        partitions = [
            make_partition(date(2024, 1, 1)),
            make_partition(date(2024, 1, 2)),
            make_partition(date(2024, 1, 10)),
        ]

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(len(batches), 2)
        self.assertEqual(batches[0].partition_count, 2)
        self.assertEqual(batches[1].partition_count, 1)

    def test_consecutive_dates_across_year_boundary(self):
        partitions = [
            make_partition(date(2023, 12, 31)),
            make_partition(date(2024, 1, 1)),
        ]

        batches = build_batch_plan(partitions, 7)

        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].partition_count, 2)

    def test_null_partition_excluded_from_date_batches(self):
        partitions = [
            make_partition(date(2024, 1, 1)),
            make_partition(None, rows=5),
        ]

        batches = build_batch_plan(partitions)

        self.assertEqual(len(batches), 1)
        self.assertEqual(batches[0].expected_rows, 100)

        validate_batch_plan(partitions, batches)

    def test_unsorted_partitions(self):
        partitions = self.make_consecutive_partitions(7)
        partitions.reverse()

        batches = build_batch_plan(partitions)

        self.assertEqual(
            batches[0].start_date,
            self.start_date,
        )

    def test_invalid_batch_size_zero(self):
        partitions = self.make_consecutive_partitions(7)

        with self.assertRaises(ValueError):
            build_batch_plan(partitions, 0)

    def test_invalid_negative_batch_size(self):
        partitions = self.make_consecutive_partitions(7)

        with self.assertRaises(ValueError):
            build_batch_plan(partitions, -1)

    def test_empty_partition_list(self):
        batches = build_batch_plan([])

        self.assertEqual(batches, [])

    def test_logical_bytes_reconciliation(self):
        partitions = self.make_consecutive_partitions(7)

        batches = build_batch_plan(partitions)

        self.assertEqual(
            batches[0].logical_bytes,
            7 * 1024,
        )

    def test_complete_plan_validation(self):
        partitions = self.make_consecutive_partitions(30)

        batches = build_batch_plan(partitions)

        validate_batch_plan(partitions, batches)

    def test_missing_batch_detected(self):
        partitions = self.make_consecutive_partitions(14)

        batches = build_batch_plan(partitions)

        with self.assertRaises(RuntimeError):
            validate_batch_plan(
                partitions,
                batches[:-1],
            )

    def test_overlapping_batches_detected(self):
        partitions = self.make_consecutive_partitions(7)

        batches = build_batch_plan(partitions)

        with self.assertRaises(RuntimeError):
            validate_batch_plan(
                partitions,
                batches + batches,
            )

    def test_duplicate_partition_dates_detected(self):
        partitions = [
            make_partition(date(2024, 1, 1)),
            make_partition(date(2024, 1, 1)),
        ]

        batches = build_batch_plan(partitions)

        with self.assertRaises(RuntimeError):
            validate_batch_plan(partitions, batches)

    def test_incorrect_expected_rows_detected(self):
        partitions = self.make_consecutive_partitions(7)

        batches = build_batch_plan(partitions)

        corrupted_batch = replace(
            batches[0],
            expected_rows=999,
        )

        with self.assertRaises(RuntimeError):
            validate_batch_plan(
                partitions,
                [corrupted_batch],
            )

    def test_invalid_date_interval_detected(self):
        partitions = self.make_consecutive_partitions(7)

        batches = build_batch_plan(partitions)

        corrupted_batch = replace(
            batches[0],
            end_date=batches[0].start_date,
        )

        with self.assertRaises(RuntimeError):
            validate_batch_plan(
                partitions,
                [corrupted_batch],
            )


class TestPartitionDiscovery(unittest.TestCase):

    def make_mock_row(
        self,
        partition_id,
        total_rows=100,
        logical_bytes=1024,
    ):
        row = MagicMock()

        row.partition_id = partition_id
        row.total_rows = total_rows
        row.logical_bytes = logical_bytes

        return row

    def test_discover_valid_partitions(self):
        client = MagicMock()

        client.query.return_value.result.return_value = [
            self.make_mock_row("20240101"),
            self.make_mock_row("20240102"),
            self.make_mock_row("__NULL__", 0, 0),
        ]

        partitions = discover_partitions(client)

        self.assertEqual(len(partitions), 3)

        self.assertEqual(
            partitions[0].pickup_date,
            date(2024, 1, 1),
        )

        self.assertIsNone(partitions[2].pickup_date)

        client.query.assert_called_once()

    def test_empty_discovery_rejected(self):
        client = MagicMock()

        client.query.return_value.result.return_value = []

        with self.assertRaises(RuntimeError):
            discover_partitions(client)

    def test_invalid_partition_identifier_rejected(self):
        client = MagicMock()

        client.query.return_value.result.return_value = [
            self.make_mock_row("INVALID")
        ]

        with self.assertRaises(ValueError):
            discover_partitions(client)

    def test_negative_row_count_rejected(self):
        client = MagicMock()

        client.query.return_value.result.return_value = [
            self.make_mock_row("20240101", -1)
        ]

        with self.assertRaises(ValueError):
            discover_partitions(client)

    def test_negative_logical_bytes_rejected(self):
        client = MagicMock()

        client.query.return_value.result.return_value = [
            self.make_mock_row("20240101", 100, -1)
        ]

        with self.assertRaises(ValueError):
            discover_partitions(client)

    def test_metadata_query_billing_protection(self):
        client = MagicMock()

        client.query.return_value.result.return_value = [
            self.make_mock_row("20240101")
        ]

        discover_partitions(client)

        job_config = (
            client.query.call_args.kwargs["job_config"]
        )

        self.assertEqual(
            job_config.maximum_bytes_billed,
            1024 ** 3,
        )

        self.assertEqual(
            job_config.query_parameters[0].name,
            "table_name",
        )

        self.assertEqual(
            job_config.query_parameters[0].value,
            "silver_yellow_trips",
        )


if __name__ == "__main__":
    unittest.main()
