
"""Tests for the integrated historical validation planner."""

import json
import tempfile
import unittest

from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts import plan_dbt_validation as planner

from scripts.validate_dbt_history import Partition

from scripts.dbt_validation_estimator import (
    MIB,
    GIB,
    DEFAULT_TOTAL_BUDGET,
)


class TestIntegratedWorkloadPlanning(unittest.TestCase):

    def setUp(self):

        self.client = MagicMock()

        self.partitions = [
            Partition(
                partition_id="20240101",
                pickup_date=date(2024, 1, 1),
                total_rows=100,
                logical_bytes=20 * MIB,
            ),
            Partition(
                partition_id="20240102",
                pickup_date=date(2024, 1, 2),
                total_rows=200,
                logical_bytes=30 * MIB,
            ),
            Partition(
                partition_id="20240110",
                pickup_date=date(2024, 1, 10),
                total_rows=300,
                logical_bytes=40 * MIB,
            ),
            Partition(
                partition_id="__NULL__",
                pickup_date=None,
                total_rows=0,
                logical_bytes=0,
            ),
        ]

        self.table = SimpleNamespace(
            num_rows=600,
            require_partition_filter=True,
            time_partitioning=SimpleNamespace(
                field="pickup_date"
            ),
        )

        self.client.get_table.return_value = self.table

        discovery_patcher = patch.object(
            planner,
            "discover_partitions",
            return_value=self.partitions,
        )

        compilation_patcher = patch.object(
            planner,
            "compile_quality_test",
            return_value="SELECT 1 WHERE FALSE",
        )

        estimation_patcher = patch.object(
            planner,
            "estimate_query",
            side_effect=self.mock_estimate,
        )

        self.mock_discovery = discovery_patcher.start()
        self.mock_compilation = compilation_patcher.start()
        self.mock_estimation = estimation_patcher.start()

        self.addCleanup(discovery_patcher.stop)
        self.addCleanup(compilation_patcher.stop)
        self.addCleanup(estimation_patcher.stop)

    @staticmethod
    def mock_estimate(client, query_name, sql):

        return SimpleNamespace(
            query_name=query_name,
            processed_bytes=5 * MIB,
            budgeted_bytes=10 * MIB,
        )

    def test_full_workload(self):

        report = planner.plan_workload(self.client)

        self.assertTrue(report["full_workload"])
        self.assertEqual(report["warehouse_rows"], 600)
        self.assertEqual(report["selected_batches"], 2)
        self.assertEqual(
            report["selected_expected_rows"], 600
        )

    def test_partial_workload(self):

        report = planner.plan_workload(
            self.client,
            batch_limit=1,
        )

        self.assertFalse(report["full_workload"])
        self.assertEqual(report["selected_batches"], 1)
        self.assertEqual(
            report["selected_expected_rows"], 300
        )

    def test_full_query_count(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["expected_query_count"], 5
        )
        self.assertEqual(
            report["estimated_query_count"], 5
        )
        self.assertEqual(len(report["queries"]), 5)

    def test_partial_query_count(self):

        report = planner.plan_workload(
            self.client,
            batch_limit=1,
        )

        self.assertEqual(
            report["estimated_query_count"], 3
        )

    def test_query_types(self):

        report = planner.plan_workload(self.client)

        query_types = [
            query["query_type"]
            for query in report["queries"]
        ]

        self.assertEqual(
            query_types.count("quality"), 2
        )
        self.assertEqual(
            query_types.count("coverage"), 2
        )
        self.assertEqual(
            query_types.count("null_partition"), 1
        )

    def test_query_names_are_unique(self):

        report = planner.plan_workload(self.client)

        names = [
            query["query_name"]
            for query in report["queries"]
        ]

        self.assertEqual(
            len(names), len(set(names))
        )

    def test_compilation_called_for_each_batch(self):

        planner.plan_workload(self.client)

        self.assertEqual(
            self.mock_compilation.call_count, 2
        )

    def test_correct_compilation_dates(self):

        planner.plan_workload(self.client)

        self.mock_compilation.assert_any_call(
            date(2024, 1, 1),
            date(2024, 1, 3),
        )

        self.mock_compilation.assert_any_call(
            date(2024, 1, 10),
            date(2024, 1, 11),
        )

    def test_total_processed_bytes(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["total_processed_bytes"],
            25 * MIB,
        )

    def test_total_budgeted_bytes(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["total_budgeted_bytes"],
            50 * MIB,
        )

    def test_remaining_budget(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["remaining_budget_bytes"],
            DEFAULT_TOTAL_BUDGET - 50 * MIB,
        )

    def test_largest_individual_query(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["maximum_individual_budgeted_bytes"],
            10 * MIB,
        )

    def test_null_partition_estimate(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["expected_null_partition_rows"], 0
        )

        self.assertEqual(
            report["null_partition_budgeted_bytes"],
            10 * MIB,
        )

    def test_budget_status(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(
            report["individual_budget_check"], "PASS"
        )

        self.assertEqual(
            report["cumulative_budget_check"], "PASS"
        )

    def test_dry_run_report_status(self):

        report = planner.plan_workload(self.client)

        self.assertEqual(report["mode"], "DRY_RUN")
        self.assertEqual(report["status"], "ESTIMATED")

        self.assertFalse(
            report["historical_data_queries_executed"]
        )

    def test_no_direct_query_execution(self):

        planner.plan_workload(self.client)

        self.client.query.assert_not_called()

    def test_unique_run_identifiers(self):

        first = planner.plan_workload(self.client)
        second = planner.plan_workload(self.client)

        self.assertNotEqual(
            first["run_id"],
            second["run_id"],
        )

    def test_invalid_batch_days(self):

        with self.assertRaises(ValueError):

            planner.plan_workload(
                self.client,
                batch_days=0,
            )

        self.mock_discovery.assert_not_called()

    def test_invalid_batch_limit(self):

        with self.assertRaises(ValueError):

            planner.plan_workload(
                self.client,
                batch_limit=0,
            )

        self.mock_discovery.assert_not_called()

    def test_metadata_mismatch(self):

        self.table.num_rows = 999

        with self.assertRaisesRegex(
            RuntimeError,
            "Warehouse metadata reconciliation failed",
        ):

            planner.plan_workload(self.client)

        self.mock_compilation.assert_not_called()

    def test_disabled_partition_protection(self):

        self.table.require_partition_filter = False

        with self.assertRaisesRegex(
            RuntimeError,
            "Warehouse partition protection is disabled",
        ):

            planner.plan_workload(self.client)

        self.mock_compilation.assert_not_called()

    def test_missing_partition_configuration(self):

        self.table.time_partitioning = None

        with self.assertRaisesRegex(
            RuntimeError,
            "Unexpected warehouse partition configuration",
        ):

            planner.plan_workload(self.client)

    def test_incorrect_partition_field(self):

        self.table.time_partitioning.field = "source_date"

        with self.assertRaisesRegex(
            RuntimeError,
            "Unexpected warehouse partition configuration",
        ):

            planner.plan_workload(self.client)

    def test_compilation_failure_propagates(self):

        self.mock_compilation.side_effect = RuntimeError(
            "dbt compilation failed"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "dbt compilation failed",
        ):

            planner.plan_workload(self.client)

        self.mock_estimation.assert_not_called()

    def test_estimation_failure_propagates(self):

        self.mock_estimation.side_effect = RuntimeError(
            "BigQuery estimation failed"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "BigQuery estimation failed",
        ):

            planner.plan_workload(self.client)

    def test_individual_budget_failure_stops_planning(self):

        self.mock_estimation.side_effect = None

        self.mock_estimation.return_value = SimpleNamespace(
            query_name="oversized_query",
            processed_bytes=2 * GIB,
            budgeted_bytes=2 * GIB,
        )

        with patch.object(
            planner,
            "enforce_query_budget",
            side_effect=RuntimeError(
                "Individual budget exceeded"
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Individual budget exceeded",
            ):

                planner.plan_workload(self.client)

        self.assertEqual(
            self.mock_estimation.call_count, 1
        )

    def test_cumulative_budget_failure_stops_planning(self):

        with patch.object(
            planner,
            "enforce_total_budget",
            side_effect=RuntimeError(
                "Cumulative budget exceeded"
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Cumulative budget exceeded",
            ):

                planner.plan_workload(self.client)

        self.assertEqual(
            self.mock_estimation.call_count, 1
        )


class TestReportPersistence(unittest.TestCase):

    def test_json_report_saved(self):

        report = {
            "run_id": "test-run-001",
            "status": "ESTIMATED",
            "warehouse_rows": 600,
        }

        with tempfile.TemporaryDirectory() as directory:

            with patch.object(
                planner,
                "REPORT_DIRECTORY",
                Path(directory),
            ):

                report_path = planner.save_report(report)

                self.assertTrue(report_path.exists())

                saved_report = json.loads(
                    report_path.read_text(
                        encoding="utf-8"
                    )
                )

                self.assertEqual(
                    saved_report,
                    report,
                )

    def test_report_filename(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch.object(
                planner,
                "REPORT_DIRECTORY",
                Path(directory),
            ):

                report_path = planner.save_report({
                    "run_id": "test-run-002",
                })

                self.assertEqual(
                    report_path.name,
                    "dbt_validation_plan_test-run-002.json",
                )

    def test_temporary_file_removed(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch.object(
                planner,
                "REPORT_DIRECTORY",
                Path(directory),
            ):

                planner.save_report({
                    "run_id": "test-run-003",
                })

                temporary_files = list(
                    Path(directory).glob("*.tmp")
                )

                self.assertEqual(
                    temporary_files, []
                )

    def test_date_serialization(self):

        with tempfile.TemporaryDirectory() as directory:

            with patch.object(
                planner,
                "REPORT_DIRECTORY",
                Path(directory),
            ):

                report_path = planner.save_report({
                    "run_id": "test-run-004",
                    "start_date": date(2024, 1, 1),
                })

                saved_report = json.loads(
                    report_path.read_text(
                        encoding="utf-8"
                    )
                )

                self.assertEqual(
                    saved_report["start_date"],
                    "2024-01-01",
                )


if __name__ == "__main__":
    unittest.main()
