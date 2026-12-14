
"""Automated safety tests for historical dbt preflight validation."""

from __future__ import annotations

import copy
import hashlib
import json
import tempfile
import unittest

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts import dbt_validation_preflight as preflight

from scripts.validate_dbt_history import (
    Partition,
    ValidationBatch,
    PROJECT_ID,
    LOCATION,
    WAREHOUSE_DATASET,
    WAREHOUSE_TABLE,
)

from scripts.dbt_validation_estimator import (
    GIB,
    MIB,
    DEFAULT_TOTAL_BUDGET,
    build_quality_query,
    build_coverage_query,
    build_null_partition_query,
)


FIXED_NOW = datetime(
    2026, 12, 11, 12, 0,
    tzinfo=timezone.utc,
)


def make_valid_report() -> dict:
    """Create an independent synthetic validation report."""

    batches = [
        {
            "batch_id": 1,
            "start_date": "2024-01-01",
            "end_date": "2024-01-03",
            "partition_count": 2,
            "expected_rows": 300,
            "logical_bytes": 50 * MIB,
            "quality_processed_bytes": 5 * MIB,
            "coverage_processed_bytes": 2 * MIB,
            "total_budgeted_bytes": 20 * MIB,
        },
        {
            "batch_id": 2,
            "start_date": "2024-01-10",
            "end_date": "2024-01-11",
            "partition_count": 1,
            "expected_rows": 300,
            "logical_bytes": 40 * MIB,
            "quality_processed_bytes": 5 * MIB,
            "coverage_processed_bytes": 2 * MIB,
            "total_budgeted_bytes": 20 * MIB,
        },
    ]

    queries = []

    for batch in batches:

        batch_id = batch["batch_id"]

        start_date = date.fromisoformat(
            batch["start_date"]
        )

        end_date = date.fromisoformat(
            batch["end_date"]
        )

        queries.append(
            {
                "batch_id": batch_id,
                "query_type": "quality",
                "query_name": f"batch_{batch_id}_quality",
                "processed_bytes": 5 * MIB,
                "budgeted_bytes": 10 * MIB,
                "sql": build_quality_query(
                    "SELECT 1 WHERE FALSE"
                ),
            }
        )

        queries.append(
            {
                "batch_id": batch_id,
                "query_type": "coverage",
                "query_name": f"batch_{batch_id}_coverage",
                "processed_bytes": 2 * MIB,
                "budgeted_bytes": 10 * MIB,
                "sql": build_coverage_query(
                    start_date,
                    end_date,
                ),
            }
        )

    queries.append(
        {
            "batch_id": None,
            "query_type": "null_partition",
            "query_name": "null_partition",
            "processed_bytes": 0,
            "budgeted_bytes": 10 * MIB,
            "sql": build_null_partition_query(),
        }
    )

    total_processed = sum(
        query["processed_bytes"]
        for query in queries
    )

    total_budgeted = sum(
        query["budgeted_bytes"]
        for query in queries
    )

    return {
        "report_version": "1.0.0",
        "run_id": "a" * 32,
        "created_at": FIXED_NOW.isoformat(),
        "status": "ESTIMATED",
        "mode": "DRY_RUN",
        "project_id": PROJECT_ID,
        "location": LOCATION,
        "warehouse_dataset": WAREHOUSE_DATASET,
        "warehouse_table": WAREHOUSE_TABLE,
        "batch_days": 7,
        "full_workload": True,
        "warehouse_rows": 600,
        "total_partitions": 4,
        "dated_partitions": 3,
        "total_historical_batches": 2,
        "selected_batches": 2,
        "selected_expected_rows": 600,
        "expected_null_partition_rows": 0,
        "expected_query_count": 5,
        "estimated_query_count": 5,
        "total_processed_bytes": total_processed,
        "total_budgeted_bytes": total_budgeted,
        "maximum_individual_budgeted_bytes": 10 * MIB,
        "individual_budget_bytes": GIB,
        "cumulative_budget_bytes": DEFAULT_TOTAL_BUDGET,
        "remaining_budget_bytes": (
            DEFAULT_TOTAL_BUDGET - total_budgeted
        ),
        "null_partition_budgeted_bytes": 10 * MIB,
        "individual_budget_check": "PASS",
        "cumulative_budget_check": "PASS",
        "historical_data_queries_executed": False,
        "batches": batches,
        "queries": queries,
    }


class TestReportLoading(unittest.TestCase):

    def setUp(self):

        self.directory = tempfile.TemporaryDirectory()

        self.addCleanup(
            self.directory.cleanup
        )

        self.path = (
            Path(self.directory.name)
            / "validation_plan.json"
        )

    def test_valid_report_loading(self):

        report = make_valid_report()

        self.path.write_text(
            json.dumps(report),
            encoding="utf-8",
        )

        loaded, fingerprint = (
            preflight.load_validation_plan(
                self.path
            )
        )

        self.assertEqual(loaded, report)
        self.assertEqual(len(fingerprint), 64)

    def test_fingerprint_matches_file_bytes(self):

        content = json.dumps(
            make_valid_report()
        ).encode("utf-8")

        self.path.write_bytes(content)

        _, fingerprint = (
            preflight.load_validation_plan(
                self.path
            )
        )

        self.assertEqual(
            fingerprint,
            hashlib.sha256(content).hexdigest(),
        )

    def test_modified_report_changes_fingerprint(self):

        report = make_valid_report()

        self.path.write_text(
            json.dumps(report),
            encoding="utf-8",
        )

        _, first = preflight.load_validation_plan(
            self.path
        )

        report["warehouse_rows"] = 601

        self.path.write_text(
            json.dumps(report),
            encoding="utf-8",
        )

        _, second = preflight.load_validation_plan(
            self.path
        )

        self.assertNotEqual(first, second)

    def test_missing_report_rejected(self):

        with self.assertRaises(RuntimeError):

            preflight.load_validation_plan(
                self.path
            )

    def test_invalid_json_rejected(self):

        self.path.write_text(
            "{invalid json",
            encoding="utf-8",
        )

        with self.assertRaises(json.JSONDecodeError):

            preflight.load_validation_plan(
                self.path
            )

    def test_non_object_report_rejected(self):

        self.path.write_text(
            "[]",
            encoding="utf-8",
        )

        with self.assertRaises(RuntimeError):

            preflight.load_validation_plan(
                self.path
            )


class TestReportHeader(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

    def test_valid_header(self):

        preflight.validate_report_header(
            self.report
        )

    def test_wrong_project_rejected(self):

        self.report["project_id"] = "wrong-project"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_wrong_location_rejected(self):

        self.report["location"] = "EU"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_wrong_dataset_rejected(self):

        self.report["warehouse_dataset"] = "wrong_dataset"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_wrong_table_rejected(self):

        self.report["warehouse_table"] = "wrong_table"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_unsupported_version_rejected(self):

        self.report["report_version"] = "9.0.0"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_partial_workload_rejected(self):

        self.report["full_workload"] = False

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_execution_report_rejected(self):

        self.report[
            "historical_data_queries_executed"
        ] = True

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_increased_individual_budget_rejected(self):

        self.report["individual_budget_bytes"] = 2 * GIB

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_increased_total_budget_rejected(self):

        self.report["cumulative_budget_bytes"] = 50 * GIB

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_failed_budget_check_rejected(self):

        self.report["cumulative_budget_check"] = "FAIL"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )

    def test_invalid_run_id_rejected(self):

        self.report["run_id"] = "invalid"

        with self.assertRaises(RuntimeError):

            preflight.validate_report_header(
                self.report
            )


class TestReportAge(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

    def test_fresh_report_accepted(self):

        preflight.validate_report_age(
            self.report,
            now=FIXED_NOW,
        )

    def test_expired_report_rejected(self):

        with self.assertRaises(RuntimeError):

            preflight.validate_report_age(
                self.report,
                now=FIXED_NOW + timedelta(hours=25),
            )

    def test_future_report_rejected(self):

        with self.assertRaises(RuntimeError):

            preflight.validate_report_age(
                self.report,
                now=FIXED_NOW - timedelta(seconds=1),
            )

    def test_exact_expiration_boundary_accepted(self):

        preflight.validate_report_age(
            self.report,
            now=FIXED_NOW + timedelta(hours=24),
        )

    def test_beyond_expiration_boundary_rejected(self):

        with self.assertRaises(RuntimeError):

            preflight.validate_report_age(
                self.report,
                now=FIXED_NOW + timedelta(
                    hours=24,
                    seconds=1,
                ),
            )

    def test_timezone_missing_rejected(self):

        self.report["created_at"] = (
            "2026-12-11T12:00:00"
        )

        with self.assertRaises(RuntimeError):

            preflight.validate_report_age(
                self.report,
                now=FIXED_NOW,
            )


class TestBatchIntegrity(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

    def test_valid_batches(self):

        batches = preflight.validate_report_batches(
            self.report
        )

        self.assertEqual(len(batches), 2)

        self.assertEqual(
            sum(batch.expected_rows for batch in batches),
            600,
        )

    def test_empty_batches_rejected(self):

        self.report["batches"] = []

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_missing_batch_rejected(self):

        self.report["batches"].pop()

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_duplicate_batch_id_rejected(self):

        self.report["batches"][1]["batch_id"] = 1

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_overlapping_batches_rejected(self):

        self.report["batches"][1]["start_date"] = (
            "2024-01-02"
        )

        self.report["batches"][1]["end_date"] = (
            "2024-01-03"
        )

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_empty_date_interval_rejected(self):

        self.report["batches"][0]["end_date"] = (
            "2024-01-01"
        )

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_oversized_interval_rejected(self):

        self.report["batches"][0]["end_date"] = (
            "2024-01-20"
        )

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_negative_rows_rejected(self):

        self.report["batches"][0]["expected_rows"] = -1

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_boolean_row_count_rejected(self):

        self.report["batches"][0]["expected_rows"] = True

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_partition_count_mismatch_rejected(self):

        self.report["batches"][0]["partition_count"] = 3

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_selected_rows_mismatch_rejected(self):

        self.report["selected_expected_rows"] = 601

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )

    def test_warehouse_rows_mismatch_rejected(self):

        self.report["warehouse_rows"] = 601

        with self.assertRaises(RuntimeError):

            preflight.validate_report_batches(
                self.report
            )


class TestQueryIntegrity(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

        self.batches = preflight.validate_report_batches(
            self.report
        )

    def validate(self):

        preflight.validate_report_queries(
            self.report,
            self.batches,
        )

    def test_valid_queries(self):

        self.validate()

    def test_missing_query_rejected(self):

        self.report["queries"].pop()

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_duplicate_query_rejected(self):

        self.report["queries"][1] = copy.deepcopy(
            self.report["queries"][0]
        )

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_unexpected_query_name_rejected(self):

        self.report["queries"][0]["query_name"] = (
            "unexpected_query"
        )

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_wrong_query_batch_rejected(self):

        self.report["queries"][0]["batch_id"] = 2

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_wrong_query_type_rejected(self):

        self.report["queries"][0]["query_type"] = (
            "coverage"
        )

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_empty_sql_rejected(self):

        self.report["queries"][0]["sql"] = ""

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_modified_coverage_sql_rejected(self):

        self.report["queries"][1]["sql"] = "SELECT 1"

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_modified_null_sql_rejected(self):

        self.report["queries"][-1]["sql"] = "SELECT 1"

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_negative_processed_bytes_rejected(self):

        self.report["queries"][0]["processed_bytes"] = -1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_incorrect_query_budget_rejected(self):

        self.report["queries"][0]["budgeted_bytes"] = (
            20 * MIB
        )

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_individual_budget_exceeded(self):

        self.report["queries"][0]["processed_bytes"] = (
            2 * GIB
        )

        self.report["queries"][0]["budgeted_bytes"] = (
            2 * GIB
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Individual query budget exceeded",
        ):

            self.validate()

    def test_processed_total_mismatch_rejected(self):

        self.report["total_processed_bytes"] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_budget_total_mismatch_rejected(self):

        self.report["total_budgeted_bytes"] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_remaining_budget_mismatch_rejected(self):

        self.report["remaining_budget_bytes"] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_maximum_budget_mismatch_rejected(self):

        self.report[
            "maximum_individual_budgeted_bytes"
        ] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_batch_budget_mismatch_rejected(self):

        self.report["batches"][0][
            "total_budgeted_bytes"
        ] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_quality_estimate_mismatch_rejected(self):

        self.report["batches"][0][
            "quality_processed_bytes"
        ] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_coverage_estimate_mismatch_rejected(self):

        self.report["batches"][0][
            "coverage_processed_bytes"
        ] += 1

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_null_budget_mismatch_rejected(self):

        self.report["null_partition_budgeted_bytes"] += 1

        with self.assertRaises(RuntimeError):

            self.validate()


class TestTrustedQualitySQL(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

        self.batch = (
            preflight.validate_report_batches(
                self.report
            )[0]
        )

        self.query = self.report["queries"][0]

    @patch.object(
        preflight,
        "compile_quality_test",
        return_value="SELECT 1 WHERE FALSE",
    )
    def test_matching_quality_sql(self, mock_compile):

        result = preflight.validate_quality_sql(
            self.query,
            self.batch,
        )

        self.assertEqual(
            result,
            self.query["sql"],
        )

        mock_compile.assert_called_once_with(
            date(2024, 1, 1),
            date(2024, 1, 3),
        )

    @patch.object(
        preflight,
        "compile_quality_test",
        return_value="SELECT 1 WHERE FALSE",
    )
    def test_modified_quality_sql_rejected(
        self,
        mock_compile,
    ):

        self.query["sql"] = "SELECT 1"

        with self.assertRaises(RuntimeError):

            preflight.validate_quality_sql(
                self.query,
                self.batch,
            )

    @patch.object(
        preflight,
        "compile_quality_test",
    )
    def test_wrong_batch_rejected_before_compile(
        self,
        mock_compile,
    ):

        self.query["batch_id"] = 2

        with self.assertRaises(RuntimeError):

            preflight.validate_quality_sql(
                self.query,
                self.batch,
            )

        mock_compile.assert_not_called()

    @patch.object(
        preflight,
        "compile_quality_test",
        side_effect=RuntimeError(
            "Compilation failed"
        ),
    )
    def test_compilation_failure_propagates(
        self,
        mock_compile,
    ):

        with self.assertRaisesRegex(
            RuntimeError,
            "Compilation failed",
        ):

            preflight.validate_quality_sql(
                self.query,
                self.batch,
            )


class TestLiveWarehouse(unittest.TestCase):

    def setUp(self):

        self.report = make_valid_report()

        self.batches = (
            preflight.validate_report_batches(
                self.report
            )
        )

        self.partitions = [
            Partition(
                "20240101",
                date(2024, 1, 1),
                100,
                20 * MIB,
            ),
            Partition(
                "20240102",
                date(2024, 1, 2),
                200,
                30 * MIB,
            ),
            Partition(
                "20240110",
                date(2024, 1, 10),
                300,
                40 * MIB,
            ),
            Partition(
                "__NULL__",
                None,
                0,
                0,
            ),
        ]

        self.table = SimpleNamespace(
            num_rows=600,
            require_partition_filter=True,
            time_partitioning=SimpleNamespace(
                field="pickup_date",
                type_="DAY",
            ),
        )

        self.client = MagicMock()

        self.client.get_table.return_value = (
            self.table
        )

        patcher = patch.object(
            preflight,
            "discover_partitions",
            side_effect=lambda client: self.partitions,
        )

        self.mock_discover = patcher.start()

        self.addCleanup(patcher.stop)

    def validate(self):

        preflight.validate_live_warehouse(
            self.client,
            self.report,
            self.batches,
        )

    def test_matching_warehouse_metadata(self):

        self.validate()

        self.client.get_table.assert_called_once_with(
            f"{PROJECT_ID}."
            f"{WAREHOUSE_DATASET}."
            f"{WAREHOUSE_TABLE}"
        )

    def test_partition_protection_disabled(self):

        self.table.require_partition_filter = False

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_partition_configuration_missing(self):

        self.table.time_partitioning = None

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_wrong_partition_field(self):

        self.table.time_partitioning.field = "dropoff_date"

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_wrong_partition_granularity(self):

        self.table.time_partitioning.type_ = "MONTH"

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_changed_warehouse_row_count(self):

        self.table.num_rows = 601

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_missing_partition(self):

        self.partitions.pop(0)

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_missing_null_partition(self):

        self.partitions.pop()

        with self.assertRaises(RuntimeError):

            self.validate()

    def test_changed_logical_bytes(self):

        self.partitions[0] = Partition(
            "20240101",
            date(2024, 1, 1),
            100,
            21 * MIB,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Live logical bytes changed",
        ):

            self.validate()

    def test_redistributed_rows_between_batches(self):

        self.partitions[0] = Partition(
            "20240101",
            date(2024, 1, 1),
            110,
            20 * MIB,
        )

        self.partitions[2] = Partition(
            "20240110",
            date(2024, 1, 10),
            290,
            40 * MIB,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Live row count changed",
        ):

            self.validate()

    def test_no_direct_data_queries(self):

        self.validate()

        self.client.query.assert_not_called()


if __name__ == "__main__":

    unittest.main()
