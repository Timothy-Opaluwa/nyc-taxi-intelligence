
"""Unit tests for dbt validation estimation and budget protection."""

import subprocess
import tempfile
import unittest

from datetime import date, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

from scripts.dbt_validation_estimator import (
    MIB,
    GIB,
    LOCATION,
    DEFAULT_TOTAL_BUDGET,
    QueryEstimate,
    validate_date_interval,
    compile_quality_test,
    build_quality_query,
    build_coverage_query,
    build_null_partition_query,
    calculate_budgeted_bytes,
    estimate_query,
    enforce_query_budget,
    enforce_total_budget,
)


MODULE = "scripts.dbt_validation_estimator"


class TestDateValidation(unittest.TestCase):

    def test_valid_date_interval(self):
        validate_date_interval(
            date(2024, 1, 1),
            date(2024, 1, 8),
        )

    def test_equal_dates_rejected(self):
        with self.assertRaises(ValueError):
            validate_date_interval(
                date(2024, 1, 1),
                date(2024, 1, 1),
            )

    def test_reversed_dates_rejected(self):
        with self.assertRaises(ValueError):
            validate_date_interval(
                date(2024, 1, 8),
                date(2024, 1, 1),
            )

    def test_string_start_date_rejected(self):
        with self.assertRaises(TypeError):
            validate_date_interval(
                "2024-01-01",
                date(2024, 1, 8),
            )

    def test_string_end_date_rejected(self):
        with self.assertRaises(TypeError):
            validate_date_interval(
                date(2024, 1, 1),
                "2024-01-08",
            )

    def test_datetime_rejected(self):
        with self.assertRaises(TypeError):
            validate_date_interval(
                datetime(2024, 1, 1),
                date(2024, 1, 8),
            )


class TestQueryGeneration(unittest.TestCase):

    def test_quality_query_wrapper(self):
        sql = build_quality_query(
            "SELECT 1 AS violation;"
        )

        self.assertIn("COUNT(*) AS failures", sql)
        self.assertIn("should_warn", sql)
        self.assertIn("should_error", sql)
        self.assertIn("SELECT 1 AS violation", sql)
        self.assertNotIn("violation;", sql)

    def test_empty_quality_sql_rejected(self):
        with self.assertRaises(ValueError):
            build_quality_query("   ")

    def test_coverage_query_date_filters(self):
        sql = build_coverage_query(
            date(2024, 1, 7),
            date(2024, 1, 14),
        )

        self.assertIn(
            "pickup_date >= DATE '2024-01-07'",
            sql,
        )

        self.assertIn(
            "pickup_date < DATE '2024-01-14'",
            sql,
        )

    def test_coverage_query_metrics(self):
        sql = build_coverage_query(
            date(2024, 1, 7),
            date(2024, 1, 14),
        )

        expected_metrics = [
            "total_records",
            "days_covered",
            "first_date",
            "last_date",
            "accepted_records",
            "flagged_records",
        ]

        for metric in expected_metrics:
            with self.subTest(metric=metric):
                self.assertIn(metric, sql)

    def test_coverage_query_correct_dataset(self):
        sql = build_coverage_query(
            date(2024, 1, 7),
            date(2024, 1, 14),
        )

        self.assertIn(
            "stellar-polymer-513812-r1."
            "nyc_taxi_analytics.stg_yellow_trips",
            sql,
        )

    def test_invalid_coverage_interval_rejected(self):
        with self.assertRaises(ValueError):
            build_coverage_query(
                date(2024, 1, 14),
                date(2024, 1, 7),
            )

    def test_null_partition_query(self):
        sql = build_null_partition_query()

        self.assertIn(
            "WHERE pickup_date IS NULL",
            sql,
        )

        self.assertIn(
            "null_pickup_date_records",
            sql,
        )


class TestBillingCalculations(unittest.TestCase):

    def test_zero_bytes_minimum_allowance(self):
        self.assertEqual(
            calculate_budgeted_bytes(0),
            10 * MIB,
        )

    def test_small_query_minimum_allowance(self):
        self.assertEqual(
            calculate_budgeted_bytes(5 * MIB),
            10 * MIB,
        )

    def test_exact_minimum_allowance(self):
        self.assertEqual(
            calculate_budgeted_bytes(10 * MIB),
            10 * MIB,
        )

    def test_rounding_up_to_next_mib(self):
        self.assertEqual(
            calculate_budgeted_bytes(10 * MIB + 1),
            11 * MIB,
        )

    def test_exact_mib_not_rounded_further(self):
        self.assertEqual(
            calculate_budgeted_bytes(25 * MIB),
            25 * MIB,
        )

    def test_real_batch_four_estimate(self):
        self.assertEqual(
            calculate_budgeted_bytes(241080296),
            230 * MIB,
        )

    def test_negative_processing_bytes_rejected(self):
        with self.assertRaises(ValueError):
            calculate_budgeted_bytes(-1)


class TestIndividualBudgetProtection(unittest.TestCase):

    def test_query_within_budget(self):
        estimate = QueryEstimate(
            "quality",
            230 * MIB,
            230 * MIB,
        )

        enforce_query_budget(estimate)

    def test_query_exactly_at_limit(self):
        estimate = QueryEstimate(
            "quality",
            GIB,
            GIB,
        )

        enforce_query_budget(estimate)

    def test_query_exceeding_limit_rejected(self):
        estimate = QueryEstimate(
            "oversized_query",
            GIB + 1,
            GIB + MIB,
        )

        with self.assertRaises(RuntimeError):
            enforce_query_budget(estimate)

    def test_custom_individual_limit(self):
        estimate = QueryEstimate(
            "quality",
            100 * MIB,
            100 * MIB,
        )

        with self.assertRaises(RuntimeError):
            enforce_query_budget(
                estimate,
                maximum_bytes=50 * MIB,
            )

    def test_zero_individual_limit_rejected(self):
        estimate = QueryEstimate(
            "quality",
            MIB,
            10 * MIB,
        )

        with self.assertRaises(ValueError):
            enforce_query_budget(
                estimate,
                maximum_bytes=0,
            )


class TestCumulativeBudgetProtection(unittest.TestCase):

    def test_default_budget_configuration(self):
        self.assertEqual(
            DEFAULT_TOTAL_BUDGET,
            25 * GIB,
        )

    def test_pilot_workload_reconciliation(self):
        estimates = [
            QueryEstimate(
                "quality",
                241080296,
                230 * MIB,
            ),
            QueryEstimate(
                "coverage",
                11649358,
                12 * MIB,
            ),
            QueryEstimate(
                "null_partition",
                0,
                10 * MIB,
            ),
        ]

        total = enforce_total_budget(estimates)

        self.assertEqual(total, 252 * MIB)
        self.assertEqual(total, 264241152)

    def test_workload_exactly_at_budget(self):
        estimates = [
            QueryEstimate(
                "query_1",
                100 * MIB,
                100 * MIB,
            ),
            QueryEstimate(
                "query_2",
                100 * MIB,
                100 * MIB,
            ),
        ]

        total = enforce_total_budget(
            estimates,
            total_budget=200 * MIB,
        )

        self.assertEqual(total, 200 * MIB)

    def test_cumulative_budget_exceeded(self):
        estimates = [
            QueryEstimate(
                "query_1",
                100 * MIB,
                100 * MIB,
            ),
            QueryEstimate(
                "query_2",
                100 * MIB,
                100 * MIB,
            ),
        ]

        with self.assertRaises(RuntimeError):
            enforce_total_budget(
                estimates,
                total_budget=150 * MIB,
            )

    def test_empty_workload(self):
        self.assertEqual(
            enforce_total_budget([]),
            0,
        )

    def test_invalid_total_budget(self):
        with self.assertRaises(ValueError):
            enforce_total_budget(
                [],
                total_budget=0,
            )


class TestBigQueryEstimation(unittest.TestCase):

    def test_successful_dry_run(self):
        client = MagicMock()

        client.query.return_value.total_bytes_processed = (
            241080296
        )

        estimate = estimate_query(
            client,
            "quality",
            "SELECT 1",
        )

        self.assertEqual(
            estimate.query_name,
            "quality",
        )

        self.assertEqual(
            estimate.processed_bytes,
            241080296,
        )

        self.assertEqual(
            estimate.budgeted_bytes,
            230 * MIB,
        )

        client.query.assert_called_once()

    def test_dry_run_configuration(self):
        client = MagicMock()

        client.query.return_value.total_bytes_processed = 100

        estimate_query(
            client,
            "quality",
            "SELECT 1",
        )

        kwargs = client.query.call_args.kwargs
        config = kwargs["job_config"]

        self.assertTrue(config.dry_run)
        self.assertFalse(config.use_query_cache)
        self.assertEqual(kwargs["location"], LOCATION)

        client.query.return_value.result.assert_not_called()

    def test_missing_processing_estimate_rejected(self):
        client = MagicMock()

        client.query.return_value.total_bytes_processed = None

        with self.assertRaises(RuntimeError):
            estimate_query(
                client,
                "quality",
                "SELECT 1",
            )

    def test_negative_processing_estimate_rejected(self):
        client = MagicMock()

        client.query.return_value.total_bytes_processed = -1

        with self.assertRaises(ValueError):
            estimate_query(
                client,
                "quality",
                "SELECT 1",
            )

    def test_empty_query_rejected_before_cloud_call(self):
        client = MagicMock()

        with self.assertRaises(ValueError):
            estimate_query(
                client,
                "quality",
                "   ",
            )

        client.query.assert_not_called()

    def test_bigquery_exception_propagates(self):
        client = MagicMock()

        client.query.side_effect = RuntimeError(
            "Simulated BigQuery failure"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Simulated BigQuery failure",
        ):
            estimate_query(
                client,
                "quality",
                "SELECT 1",
            )


class TestDbtCompilation(unittest.TestCase):

    def setUp(self):
        self.start_date = date(2024, 1, 7)
        self.end_date = date(2024, 1, 14)

        self.temp_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_directory.cleanup)

        self.compiled_path = (
            Path(self.temp_directory.name) / "compiled.sql"
        )

        path_patcher = patch(
            f"{MODULE}.COMPILED_TEST_PATH",
            self.compiled_path,
        )

        path_patcher.start()
        self.addCleanup(path_patcher.stop)

        executable_patcher = patch(
            f"{MODULE}.shutil.which",
            return_value="dbt.exe",
        )

        self.mock_which = executable_patcher.start()
        self.addCleanup(executable_patcher.stop)

        subprocess_patcher = patch(
            f"{MODULE}.subprocess.run"
        )

        self.mock_run = subprocess_patcher.start()
        self.addCleanup(subprocess_patcher.stop)

    def simulate_successful_compilation(self, sql):

        def compile_side_effect(*args, **kwargs):

            self.compiled_path.write_text(
                sql,
                encoding="utf-8",
            )

            return subprocess.CompletedProcess(
                args=args[0],
                returncode=0,
                stdout="Compilation successful",
                stderr="",
            )

        self.mock_run.side_effect = compile_side_effect

    def valid_compiled_sql(self):
        return """
            SELECT *
            FROM test_table
            WHERE pickup_date >= date '2024-01-07'
              AND pickup_date < date '2024-01-14'
        """

    def test_successful_compilation(self):
        self.simulate_successful_compilation(
            self.valid_compiled_sql()
        )

        sql = compile_quality_test(
            self.start_date,
            self.end_date,
        )

        self.assertIn("2024-01-07", sql)
        self.assertIn("2024-01-14", sql)

    def test_correct_dbt_command_arguments(self):
        self.simulate_successful_compilation(
            self.valid_compiled_sql()
        )

        compile_quality_test(
            self.start_date,
            self.end_date,
        )

        command = self.mock_run.call_args.args[0]

        self.assertIn("compile", command)
        self.assertIn("--select", command)
        self.assertIn(
            "assert_stg_yellow_trips_quality",
            command,
        )
        self.assertIn("--target", command)
        self.assertIn("portfolio", command)

        variables = command[
            command.index("--vars") + 1
        ]

        self.assertIn(
            "quality_start_date: '2024-01-07'",
            variables,
        )

        self.assertIn(
            "quality_end_date: '2024-01-14'",
            variables,
        )

        self.assertTrue(variables.startswith("{"))
        self.assertTrue(variables.endswith("}"))

    def test_missing_dbt_executable_rejected(self):
        self.mock_which.return_value = None

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

        self.mock_run.assert_not_called()

    def test_failed_compilation_rejected(self):
        self.mock_run.return_value = (
            subprocess.CompletedProcess(
                args=["dbt.exe"],
                returncode=1,
                stdout="",
                stderr="Compilation failed",
            )
        )

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

    def test_stale_compiled_artifact_removed(self):
        self.compiled_path.write_text(
            "STALE SQL",
            encoding="utf-8",
        )

        self.mock_run.return_value = (
            subprocess.CompletedProcess(
                args=["dbt.exe"],
                returncode=1,
                stdout="",
                stderr="Compilation failed",
            )
        )

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

        self.assertFalse(
            self.compiled_path.exists()
        )

    def test_missing_compiled_artifact_rejected(self):
        self.mock_run.return_value = (
            subprocess.CompletedProcess(
                args=["dbt.exe"],
                returncode=0,
                stdout="Success",
                stderr="",
            )
        )

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

    def test_incorrect_start_date_rejected(self):
        sql = self.valid_compiled_sql().replace(
            "2024-01-07",
            "2024-01-01",
        )

        self.simulate_successful_compilation(sql)

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

    def test_incorrect_end_date_rejected(self):
        sql = self.valid_compiled_sql().replace(
            "2024-01-14",
            "2024-01-21",
        )

        self.simulate_successful_compilation(sql)

        with self.assertRaises(RuntimeError):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

    def test_compilation_timeout(self):
        self.mock_run.side_effect = (
            subprocess.TimeoutExpired(
                cmd="dbt.exe",
                timeout=180,
            )
        )

        with self.assertRaises(
            subprocess.TimeoutExpired
        ):
            compile_quality_test(
                self.start_date,
                self.end_date,
            )

    def test_invalid_interval_prevents_compilation(self):
        with self.assertRaises(ValueError):
            compile_quality_test(
                self.end_date,
                self.start_date,
            )

        self.mock_run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
