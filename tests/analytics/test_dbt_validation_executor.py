
"""Automated safety tests for the BigQuery validation executor."""

from __future__ import annotations

import inspect
import unittest

from unittest.mock import MagicMock, patch

from google.cloud import bigquery

from scripts.dbt_validation_executor import (
    build_job_id,
    build_execution_config,
    validate_query_identity,
    execute_validation_query,
    QUERY_TIMEOUT_SECONDS,
)

from scripts.dbt_validation_runtime import (
    RuntimeBudget,
)

from scripts.dbt_validation_estimator import (
    QueryEstimate,
    MIB,
    GIB,
    PROJECT_ID,
    LOCATION,
)


EXECUTION_ID = "a" * 32

QUERY_NAME = "batch_4_quality"

TRUSTED_SQL = "SELECT 0 AS failures"

ESTIMATOR_PATH = (
    "scripts.dbt_validation_executor.estimate_query"
)


class TestBigQueryCompatibility(unittest.TestCase):

    def test_client_query_parameters(self):

        parameters = inspect.signature(
            bigquery.Client.query
        ).parameters

        for name in (
            "job_id",
            "job_config",
            "project",
            "location",
            "job_retry",
        ):

            self.assertIn(name, parameters)

    def test_query_result_parameters(self):

        parameters = inspect.signature(
            bigquery.QueryJob.result
        ).parameters

        for name in (
            "timeout",
            "job_retry",
        ):

            self.assertIn(name, parameters)


class TestJobIdentity(unittest.TestCase):

    def test_deterministic_identifier(self):

        first = build_job_id(
            EXECUTION_ID,
            QUERY_NAME,
        )

        second = build_job_id(
            EXECUTION_ID,
            QUERY_NAME,
        )

        self.assertEqual(first, second)

    def test_different_queries_have_different_ids(self):

        first = build_job_id(
            EXECUTION_ID,
            "batch_4_quality",
        )

        second = build_job_id(
            EXECUTION_ID,
            "batch_4_coverage",
        )

        self.assertNotEqual(first, second)

    def test_different_executions_have_different_ids(self):

        first = build_job_id(
            "a" * 32,
            QUERY_NAME,
        )

        second = build_job_id(
            "b" * 32,
            QUERY_NAME,
        )

        self.assertNotEqual(first, second)

    def test_invalid_execution_identifier(self):

        for value in (
            "",
            "invalid",
            "z" * 32,
            "a" * 31,
            None,
            123,
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    build_job_id(
                        value,
                        QUERY_NAME,
                    )

    def test_invalid_query_name(self):

        for value in (
            "",
            "invalid name",
            "query-name",
            "A" * 10,
            "a" * 101,
            None,
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    build_job_id(
                        EXECUTION_ID,
                        value,
                    )

    def test_job_identifier_format(self):

        job_id = build_job_id(
            EXECUTION_ID,
            QUERY_NAME,
        )

        self.assertRegex(
            job_id,
            r"^nyc_taxi_validation_[0-9a-f]{64}$",
        )


class TestExecutionConfiguration(unittest.TestCase):

    def test_billing_limit(self):

        config = build_execution_config(
            230 * MIB
        )

        self.assertEqual(
            config.maximum_bytes_billed,
            230 * MIB,
        )

    def test_standard_sql_enabled(self):

        config = build_execution_config(MIB)

        self.assertFalse(
            config.use_legacy_sql
        )

    def test_query_cache_disabled(self):

        config = build_execution_config(MIB)

        self.assertFalse(
            config.use_query_cache
        )

    def test_execution_mode(self):

        config = build_execution_config(MIB)

        self.assertFalse(config.dry_run)

    def test_interactive_priority(self):

        config = build_execution_config(MIB)

        self.assertEqual(
            config.priority,
            bigquery.QueryPriority.INTERACTIVE,
        )

    def test_application_labels(self):

        config = build_execution_config(MIB)

        self.assertEqual(
            config.labels["application"],
            "nyc-taxi-intelligence",
        )

        self.assertEqual(
            config.labels["component"],
            "historical-validation",
        )

    def test_exact_maximum_limit(self):

        config = build_execution_config(GIB)

        self.assertEqual(
            config.maximum_bytes_billed,
            GIB,
        )

    def test_excessive_limit_rejected(self):

        with self.assertRaises(ValueError):

            build_execution_config(GIB + 1)

    def test_invalid_limits_rejected(self):

        for value in (
            0,
            -1,
            True,
            None,
            10.5,
            "100",
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    build_execution_config(value)


class TestQueryIdentity(unittest.TestCase):

    def test_valid_quality_query(self):

        validate_query_identity(
            "batch_4_quality",
            TRUSTED_SQL,
        )

    def test_valid_coverage_query(self):

        validate_query_identity(
            "batch_4_coverage",
            TRUSTED_SQL,
        )

    def test_valid_null_partition_query(self):

        validate_query_identity(
            "null_partition",
            TRUSTED_SQL,
        )

    def test_invalid_query_names(self):

        for name in (
            "batch_0_quality",
            "batch_01_quality",
            "batch_4_delete",
            "unknown_query",
            "",
            None,
        ):

            with self.subTest(name=name):

                with self.assertRaises(ValueError):

                    validate_query_identity(
                        name,
                        TRUSTED_SQL,
                    )

    def test_empty_sql_rejected(self):

        for sql in ("", "   ", None):

            with self.subTest(sql=sql):

                with self.assertRaises(ValueError):

                    validate_query_identity(
                        QUERY_NAME,
                        sql,
                    )

    def test_non_select_sql_rejected(self):

        with self.assertRaises(ValueError):

            validate_query_identity(
                QUERY_NAME,
                "DELETE FROM example",
            )

    def test_select_with_leading_whitespace(self):

        validate_query_identity(
            QUERY_NAME,
            "\n   select 1",
        )


class TestControlledExecution(unittest.TestCase):

    def setUp(self):

        self.client = MagicMock()

        self.budget = RuntimeBudget()

        self.events = []

        self.job = MagicMock()

        self.job.job_id = build_job_id(
            EXECUTION_ID,
            QUERY_NAME,
        )

        self.job.state = "DONE"

        self.job.error_result = None

        self.job.total_bytes_processed = 19 * MIB

        self.job.total_bytes_billed = 19 * MIB

        self.job.result.return_value = [
            {
                "failures": 0,
                "should_warn": False,
                "should_error": False,
            }
        ]

        self.client.query.return_value = self.job

        self.estimate = QueryEstimate(
            QUERY_NAME,
            20 * MIB,
            20 * MIB,
        )

        self.estimator_patch = patch(
            ESTIMATOR_PATH,
            return_value=self.estimate,
        )

        self.estimator = self.estimator_patch.start()

        self.addCleanup(
            self.estimator_patch.stop
        )

    def execute(self, **overrides):

        arguments = {
            "client": self.client,
            "budget": self.budget,
            "execution_id": EXECUTION_ID,
            "query_name": QUERY_NAME,
            "trusted_sql": TRUSTED_SQL,
            "record_event": self.events.append,
        }

        arguments.update(overrides)

        return execute_validation_query(
            **arguments
        )

    def assert_uncertain(self):

        self.assertTrue(
            self.budget.blocked
        )

        self.assertEqual(
            self.budget.uncertain_bytes,
            20 * MIB,
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            0,
        )

    def test_successful_execution(self):

        evidence = self.execute()

        self.assertEqual(
            evidence.query_name,
            QUERY_NAME,
        )

        self.assertEqual(
            evidence.result["failures"],
            0,
        )

        self.assertEqual(
            evidence.actual_billed_bytes,
            19 * MIB,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            1,
        )

        self.assertFalse(
            self.budget.blocked
        )

    def test_fresh_estimation_called(self):

        self.execute()

        self.estimator.assert_called_once_with(
            self.client,
            QUERY_NAME,
            TRUSTED_SQL,
        )

    def test_reserved_billing_limit_submitted(self):

        self.execute()

        config = (
            self.client.query.call_args
            .kwargs["job_config"]
        )

        self.assertEqual(
            config.maximum_bytes_billed,
            20 * MIB,
        )

    def test_correct_project_and_location(self):

        self.execute()

        arguments = (
            self.client.query.call_args.kwargs
        )

        self.assertEqual(
            arguments["project"],
            PROJECT_ID,
        )

        self.assertEqual(
            arguments["location"],
            LOCATION,
        )

    def test_deterministic_job_id_submitted(self):

        self.execute()

        self.assertEqual(
            self.client.query.call_args.kwargs[
                "job_id"
            ],
            build_job_id(
                EXECUTION_ID,
                QUERY_NAME,
            ),
        )

    def test_job_retries_disabled(self):

        self.execute()

        self.assertIsNone(
            self.client.query.call_args.kwargs[
                "job_retry"
            ]
        )

        self.assertIsNone(
            self.job.result.call_args.kwargs[
                "job_retry"
            ]
        )

    def test_result_timeout_configured(self):

        self.execute()

        self.assertEqual(
            self.job.result.call_args.kwargs[
                "timeout"
            ],
            QUERY_TIMEOUT_SECONDS,
        )

    def test_unused_reservation_released(self):

        self.execute()

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            25 * GIB - 19 * MIB,
        )

    def test_success_events_recorded(self):

        self.execute()

        self.assertEqual(
            [
                event["event"]
                for event in self.events
            ],
            [
                "SUBMISSION_INTENT",
                "QUERY_COMPLETED",
            ],
        )

    def test_submission_intent_precedes_query(self):

        def submit(*args, **kwargs):

            self.assertEqual(
                len(self.events),
                1,
            )

            self.assertEqual(
                self.events[0]["event"],
                "SUBMISSION_INTENT",
            )

            return self.job

        self.client.query.side_effect = submit

        self.execute()

        self.client.query.assert_called_once()

    def test_failed_estimation_prevents_submission(self):

        self.estimator.side_effect = RuntimeError(
            "Dry run failed"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Dry run failed",
        ):

            self.execute()

        self.client.query.assert_not_called()

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(self.events, [])

    def test_excessive_estimate_prevents_submission(self):

        self.estimator.return_value = QueryEstimate(
            QUERY_NAME,
            2 * GIB,
            2 * GIB,
        )

        with self.assertRaises(RuntimeError):

            self.execute()

        self.client.query.assert_not_called()

        self.assertEqual(self.events, [])

    def test_cumulative_limit_prevents_submission(self):

        self.budget = RuntimeBudget(
            total_budget=19 * MIB
        )

        with self.assertRaises(RuntimeError):

            self.execute()

        self.client.query.assert_not_called()

    def test_invalid_identity_prevents_estimation(self):

        with self.assertRaises(ValueError):

            self.execute(
                query_name="invalid_query"
            )

        self.estimator.assert_not_called()

        self.client.query.assert_not_called()

    def test_missing_event_recorder_rejected(self):

        with self.assertRaises(ValueError):

            self.execute(
                record_event=None
            )

        self.estimator.assert_not_called()

        self.client.query.assert_not_called()

    def test_failed_intent_recording_releases_budget(self):

        recorder = MagicMock(
            side_effect=OSError(
                "Audit storage unavailable"
            )
        )

        with self.assertRaises(OSError):

            self.execute(
                record_event=recorder
            )

        self.client.query.assert_not_called()

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            0,
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            25 * GIB,
        )

    def test_submission_timeout_blocks_budget(self):

        self.client.query.side_effect = TimeoutError(
            "Submission timeout"
        )

        with self.assertRaises(TimeoutError):

            self.execute()

        self.assert_uncertain()

        self.client.query.assert_called_once()

    def test_result_timeout_blocks_budget(self):

        self.job.result.side_effect = TimeoutError(
            "Result timeout"
        )

        with self.assertRaises(TimeoutError):

            self.execute()

        self.assert_uncertain()

    def test_unexpected_job_identifier_blocks_budget(self):

        self.job.job_id = "unexpected_job"

        with self.assertRaisesRegex(
            RuntimeError,
            "Unexpected BigQuery job identifier",
        ):

            self.execute()

        self.assert_uncertain()

        self.job.result.assert_not_called()

    def test_unconfirmed_job_completion(self):

        self.job.state = "RUNNING"

        with self.assertRaisesRegex(
            RuntimeError,
            "BigQuery job completion not confirmed",
        ):

            self.execute()

        self.assert_uncertain()

    def test_reported_job_error(self):

        self.job.error_result = {
            "reason": "internalError"
        }

        with self.assertRaisesRegex(
            RuntimeError,
            "BigQuery reported a job error",
        ):

            self.execute()

        self.assert_uncertain()

    def test_missing_billing_information(self):

        self.job.total_bytes_billed = None

        with self.assertRaises(ValueError):

            self.execute()

        self.assert_uncertain()

    def test_missing_processed_bytes(self):

        self.job.total_bytes_processed = None

        with self.assertRaises(ValueError):

            self.execute()

        self.assert_uncertain()

    def test_negative_billing_information(self):

        self.job.total_bytes_billed = -1

        with self.assertRaises(ValueError):

            self.execute()

        self.assert_uncertain()

    def test_billing_above_reservation_blocks_budget(self):

        self.job.total_bytes_billed = 21 * MIB

        with self.assertRaises(RuntimeError):

            self.execute()

        self.assertTrue(
            self.budget.blocked
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            21 * MIB,
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

    def test_empty_result_rejected(self):

        self.job.result.return_value = []

        with self.assertRaisesRegex(
            RuntimeError,
            "Expected exactly one validation result row",
        ):

            self.execute()

        self.assertEqual(
            self.budget.actual_billed_bytes,
            19 * MIB,
        )

        self.assertEqual(
            self.events[-1]["event"],
            "QUERY_RESULT_INVALID",
        )

    def test_multiple_result_rows_rejected(self):

        self.job.result.return_value = [
            {"failures": 0},
            {"failures": 1},
        ]

        with self.assertRaises(RuntimeError):

            self.execute()

        self.assertEqual(
            self.budget.actual_billed_bytes,
            19 * MIB,
        )

    def test_failure_event_recorded(self):

        self.client.query.side_effect = TimeoutError(
            "Network failure"
        )

        with self.assertRaises(TimeoutError):

            self.execute()

        self.assertEqual(
            self.events[-1]["event"],
            "QUERY_EXECUTION_FAILED",
        )

        self.assertEqual(
            self.events[-1]["error_type"],
            "TimeoutError",
        )

        self.assertTrue(
            self.events[-1]["budget"]["blocked"]
        )

    def test_duplicate_completed_query_rejected(self):

        self.execute()

        with self.assertRaises(RuntimeError):

            self.execute()

        self.client.query.assert_called_once()

    def test_blocked_budget_prevents_further_execution(self):

        self.client.query.side_effect = TimeoutError(
            "Network failure"
        )

        with self.assertRaises(TimeoutError):

            self.execute()

        self.estimator.reset_mock()

        with self.assertRaisesRegex(
            RuntimeError,
            "Runtime budget is blocked",
        ):

            self.execute()

        self.estimator.assert_not_called()

        self.client.query.assert_called_once()

    def test_completion_recording_failure_preserves_billing(self):

        def recorder(event):

            if event["event"] == "QUERY_COMPLETED":

                raise OSError(
                    "Audit write failed"
                )

            self.events.append(event)

        with self.assertRaises(OSError):

            self.execute(
                record_event=recorder
            )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            19 * MIB,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            1,
        )

        self.client.query.assert_called_once()

    def test_quality_failure_is_returned_for_reconciliation(self):

        self.job.result.return_value = [
            {
                "failures": 5,
                "should_warn": True,
                "should_error": True,
            }
        ]

        evidence = self.execute()

        self.assertEqual(
            evidence.result["failures"],
            5,
        )

        self.assertTrue(
            evidence.result["should_error"]
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            19 * MIB,
        )


if __name__ == "__main__":

    unittest.main()
