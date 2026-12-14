
"""Integration and failure-safety tests for historical validation."""

from __future__ import annotations

import unittest

from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from scripts.validate_dbt_history import (
    ValidationBatch,
)

from scripts.dbt_validation_estimator import (
    QueryEstimate,
    MIB,
    GIB,
    build_coverage_query,
    build_null_partition_query,
)

from scripts.dbt_validation_orchestrator import (
    OrchestrationError,
    index_planned_queries,
    prepare_trusted_queries,
    execute_historical_validation,
)

from scripts.dbt_validation_reconciliation import (
    ReconciliationError,
)

from scripts.dbt_validation_audit import (
    ExecutionAuditJournal,
    inspect_execution_state,
    read_audit_journal,
)


MODULE = "scripts.dbt_validation_orchestrator"

EXECUTOR = "scripts.dbt_validation_executor"

FINGERPRINT = "b" * 64

QUERY_ORDER = [
    "null_partition",
    "batch_1_quality",
    "batch_1_coverage",
    "batch_2_quality",
    "batch_2_coverage",
]


def make_batches():

    return [
        ValidationBatch(
            batch_id=1,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 3),
            partition_count=2,
            expected_rows=100,
            logical_bytes=80000,
        ),
        ValidationBatch(
            batch_id=2,
            start_date=date(2024, 1, 3),
            end_date=date(2024, 1, 6),
            partition_count=3,
            expected_rows=150,
            logical_bytes=120000,
        ),
    ]


def make_report(batches):

    queries = []

    for batch in batches:

        quality_name = (
            f"batch_{batch.batch_id}_quality"
        )

        coverage_name = (
            f"batch_{batch.batch_id}_coverage"
        )

        queries.extend(
            [
                {
                    "query_name": quality_name,
                    "sql": (
                        f"SELECT {batch.batch_id} AS marker"
                    ),
                },
                {
                    "query_name": coverage_name,
                    "sql": build_coverage_query(
                        batch.start_date,
                        batch.end_date,
                    ),
                },
            ]
        )

    queries.append(
        {
            "query_name": "null_partition",
            "sql": build_null_partition_query(),
        }
    )

    return {
        "warehouse_rows": 250,
        "expected_null_partition_rows": 0,
        "cumulative_budget_bytes": 25 * GIB,
        "individual_budget_bytes": GIB,
        "queries": queries,
    }


class TestTrustedQueryPreparation(unittest.TestCase):

    def setUp(self):

        self.batches = make_batches()

        self.report = make_report(
            self.batches
        )

    def prepare(self):

        with patch(
            f"{MODULE}.validate_quality_sql",
            side_effect=lambda query, batch: (
                query["sql"]
            ),
        ):

            return prepare_trusted_queries(
                self.report,
                self.batches,
            )

    def test_query_index(self):

        indexed = index_planned_queries(
            self.report
        )

        self.assertEqual(
            len(indexed),
            5,
        )

        self.assertEqual(
            set(indexed),
            set(QUERY_ORDER),
        )

    def test_duplicate_query_rejected(self):

        self.report["queries"].append(
            self.report["queries"][0].copy()
        )

        with self.assertRaisesRegex(
            OrchestrationError,
            "Duplicate planned query",
        ):

            index_planned_queries(
                self.report
            )

    def test_complete_trusted_query_set(self):

        trusted = self.prepare()

        self.assertEqual(
            set(trusted),
            set(QUERY_ORDER),
        )

    def test_modified_coverage_sql_rejected(self):

        for query in self.report["queries"]:

            if query["query_name"] == "batch_1_coverage":

                query["sql"] = "SELECT 0"

        with self.assertRaisesRegex(
            OrchestrationError,
            "Coverage SQL mismatch",
        ):

            self.prepare()

    def test_modified_null_sql_rejected(self):

        for query in self.report["queries"]:

            if query["query_name"] == "null_partition":

                query["sql"] = "SELECT 0"

        with self.assertRaisesRegex(
            OrchestrationError,
            "Null partition SQL mismatch",
        ):

            self.prepare()

    def test_unexpected_query_rejected(self):

        self.report["queries"].append(
            {
                "query_name": "unexpected_query",
                "sql": "SELECT 1",
            }
        )

        with self.assertRaisesRegex(
            OrchestrationError,
            "Trusted query coverage mismatch",
        ):

            self.prepare()

    def test_missing_query_rejected(self):

        self.report["queries"] = [
            query
            for query in self.report["queries"]
            if query["query_name"] != "batch_1_quality"
        ]

        with self.assertRaises(KeyError):

            self.prepare()

    def test_quality_sql_verification_failure(self):

        with patch(
            f"{MODULE}.validate_quality_sql",
            side_effect=RuntimeError(
                "Quality SQL verification failed"
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Quality SQL verification failed",
            ):

                prepare_trusted_queries(
                    self.report,
                    self.batches,
                )

    def test_regenerated_quality_sql_used(self):

        with patch(
            f"{MODULE}.validate_quality_sql",
            return_value="SELECT 999 AS trusted_marker",
        ) as verify:

            trusted = prepare_trusted_queries(
                self.report,
                self.batches,
            )

        self.assertEqual(
            verify.call_count,
            2,
        )

        self.assertEqual(
            trusted["batch_1_quality"],
            "SELECT 999 AS trusted_marker",
        )


class OrchestratorTestCase(unittest.TestCase):

    def setUp(self):

        self.temporary_directory = TemporaryDirectory()

        self.addCleanup(
            self.temporary_directory.cleanup
        )

        self.directory = Path(
            self.temporary_directory.name
        )

        self.batches = make_batches()

        self.report = make_report(
            self.batches
        )

        self.client = MagicMock()

        self.execution_order = []

        self.result_overrides = {}

        self.estimate_overrides = {}

        self.billing_overrides = {}

        self.timeout_query = None

        self.trusted_queries = {
            query["query_name"]: query["sql"]
            for query in self.report["queries"]
        }

        self.sql_to_name = {
            sql: name
            for name, sql in self.trusted_queries.items()
        }

        self.preflight = self.start_patch(
            f"{MODULE}.preflight_validation",
            return_value=(
                self.report,
                FINGERPRINT,
                self.batches,
            ),
        )

        self.identity = self.start_patch(
            f"{MODULE}.calculate_workload_fingerprint",
            return_value=FINGERPRINT,
        )

        self.prepare = self.start_patch(
            f"{MODULE}.prepare_trusted_queries",
            return_value=self.trusted_queries,
        )

        self.live_check = self.start_patch(
            f"{MODULE}.validate_live_warehouse"
        )

        self.estimator = self.start_patch(
            f"{EXECUTOR}.estimate_query",
            side_effect=self.simulate_estimate,
        )

        self.client.query.side_effect = (
            self.simulate_bigquery_job
        )

    def start_patch(self, target, **kwargs):

        patcher = patch(
            target,
            **kwargs,
        )

        mocked = patcher.start()

        self.addCleanup(
            patcher.stop
        )

        return mocked

    def simulate_estimate(
        self,
        client,
        query_name,
        sql,
    ):

        estimated_bytes = (
            self.estimate_overrides.get(
                query_name,
                10 * MIB,
            )
        )

        return QueryEstimate(
            query_name=query_name,
            processed_bytes=estimated_bytes,
            budgeted_bytes=estimated_bytes,
        )

    def make_result(self, query_name):

        if query_name in self.result_overrides:

            return self.result_overrides[
                query_name
            ]

        if query_name == "null_partition":

            return {
                "null_pickup_date_records": 0,
            }

        if query_name.endswith("_quality"):

            return {
                "failures": 0,
                "should_warn": False,
                "should_error": False,
            }

        batch_id = int(
            query_name.split("_")[1]
        )

        batch = self.batches[
            batch_id - 1
        ]

        accepted = (
            batch.expected_rows * 80 // 100
        )

        return {
            "total_records": batch.expected_rows,
            "days_covered": batch.partition_count,
            "first_date": batch.start_date,
            "last_date": (
                batch.end_date
                - timedelta(days=1)
            ),
            "accepted_records": accepted,
            "flagged_records": (
                batch.expected_rows - accepted
            ),
        }

    def simulate_bigquery_job(
        self,
        sql,
        **kwargs,
    ):

        query_name = self.sql_to_name[sql]

        self.execution_order.append(
            query_name
        )

        if query_name == self.timeout_query:

            raise TimeoutError(
                "Simulated BigQuery timeout"
            )

        job = MagicMock()

        job.job_id = kwargs["job_id"]

        job.state = "DONE"

        job.error_result = None

        job.total_bytes_processed = 10 * MIB

        job.total_bytes_billed = (
            self.billing_overrides.get(
                query_name,
                10 * MIB,
            )
        )

        job.result.return_value = [
            self.make_result(query_name)
        ]

        return job

    def execute(self, authorize=True):

        return execute_historical_validation(
            client=self.client,
            report_path=Path(
                "simulated_plan.json"
            ),
            authorize_execution=authorize,
            audit_directory=self.directory,
            lock_directory=self.directory / "locks",
        )

    def audit_files(self):

        return list(
            self.directory.glob(
                "validation_*.jsonl"
            )
        )

    def audit_state(self):

        files = self.audit_files()

        self.assertEqual(
            len(files),
            1,
        )

        return inspect_execution_state(
            files[0]
        )

    def audit_records(self):

        files = self.audit_files()

        self.assertEqual(
            len(files),
            1,
        )

        return read_audit_journal(
            files[0]
        )


class TestExecutionGuards(OrchestratorTestCase):

    def test_unauthorized_execution(self):

        with self.assertRaisesRegex(
            OrchestrationError,
            "has not been authorized",
        ):

            self.execute(authorize=False)

        self.preflight.assert_not_called()

        self.client.query.assert_not_called()

        self.assertEqual(
            self.audit_files(),
            [],
        )

    def test_integer_authorization_rejected(self):

        with self.assertRaises(
            OrchestrationError
        ):

            self.execute(authorize=1)

        self.preflight.assert_not_called()

    def test_string_authorization_rejected(self):

        with self.assertRaises(
            OrchestrationError
        ):

            self.execute(authorize="True")

        self.client.query.assert_not_called()

    def test_preflight_failure(self):

        self.preflight.side_effect = (
            RuntimeError("Preflight failed")
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Preflight failed",
        ):

            self.execute()

        self.prepare.assert_not_called()

        self.client.query.assert_not_called()

    def test_unexpected_planned_null_records(self):

        self.report[
            "expected_null_partition_rows"
        ] = 1

        with self.assertRaisesRegex(
            OrchestrationError,
            "Unexpected null partition records",
        ):

            self.execute()

        self.prepare.assert_not_called()

        self.client.query.assert_not_called()

    def test_trusted_sql_preparation_failure(self):

        self.prepare.side_effect = (
            RuntimeError("SQL preparation failed")
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "SQL preparation failed",
        ):

            self.execute()

        self.client.query.assert_not_called()

    def test_incomplete_trusted_query_count(self):

        self.trusted_queries.pop(
            "batch_2_quality"
        )

        with self.assertRaisesRegex(
            OrchestrationError,
            "Unexpected trusted query count",
        ):

            self.execute()

        self.client.query.assert_not_called()

    def test_initial_warehouse_recheck_failure(self):

        self.live_check.side_effect = (
            RuntimeError("Warehouse changed")
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Warehouse changed",
        ):

            self.execute()

        self.client.query.assert_not_called()

        self.assertEqual(
            self.audit_files(),
            [],
        )

    def test_invalid_runtime_budget(self):

        self.report[
            "cumulative_budget_bytes"
        ] = 26 * GIB

        with self.assertRaises(ValueError):

            self.execute()

        self.client.query.assert_not_called()


class TestSuccessfulExecution(OrchestratorTestCase):

    def test_complete_warehouse_validation(self):

        result = self.execute()

        warehouse = result.warehouse_result

        self.assertEqual(
            warehouse["status"],
            "PASS",
        )

        self.assertEqual(
            warehouse["validated_rows"],
            250,
        )

        self.assertEqual(
            warehouse["completed_batches"],
            2,
        )

        self.assertEqual(
            warehouse["accepted_records"],
            200,
        )

        self.assertEqual(
            warehouse["flagged_records"],
            50,
        )

        self.assertEqual(
            warehouse["quality_failures"],
            0,
        )

    def test_sequential_execution_order(self):

        self.execute()

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER,
        )

    def test_runtime_billing_reconciliation(self):

        result = self.execute()

        budget = result.runtime_budget

        self.assertEqual(
            budget["actual_billed_bytes"],
            50 * MIB,
        )

        self.assertEqual(
            budget["remaining_bytes"],
            25 * GIB - 50 * MIB,
        )

        self.assertEqual(
            budget["completed_queries"],
            5,
        )

        self.assertEqual(
            budget["reserved_bytes"],
            0,
        )

        self.assertEqual(
            budget["uncertain_bytes"],
            0,
        )

        self.assertFalse(
            budget["blocked"]
        )

    def test_fresh_estimate_for_every_query(self):

        self.execute()

        self.assertEqual(
            self.estimator.call_count,
            5,
        )

    def test_query_billing_limits(self):

        self.execute()

        for call in self.client.query.call_args_list:

            config = call.kwargs[
                "job_config"
            ]

            self.assertEqual(
                config.maximum_bytes_billed,
                10 * MIB,
            )

            self.assertFalse(
                config.use_query_cache
            )

            self.assertIsNone(
                call.kwargs["job_retry"]
            )

    def test_unique_job_identifiers(self):

        self.execute()

        identifiers = [
            call.kwargs["job_id"]
            for call in self.client.query.call_args_list
        ]

        self.assertEqual(
            len(set(identifiers)),
            5,
        )

    def test_warehouse_rechecked_twice(self):

        self.execute()

        self.assertEqual(
            self.live_check.call_count,
            2,
        )

    def test_persistent_audit_event_count(self):

        self.execute()

        records = self.audit_records()

        self.assertEqual(
            len(records),
            14,
        )

        self.assertEqual(
            records[-1]["payload"]["event"],
            "EXECUTION_COMPLETED",
        )

    def test_audit_query_coverage(self):

        self.execute()

        state = self.audit_state()

        self.assertEqual(
            state["status"],
            "COMPLETED_RECORDED",
        )

        self.assertEqual(
            set(state["completed_queries"]),
            set(QUERY_ORDER),
        )

        self.assertEqual(
            state["unresolved_queries"],
            [],
        )

        self.assertEqual(
            state["reconciled_batches"],
            2,
        )

    def test_audit_billing_matches_runtime(self):

        result = self.execute()

        recorded_billing = sum(
            record["payload"]["actual_billed_bytes"]
            for record in self.audit_records()
            if record["payload"]["event"]
            == "QUERY_COMPLETED"
        )

        self.assertEqual(
            recorded_billing,
            result.runtime_budget[
                "actual_billed_bytes"
            ],
        )

    def test_execution_identity_consistency(self):

        result = self.execute()

        for record in self.audit_records():

            self.assertEqual(
                record["execution_id"],
                result.execution_id,
            )

            self.assertEqual(
                record["plan_fingerprint"],
                FINGERPRINT,
            )


class TestExecutionFailures(OrchestratorTestCase):

    def test_null_partition_failure_stops_workload(self):

        self.result_overrides[
            "null_partition"
        ] = {
            "null_pickup_date_records": 1,
        }

        with self.assertRaises(
            ReconciliationError
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            ["null_partition"],
        )

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_quality_failure_stops_coverage(self):

        self.result_overrides[
            "batch_1_quality"
        ] = {
            "failures": 1,
            "should_warn": True,
            "should_error": True,
        }

        with self.assertRaises(
            ReconciliationError
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            [
                "null_partition",
                "batch_1_quality",
            ],
        )

        self.assertEqual(
            self.audit_state()["reconciled_batches"],
            0,
        )

    def test_coverage_failure_stops_next_batch(self):

        result = self.make_result(
            "batch_1_coverage"
        )

        result["total_records"] = 99

        self.result_overrides[
            "batch_1_coverage"
        ] = result

        with self.assertRaises(
            ReconciliationError
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER[:3],
        )

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_false_pass_rejected(self):

        self.result_overrides[
            "batch_1_coverage"
        ] = {
            "total_records": 0,
            "days_covered": 0,
            "first_date": None,
            "last_date": None,
            "accepted_records": 0,
            "flagged_records": 0,
        }

        with self.assertRaises(
            ReconciliationError
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER[:3],
        )

    def test_timeout_preserves_unresolved_query(self):

        self.timeout_query = (
            "batch_1_quality"
        )

        with self.assertRaises(
            TimeoutError
        ):

            self.execute()

        state = self.audit_state()

        self.assertEqual(
            state["unresolved_queries"],
            ["batch_1_quality"],
        )

        self.assertEqual(
            state["completed_queries"],
            ["null_partition"],
        )

        self.assertFalse(
            state["automatic_resume_allowed"]
        )

    def test_timeout_preserves_uncertain_billing(self):

        self.timeout_query = (
            "batch_1_quality"
        )

        with self.assertRaises(
            TimeoutError
        ):

            self.execute()

        terminal = self.audit_records()[-1][
            "payload"
        ]

        budget = terminal[
            "runtime_budget"
        ]

        self.assertEqual(
            budget["actual_billed_bytes"],
            10 * MIB,
        )

        self.assertEqual(
            budget["uncertain_bytes"],
            10 * MIB,
        )

        self.assertTrue(
            budget["blocked"]
        )

    def test_no_retry_after_timeout(self):

        self.timeout_query = (
            "batch_1_quality"
        )

        with self.assertRaises(
            TimeoutError
        ):

            self.execute()

        self.assertEqual(
            self.execution_order.count(
                "batch_1_quality"
            ),
            1,
        )

        self.assertEqual(
            self.client.query.call_count,
            2,
        )

    def test_individual_budget_rejection(self):

        self.estimate_overrides[
            "batch_1_quality"
        ] = 2 * GIB

        with self.assertRaisesRegex(
            RuntimeError,
            "Individual query allowance exceeded",
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            ["null_partition"],
        )

    def test_cumulative_budget_rejection(self):

        self.report[
            "cumulative_budget_bytes"
        ] = 20 * MIB

        with self.assertRaisesRegex(
            RuntimeError,
            "Cumulative execution allowance exceeded",
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER[:2],
        )

    def test_actual_billing_overrun(self):

        self.billing_overrides[
            "batch_1_quality"
        ] = 11 * MIB

        with self.assertRaisesRegex(
            RuntimeError,
            "Actual billed bytes exceeded reservation",
        ):

            self.execute()

        terminal = self.audit_records()[-1][
            "payload"
        ]

        self.assertTrue(
            terminal["runtime_budget"]["blocked"]
        )

        self.assertEqual(
            terminal["runtime_budget"][
                "actual_billed_bytes"
            ],
            21 * MIB,
        )

    def test_final_warehouse_recheck_failure(self):

        self.live_check.side_effect = [
            None,
            RuntimeError("Warehouse changed"),
        ]

        with self.assertRaisesRegex(
            RuntimeError,
            "Warehouse changed",
        ):

            self.execute()

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER,
        )

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_warehouse_reconciliation_failure(self):

        with patch(
            f"{MODULE}.reconcile_warehouse",
            side_effect=ReconciliationError(
                "Final reconciliation failed"
            ),
        ):

            with self.assertRaises(
                ReconciliationError
            ):

                self.execute()

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_second_batch_failure_preserves_first(self):

        self.result_overrides[
            "batch_2_quality"
        ] = {
            "failures": 1,
            "should_warn": True,
            "should_error": True,
        }

        with self.assertRaises(
            ReconciliationError
        ):

            self.execute()

        self.assertEqual(
            self.audit_state()["reconciled_batches"],
            1,
        )

        self.assertEqual(
            self.execution_order,
            QUERY_ORDER[:4],
        )

    def test_failure_event_is_terminal(self):

        self.timeout_query = (
            "batch_1_quality"
        )

        with self.assertRaises(
            TimeoutError
        ):

            self.execute()

        events = [
            record["payload"]["event"]
            for record in self.audit_records()
        ]

        self.assertEqual(
            events[-1],
            "EXECUTION_FAILED",
        )

        self.assertNotIn(
            "EXECUTION_COMPLETED",
            events,
        )


class TestAuditFailureProtection(OrchestratorTestCase):

    def test_journal_creation_failure(self):

        with patch(
            f"{MODULE}.ExecutionAuditJournal",
            side_effect=OSError(
                "Storage unavailable"
            ),
        ):

            with self.assertRaisesRegex(
                OSError,
                "Storage unavailable",
            ):

                self.execute()

        self.client.query.assert_not_called()

    def test_submission_intent_failure(self):

        original = (
            ExecutionAuditJournal.record_event
        )

        def fail_submission(journal, event):

            if event["event"] == "SUBMISSION_INTENT":

                raise OSError(
                    "Submission intent write failed"
                )

            return original(
                journal,
                event,
            )

        with patch.object(
            ExecutionAuditJournal,
            "record_event",
            new=fail_submission,
        ):

            with self.assertRaisesRegex(
                OSError,
                "Submission intent write failed",
            ):

                self.execute()

        self.client.query.assert_not_called()

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_completion_record_failure(self):

        original = (
            ExecutionAuditJournal.record_event
        )

        def fail_completion(journal, event):

            if event["event"] == "QUERY_COMPLETED":

                raise OSError(
                    "Completion write failed"
                )

            return original(
                journal,
                event,
            )

        with patch.object(
            ExecutionAuditJournal,
            "record_event",
            new=fail_completion,
        ):

            with self.assertRaisesRegex(
                OSError,
                "Completion write failed",
            ):

                self.execute()

        self.assertEqual(
            self.execution_order,
            ["null_partition"],
        )

        self.assertEqual(
            self.audit_state()["unresolved_queries"],
            ["null_partition"],
        )

    def test_original_error_preserved(self):

        original = (
            ExecutionAuditJournal.record_event
        )

        def fail_terminal_event(journal, event):

            if event["event"] == "EXECUTION_FAILED":

                raise OSError(
                    "Failure evidence unavailable"
                )

            return original(
                journal,
                event,
            )

        self.timeout_query = (
            "batch_1_quality"
        )

        with patch.object(
            ExecutionAuditJournal,
            "record_event",
            new=fail_terminal_event,
        ):

            with self.assertRaises(
                TimeoutError
            ) as captured:

                self.execute()

        self.assertIn(
            "Simulated BigQuery timeout",
            str(captured.exception),
        )

        self.assertTrue(
            any(
                "Failure evidence could not be persisted"
                in note
                for note in captured.exception.__notes__
            )
        )

    def test_audit_inspection_failure(self):

        with patch(
            f"{MODULE}.inspect_execution_state",
            side_effect=RuntimeError(
                "Audit integrity failure"
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Audit integrity failure",
            ):

                self.execute()

        self.assertEqual(
            self.audit_state()["status"],
            "FAILED_RECORDED",
        )

    def test_unresolved_audit_query_rejected(self):

        with patch(
            f"{MODULE}.inspect_execution_state",
            return_value={
                "unresolved_queries": [
                    "batch_1_quality"
                ],
            },
        ):

            with self.assertRaisesRegex(
                OrchestrationError,
                "Unresolved queries remain",
            ):

                self.execute()

    def test_audit_query_coverage_mismatch(self):

        with patch(
            f"{MODULE}.inspect_execution_state",
            return_value={
                "unresolved_queries": [],
                "completed_queries": [
                    "null_partition"
                ],
            },
        ):

            with self.assertRaisesRegex(
                OrchestrationError,
                "Audit query coverage mismatch",
            ):

                self.execute()

    def test_audit_batch_coverage_mismatch(self):

        with patch(
            f"{MODULE}.inspect_execution_state",
            return_value={
                "unresolved_queries": [],
                "completed_queries": QUERY_ORDER,
                "reconciled_batches": 1,
            },
        ):

            with self.assertRaisesRegex(
                OrchestrationError,
                "Audit batch coverage mismatch",
            ):

                self.execute()


if __name__ == "__main__":

    unittest.main()
