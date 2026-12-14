
"""Integration safety tests for orchestration and execution locking."""

from __future__ import annotations

import unittest

from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts.dbt_validation_estimator import GIB

from scripts.dbt_validation_lock import (
    HistoricalExecutionLock,
    ExecutionLockError,
    DuplicateWorkloadError,
    read_json,
)

from scripts.dbt_validation_orchestrator import (
    execute_historical_validation,
    OrchestrationError,
)


MODULE = "scripts.dbt_validation_orchestrator"

FINGERPRINT_A = "a" * 64
FINGERPRINT_B = "b" * 64


class TestOrchestratorLockIntegration(unittest.TestCase):

    def setUp(self):

        self.temporary_directory = TemporaryDirectory()

        self.addCleanup(
            self.temporary_directory.cleanup
        )

        self.directory = Path(
            self.temporary_directory.name
        )

        self.lock_directory = (
            self.directory / "locks"
        )

        self.audit_directory = (
            self.directory / "audit"
        )

        self.report_path = (
            self.directory / "plan.json"
        )

        self.lock_path = (
            self.lock_directory
            / "historical_validation.lock"
        )

        self.claim_path = (
            self.lock_directory
            / f"claim_{FINGERPRINT_A}.json"
        )

        self.client = MagicMock()

        self.report = {
            "warehouse_rows": 100,
            "expected_null_partition_rows": 0,
            "cumulative_budget_bytes": 25 * GIB,
            "individual_budget_bytes": GIB,
        }

        self.batches = [
            SimpleNamespace(batch_id=1)
        ]

        self.trusted_queries = {
            "null_partition": "SELECT 0",
            "batch_1_quality": "SELECT 0",
            "batch_1_coverage": "SELECT 0",
        }

        self.execution_order = []

        self.stack = ExitStack()

        self.addCleanup(
            self.stack.close
        )

        self.preflight = self.mock_component(
            "preflight_validation",
            return_value=(
                self.report,
                FINGERPRINT_A,
                self.batches,
            ),
        )

        self.identity = self.mock_component(
            "calculate_workload_fingerprint",
            return_value=FINGERPRINT_A,
        )

        self.prepare = self.mock_component(
            "prepare_trusted_queries",
            return_value=self.trusted_queries,
        )

        self.live_check = self.mock_component(
            "validate_live_warehouse"
        )

        self.journal_factory = self.mock_component(
            "ExecutionAuditJournal"
        )

        self.journal = (
            self.journal_factory.return_value
        )

        self.journal.path = (
            self.audit_directory / "test.jsonl"
        )

        self.executor = self.mock_component(
            "execute_validation_query",
            side_effect=self.simulate_query,
        )

        self.mock_component(
            "validate_null_partition_result"
        )

        self.mock_component(
            "validate_quality_result"
        )

        self.mock_component(
            "reconcile_batch"
        )

        self.mock_component(
            "reconcile_warehouse"
        )

        self.mock_component(
            "result_to_dict",
            return_value={"status": "PASS"},
        )

        self.audit_inspection = self.mock_component(
            "inspect_execution_state",
            return_value={
                "unresolved_queries": [],
                "completed_queries": list(
                    self.trusted_queries
                ),
                "reconciled_batches": 1,
            },
        )

    def mock_component(self, name, **kwargs):

        return self.stack.enter_context(
            patch(
                f"{MODULE}.{name}",
                **kwargs,
            )
        )

    def simulate_query(self, **kwargs):

        # Confirm that the real execution lock exists
        # whenever the simulated executor is called.

        self.assertTrue(
            self.lock_path.exists()
        )

        ownership = read_json(
            self.lock_path
        )

        fingerprint = ownership[
            "workload_fingerprint"
        ]

        claim_path = (
            self.lock_directory
            / f"claim_{fingerprint}.json"
        )

        self.assertTrue(
            claim_path.exists()
        )

        claim = read_json(claim_path)

        self.assertEqual(
            ownership["owner_token"],
            claim["owner_token"],
        )

        self.execution_order.append(
            kwargs["query_name"]
        )

        return MagicMock()

    def run_workload(self, authorize=True):

        return execute_historical_validation(
            client=self.client,
            report_path=self.report_path,
            authorize_execution=authorize,
            audit_directory=self.audit_directory,
            lock_directory=self.lock_directory,
        )

    def assert_no_queries(self):

        self.executor.assert_not_called()

        self.client.query.assert_not_called()

    def test_unauthorized_execution_creates_no_lock(self):

        with self.assertRaises(OrchestrationError):

            self.run_workload(authorize=False)

        self.preflight.assert_not_called()

        self.assertFalse(
            self.lock_directory.exists()
        )

        self.assert_no_queries()

    def test_preflight_failure_creates_no_lock(self):

        self.preflight.side_effect = RuntimeError(
            "Preflight rejected"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Preflight rejected",
        ):

            self.run_workload()

        self.assertFalse(
            self.lock_directory.exists()
        )

        self.assert_no_queries()

    def test_success_releases_execution_lock(self):

        result = self.run_workload()

        self.assertEqual(
            result.warehouse_result["status"],
            "PASS",
        )

        self.assertFalse(
            self.lock_path.exists()
        )

        self.assertEqual(
            self.execution_order,
            [
                "null_partition",
                "batch_1_quality",
                "batch_1_coverage",
            ],
        )

        self.client.query.assert_not_called()

    def test_success_preserves_workload_claim(self):

        self.run_workload()

        self.assertTrue(
            self.claim_path.exists()
        )

        claim = read_json(
            self.claim_path
        )

        self.assertEqual(
            claim["plan_fingerprint"],
            FINGERPRINT_A,
        )

        self.assertEqual(
            claim["status"],
            "CLAIMED",
        )

    def test_existing_execution_lock_blocks_workload(self):

        owner = HistoricalExecutionLock(
            plan_fingerprint=FINGERPRINT_B,
            directory=self.lock_directory,
        )

        owner.acquire()

        self.addCleanup(owner.release)

        original = self.lock_path.read_bytes()

        with self.assertRaises(ExecutionLockError):

            self.run_workload()

        self.assertEqual(
            self.lock_path.read_bytes(),
            original,
        )

        self.assertFalse(
            self.claim_path.exists()
        )

        self.journal_factory.assert_not_called()

        self.assert_no_queries()

    def test_duplicate_workload_rejected(self):

        self.run_workload()

        self.preflight.return_value = (
            self.report,
            FINGERPRINT_B,
            self.batches,
        )

        original_claim = (
            self.claim_path.read_bytes()
        )

        self.executor.reset_mock()

        self.journal_factory.reset_mock()

        with self.assertRaises(DuplicateWorkloadError):

            self.run_workload()

        self.assertEqual(
            self.claim_path.read_bytes(),
            original_claim,
        )

        self.assertFalse(
            self.lock_path.exists()
        )

        self.journal_factory.assert_not_called()

        self.assert_no_queries()

    def test_different_workload_allowed_after_success(self):

        self.run_workload()

        self.preflight.return_value = (
            self.report,
            FINGERPRINT_B,
            self.batches,
        )

        self.identity.return_value = FINGERPRINT_B

        result = self.run_workload()

        self.assertEqual(
            result.plan_fingerprint,
            FINGERPRINT_B,
        )

        second_claim = (
            self.lock_directory
            / f"claim_{FINGERPRINT_B}.json"
        )

        self.assertTrue(
            self.claim_path.exists()
        )

        self.assertTrue(
            second_claim.exists()
        )

        self.assertFalse(
            self.lock_path.exists()
        )

        self.assertEqual(
            self.executor.call_count,
            6,
        )

    def test_timeout_preserves_lock_and_claim(self):

        self.executor.side_effect = TimeoutError(
            "Simulated BigQuery timeout"
        )

        with self.assertRaises(TimeoutError):

            self.run_workload()

        self.assertTrue(
            self.lock_path.exists()
        )

        self.assertTrue(
            self.claim_path.exists()
        )

        self.executor.assert_called_once()

        self.executor.reset_mock()

        with self.assertRaises(ExecutionLockError):

            self.run_workload()

        self.assert_no_queries()

    def test_keyboard_interrupt_preserves_lock(self):

        self.executor.side_effect = KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):

            self.run_workload()

        self.assertTrue(
            self.lock_path.exists()
        )

        self.assertTrue(
            self.claim_path.exists()
        )

        self.executor.assert_called_once()

    def test_metadata_failure_preserves_lock(self):

        self.live_check.side_effect = RuntimeError(
            "Warehouse metadata changed"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Warehouse metadata changed",
        ):

            self.run_workload()

        self.assertTrue(
            self.lock_path.exists()
        )

        self.assertTrue(
            self.claim_path.exists()
        )

        self.journal_factory.assert_not_called()

        self.assert_no_queries()

    def test_journal_creation_failure_preserves_lock(self):

        self.journal_factory.side_effect = OSError(
            "Audit storage unavailable"
        )

        with self.assertRaises(OSError):

            self.run_workload()

        self.assertTrue(
            self.lock_path.exists()
        )

        self.assertTrue(
            self.claim_path.exists()
        )

        self.assert_no_queries()

    def test_ownership_loss_before_first_query(self):

        def corrupt_ownership(*args, **kwargs):

            self.lock_path.write_text(
                "{}",
                encoding="utf-8",
            )

        self.live_check.side_effect = (
            corrupt_ownership
        )

        with self.assertRaises(ExecutionLockError):

            self.run_workload()

        self.assert_no_queries()

        self.assertTrue(
            self.claim_path.exists()
        )

    def test_ownership_loss_stops_further_queries(self):

        def interrupt_ownership(**kwargs):

            result = self.simulate_query(
                **kwargs
            )

            self.lock_path.write_text(
                "{}",
                encoding="utf-8",
            )

            return result

        self.executor.side_effect = (
            interrupt_ownership
        )

        with self.assertRaises(ExecutionLockError):

            self.run_workload()

        self.executor.assert_called_once()

        self.assertEqual(
            self.execution_order,
            ["null_partition"],
        )

        self.assertTrue(
            self.claim_path.exists()
        )

    def test_ownership_loss_prevents_success(self):

        def corrupt_before_completion(*args, **kwargs):

            self.lock_path.write_text(
                "{}",
                encoding="utf-8",
            )

            return {
                "unresolved_queries": [],
                "completed_queries": list(
                    self.trusted_queries
                ),
                "reconciled_batches": 1,
            }

        self.audit_inspection.side_effect = (
            corrupt_before_completion
        )

        with self.assertRaises(ExecutionLockError):

            self.run_workload()

        self.assertEqual(
            self.executor.call_count,
            3,
        )

        events = [
            call.args[0]["event"]
            for call in
            self.journal.record_event.call_args_list
        ]

        self.assertNotIn(
            "EXECUTION_COMPLETED",
            events,
        )

        self.assertIn(
            "EXECUTION_FAILED",
            events,
        )

        self.assertTrue(
            self.lock_path.exists()
        )


if __name__ == "__main__":

    unittest.main()
