
"""Automated safety tests for historical validation reconciliation."""

from __future__ import annotations

import unittest

from dataclasses import replace
from datetime import date, datetime, timedelta

from scripts.validate_dbt_history import (
    ValidationBatch,
)

from scripts.dbt_validation_executor import (
    QueryExecutionResult,
    build_job_id,
)

from scripts.dbt_validation_estimator import (
    QueryEstimate,
    MIB,
    GIB,
)

from scripts.dbt_validation_runtime import (
    RuntimeBudget,
)

from scripts.dbt_validation_reconciliation import (
    ReconciliationError,
    validate_quality_result,
    validate_coverage_result,
    validate_null_partition_result,
    validate_billing_evidence,
    reconcile_batch,
    reconcile_warehouse,
    result_to_dict,
)


EXECUTION_ID = "a" * 32

TIMESTAMP = "2026-12-11T12:00:00+00:00"


def make_batch(
    batch_id=1,
    start_date=date(2024, 1, 1),
    end_date=date(2024, 1, 3),
    expected_rows=100,
):

    return ValidationBatch(
        batch_id=batch_id,
        start_date=start_date,
        end_date=end_date,
        partition_count=(
            end_date - start_date
        ).days,
        expected_rows=expected_rows,
        logical_bytes=expected_rows * 800,
    )


def make_evidence(query_name, result):

    return QueryExecutionResult(
        query_name=query_name,
        job_id=build_job_id(
            EXECUTION_ID,
            query_name,
        ),
        estimated_processed_bytes=10 * MIB,
        reserved_bytes=10 * MIB,
        actual_processed_bytes=10 * MIB,
        actual_billed_bytes=10 * MIB,
        started_at=TIMESTAMP,
        completed_at=TIMESTAMP,
        result=result,
    )


def make_quality(batch):

    return make_evidence(
        f"batch_{batch.batch_id}_quality",
        {
            "failures": 0,
            "should_warn": False,
            "should_error": False,
        },
    )


def make_coverage(batch):

    accepted = batch.expected_rows * 80 // 100

    return make_evidence(
        f"batch_{batch.batch_id}_coverage",
        {
            "total_records": batch.expected_rows,
            "days_covered": batch.partition_count,
            "first_date": batch.start_date,
            "last_date": (
                batch.end_date - timedelta(days=1)
            ),
            "accepted_records": accepted,
            "flagged_records": (
                batch.expected_rows - accepted
            ),
        },
    )


def make_null_evidence():

    return make_evidence(
        "null_partition",
        {"null_pickup_date_records": 0},
    )


def modify_result(evidence, **changes):

    result = dict(evidence.result)

    result.update(changes)

    return replace(
        evidence,
        result=result,
    )


class TestQualityReconciliation(unittest.TestCase):

    def setUp(self):

        self.batch = make_batch()

        self.evidence = make_quality(
            self.batch
        )

    def test_valid_quality_result(self):

        self.assertEqual(
            validate_quality_result(
                self.evidence,
                self.batch,
            ),
            0,
        )

    def test_wrong_query_identity(self):

        evidence = replace(
            self.evidence,
            query_name="batch_2_quality",
        )

        with self.assertRaises(ReconciliationError):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_quality_violations_rejected(self):

        evidence = modify_result(
            self.evidence,
            failures=5,
            should_warn=True,
            should_error=True,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "Quality validation failed",
        ):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_inconsistent_warning_flag(self):

        evidence = modify_result(
            self.evidence,
            should_warn=True,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "warning flag is inconsistent",
        ):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_inconsistent_error_flag(self):

        evidence = modify_result(
            self.evidence,
            should_error=True,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "error flag is inconsistent",
        ):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_missing_result_field(self):

        result = dict(self.evidence.result)

        del result["failures"]

        evidence = replace(
            self.evidence,
            result=result,
        )

        with self.assertRaises(ReconciliationError):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_unexpected_result_field(self):

        evidence = modify_result(
            self.evidence,
            unexpected_field=123,
        )

        with self.assertRaises(ReconciliationError):

            validate_quality_result(
                evidence,
                self.batch,
            )

    def test_invalid_failure_counts(self):

        for value in (-1, True, None, 1.5, "0"):

            with self.subTest(value=value):

                evidence = modify_result(
                    self.evidence,
                    failures=value,
                )

                with self.assertRaises(ValueError):

                    validate_quality_result(
                        evidence,
                        self.batch,
                    )

    def test_invalid_boolean_flags(self):

        for value in (0, 1, None, "False"):

            with self.subTest(value=value):

                evidence = modify_result(
                    self.evidence,
                    should_warn=value,
                )

                with self.assertRaises(ReconciliationError):

                    validate_quality_result(
                        evidence,
                        self.batch,
                    )

    def test_non_dictionary_result(self):

        evidence = replace(
            self.evidence,
            result=[],
        )

        with self.assertRaises(ReconciliationError):

            validate_quality_result(
                evidence,
                self.batch,
            )


class TestCoverageReconciliation(unittest.TestCase):

    def setUp(self):

        self.batch = make_batch()

        self.evidence = make_coverage(
            self.batch
        )

    def validate(self, **changes):

        return validate_coverage_result(
            modify_result(
                self.evidence,
                **changes,
            ),
            self.batch,
        )

    def test_valid_coverage(self):

        result = self.validate()

        self.assertEqual(
            result["total_records"],
            100,
        )

    def test_wrong_query_identity(self):

        evidence = replace(
            self.evidence,
            query_name="batch_2_coverage",
        )

        with self.assertRaises(ReconciliationError):

            validate_coverage_result(
                evidence,
                self.batch,
            )

    def test_zero_records_rejected(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Batch row count mismatch",
        ):

            self.validate(total_records=0)

    def test_missing_records_rejected(self):

        with self.assertRaises(ReconciliationError):

            self.validate(total_records=99)

    def test_excess_records_rejected(self):

        with self.assertRaises(ReconciliationError):

            self.validate(total_records=101)

    def test_missing_partition_coverage(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "partition coverage mismatch",
        ):

            self.validate(days_covered=1)

    def test_excess_partition_coverage(self):

        with self.assertRaises(ReconciliationError):

            self.validate(days_covered=3)

    def test_wrong_first_date(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "first date mismatch",
        ):

            self.validate(
                first_date=date(2023, 12, 31)
            )

    def test_wrong_last_date(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "last date mismatch",
        ):

            self.validate(
                last_date=date(2024, 1, 3)
            )

    def test_missing_first_date(self):

        with self.assertRaises(ReconciliationError):

            self.validate(first_date=None)

    def test_string_date_rejected(self):

        with self.assertRaises(ReconciliationError):

            self.validate(
                first_date="2024-01-01"
            )

    def test_datetime_rejected(self):

        with self.assertRaises(ReconciliationError):

            self.validate(
                first_date=datetime(2024, 1, 1)
            )

    def test_quality_status_under_count(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Quality status reconciliation failed",
        ):

            self.validate(
                accepted_records=79
            )

    def test_quality_status_over_count(self):

        with self.assertRaises(ReconciliationError):

            self.validate(
                flagged_records=21
            )

    def test_all_records_accepted(self):

        result = self.validate(
            accepted_records=100,
            flagged_records=0,
        )

        self.assertEqual(
            result["accepted_records"],
            100,
        )

    def test_all_records_flagged(self):

        result = self.validate(
            accepted_records=0,
            flagged_records=100,
        )

        self.assertEqual(
            result["flagged_records"],
            100,
        )

    def test_negative_counts_rejected(self):

        for field in (
            "total_records",
            "days_covered",
            "accepted_records",
            "flagged_records",
        ):

            with self.subTest(field=field):

                with self.assertRaises(ValueError):

                    self.validate(
                        **{field: -1}
                    )

    def test_boolean_counts_rejected(self):

        with self.assertRaises(ValueError):

            self.validate(
                total_records=True
            )

    def test_missing_coverage_field(self):

        result = dict(self.evidence.result)

        del result["days_covered"]

        evidence = replace(
            self.evidence,
            result=result,
        )

        with self.assertRaises(ReconciliationError):

            validate_coverage_result(
                evidence,
                self.batch,
            )

    def test_empty_planned_batch_rejected(self):

        batch = make_batch(
            expected_rows=0
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "must contain records",
        ):

            validate_coverage_result(
                make_coverage(batch),
                batch,
            )


class TestNullPartitionReconciliation(unittest.TestCase):

    def setUp(self):

        self.evidence = make_null_evidence()

    def test_valid_null_partition(self):

        self.assertEqual(
            validate_null_partition_result(
                self.evidence,
                0,
            ),
            0,
        )

    def test_wrong_query_identity(self):

        evidence = replace(
            self.evidence,
            query_name="batch_1_quality",
        )

        with self.assertRaises(ReconciliationError):

            validate_null_partition_result(
                evidence,
                0,
            )

    def test_unexpected_null_records(self):

        evidence = modify_result(
            self.evidence,
            null_pickup_date_records=5,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "row count mismatch",
        ):

            validate_null_partition_result(
                evidence,
                0,
            )

    def test_matching_nonzero_null_records_rejected(self):

        evidence = modify_result(
            self.evidence,
            null_pickup_date_records=5,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "Unexpected records with null pickup dates",
        ):

            validate_null_partition_result(
                evidence,
                5,
            )

    def test_invalid_null_counts(self):

        for value in (-1, True, None, "0"):

            with self.subTest(value=value):

                evidence = modify_result(
                    self.evidence,
                    null_pickup_date_records=value,
                )

                with self.assertRaises(ValueError):

                    validate_null_partition_result(
                        evidence,
                        0,
                    )

    def test_invalid_expected_null_count(self):

        with self.assertRaises(ValueError):

            validate_null_partition_result(
                self.evidence,
                -1,
            )

    def test_missing_null_result_field(self):

        evidence = replace(
            self.evidence,
            result={},
        )

        with self.assertRaises(ReconciliationError):

            validate_null_partition_result(
                evidence,
                0,
            )


class TestBillingEvidence(unittest.TestCase):

    def setUp(self):

        self.evidence = make_null_evidence()

    def test_valid_billing(self):

        self.assertEqual(
            validate_billing_evidence(
                self.evidence
            ),
            10 * MIB,
        )

    def test_zero_actual_billing(self):

        evidence = replace(
            self.evidence,
            actual_billed_bytes=0,
        )

        self.assertEqual(
            validate_billing_evidence(
                evidence
            ),
            0,
        )

    def test_missing_job_identifier(self):

        for value in ("", " ", None):

            with self.subTest(value=value):

                evidence = replace(
                    self.evidence,
                    job_id=value,
                )

                with self.assertRaises(ReconciliationError):

                    validate_billing_evidence(
                        evidence
                    )

    def test_negative_billing(self):

        evidence = replace(
            self.evidence,
            actual_billed_bytes=-1,
        )

        with self.assertRaises(ValueError):

            validate_billing_evidence(
                evidence
            )

    def test_missing_billing(self):

        evidence = replace(
            self.evidence,
            actual_billed_bytes=None,
        )

        with self.assertRaises(ValueError):

            validate_billing_evidence(
                evidence
            )

    def test_negative_reservation(self):

        evidence = replace(
            self.evidence,
            reserved_bytes=-1,
        )

        with self.assertRaises(ValueError):

            validate_billing_evidence(
                evidence
            )

    def test_billing_above_reservation(self):

        evidence = replace(
            self.evidence,
            actual_billed_bytes=11 * MIB,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "exceeded reserved allowance",
        ):

            validate_billing_evidence(
                evidence
            )


class TestBatchReconciliation(unittest.TestCase):

    def setUp(self):

        self.batch = make_batch()

        self.quality = make_quality(
            self.batch
        )

        self.coverage = make_coverage(
            self.batch
        )

    def test_successful_batch(self):

        result = reconcile_batch(
            self.batch,
            self.quality,
            self.coverage,
        )

        self.assertEqual(result.status, "PASS")

        self.assertEqual(
            result.validated_rows,
            100,
        )

        self.assertEqual(
            result.actual_billed_bytes,
            20 * MIB,
        )

    def test_false_pass_rejected(self):

        coverage = modify_result(
            self.coverage,
            total_records=0,
            days_covered=0,
            first_date=None,
            last_date=None,
            accepted_records=0,
            flagged_records=0,
        )

        with self.assertRaises(ReconciliationError):

            reconcile_batch(
                self.batch,
                self.quality,
                coverage,
            )

    def test_duplicate_job_identifiers(self):

        coverage = replace(
            self.coverage,
            job_id=self.quality.job_id,
        )

        with self.assertRaisesRegex(
            ReconciliationError,
            "Duplicate BigQuery job identifier",
        ):

            reconcile_batch(
                self.batch,
                self.quality,
                coverage,
            )

    def test_quality_failure_rejected(self):

        quality = modify_result(
            self.quality,
            failures=1,
            should_warn=True,
            should_error=True,
        )

        with self.assertRaises(ReconciliationError):

            reconcile_batch(
                self.batch,
                quality,
                self.coverage,
            )

    def test_invalid_billing_rejected(self):

        quality = replace(
            self.quality,
            actual_billed_bytes=11 * MIB,
        )

        with self.assertRaises(ReconciliationError):

            reconcile_batch(
                self.batch,
                quality,
                self.coverage,
            )

    def test_result_dictionary_conversion(self):

        result = reconcile_batch(
            self.batch,
            self.quality,
            self.coverage,
        )

        data = result_to_dict(result)

        self.assertEqual(
            data["status"],
            "PASS",
        )

        self.assertEqual(
            data["validated_rows"],
            100,
        )


class TestWarehouseReconciliation(unittest.TestCase):

    def setUp(self):

        self.batches = [
            make_batch(),
            make_batch(
                batch_id=2,
                start_date=date(2024, 1, 3),
                end_date=date(2024, 1, 6),
                expected_rows=150,
            ),
        ]

        self.budget = RuntimeBudget()

        self.completed = []

        for batch in self.batches:

            quality = make_quality(batch)

            coverage = make_coverage(batch)

            self.record_billing(quality)

            self.record_billing(coverage)

            self.completed.append(
                reconcile_batch(
                    batch,
                    quality,
                    coverage,
                )
            )

        self.null_evidence = make_null_evidence()

        self.record_billing(
            self.null_evidence
        )

        self.snapshot = self.budget.snapshot()

    def record_billing(self, evidence):

        self.budget.reserve(
            QueryEstimate(
                evidence.query_name,
                10 * MIB,
                10 * MIB,
            )
        )

        self.budget.settle(
            evidence.query_name,
            evidence.actual_billed_bytes,
        )

    def reconcile(self, **overrides):

        arguments = {
            "planned_batches": self.batches,
            "completed_batches": self.completed,
            "null_evidence": self.null_evidence,
            "expected_warehouse_rows": 250,
            "expected_null_rows": 0,
            "runtime_budget_snapshot": self.snapshot,
        }

        arguments.update(overrides)

        return reconcile_warehouse(
            **arguments
        )

    def modify_snapshot(self, **changes):

        snapshot = dict(self.snapshot)

        snapshot.update(changes)

        return snapshot

    def modify_completed(self, **changes):

        completed = list(self.completed)

        completed[0] = replace(
            completed[0],
            **changes,
        )

        return completed

    def test_successful_warehouse_reconciliation(self):

        result = self.reconcile()

        self.assertEqual(result.status, "PASS")
        self.assertEqual(result.validated_rows, 250)
        self.assertEqual(result.completed_batches, 2)
        self.assertEqual(result.days_covered, 5)
        self.assertEqual(result.accepted_records, 200)
        self.assertEqual(result.flagged_records, 50)
        self.assertEqual(result.quality_failures, 0)
        self.assertEqual(result.null_pickup_date_records, 0)
        self.assertEqual(result.completed_queries, 5)

        self.assertEqual(
            result.actual_billed_bytes,
            50 * MIB,
        )

    def test_no_planned_batches(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                planned_batches=[]
            )

    def test_duplicate_planned_batch(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Duplicate planned batch",
        ):

            self.reconcile(
                planned_batches=[
                    self.batches[0],
                    self.batches[0],
                ]
            )

    def test_duplicate_completed_batch(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Duplicate completed batch",
        ):

            self.reconcile(
                completed_batches=[
                    self.completed[0],
                    self.completed[0],
                ]
            )

    def test_missing_completed_batch(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Incomplete historical batch coverage",
        ):

            self.reconcile(
                completed_batches=self.completed[:1]
            )

    def test_unexpected_completed_batch(self):

        completed = self.modify_completed(
            batch_id=99
        )

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=completed
            )

    def test_wrong_expected_warehouse_count(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Planned warehouse row count mismatch",
        ):

            self.reconcile(
                expected_warehouse_rows=251
            )

    def test_failed_batch_status(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    status="FAIL"
                )
            )

    def test_wrong_completed_start_date(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    start_date=date(2023, 12, 31)
                )
            )

    def test_wrong_completed_end_date(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    end_date=date(2024, 1, 4)
                )
            )

    def test_wrong_completed_row_count(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    validated_rows=99
                )
            )

    def test_wrong_completed_expected_rows(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    expected_rows=99
                )
            )

    def test_wrong_completed_partition_coverage(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    days_covered=1
                )
            )

    def test_completed_quality_violations(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    quality_failures=1
                )
            )

    def test_completed_status_count_mismatch(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    accepted_records=79
                )
            )

    def test_negative_completed_count(self):

        with self.assertRaises(ValueError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    flagged_records=-1
                )
            )

    def test_duplicate_job_across_batches(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Duplicate BigQuery job identifier",
        ):

            self.reconcile(
                completed_batches=self.modify_completed(
                    quality_job_id=(
                        self.completed[1].quality_job_id
                    )
                )
            )

    def test_duplicate_null_partition_job(self):

        evidence = replace(
            self.null_evidence,
            job_id=self.completed[0].quality_job_id,
        )

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                null_evidence=evidence
            )

    def test_missing_completed_job_identifier(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                completed_batches=self.modify_completed(
                    coverage_job_id=""
                )
            )

    def test_blocked_runtime_budget(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Runtime budget is blocked",
        ):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    blocked=True
                )
            )

    def test_unsettled_reservation(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    reserved_bytes=MIB
                )
            )

    def test_uncertain_billing(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    uncertain_bytes=MIB
                )
            )

    def test_active_query_remains(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    active_query="batch_3_quality"
                )
            )

    def test_uncertain_query_identities_remain(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    uncertain_queries=[
                        "batch_3_quality"
                    ]
                )
            )

    def test_wrong_completed_query_count(self):

        with self.assertRaises(ReconciliationError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    completed_queries=4
                )
            )

    def test_actual_billing_mismatch(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Final billing reconciliation failed",
        ):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    actual_billed_bytes=49 * MIB
                )
            )

    def test_remaining_budget_mismatch(self):

        with self.assertRaisesRegex(
            ReconciliationError,
            "Final budget accounting mismatch",
        ):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    remaining_bytes=25 * GIB
                )
            )

    def test_invalid_budget_count(self):

        with self.assertRaises(ValueError):

            self.reconcile(
                runtime_budget_snapshot=self.modify_snapshot(
                    completed_queries=True
                )
            )

    def test_negative_warehouse_count(self):

        with self.assertRaises(ValueError):

            self.reconcile(
                expected_warehouse_rows=-1
            )

    def test_warehouse_dictionary_conversion(self):

        result = result_to_dict(
            self.reconcile()
        )

        self.assertEqual(
            result["status"],
            "PASS",
        )

        self.assertEqual(
            result["validated_rows"],
            250,
        )


if __name__ == "__main__":

    unittest.main()
