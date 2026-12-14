
"""Automated safety tests for runtime billing protection."""

from __future__ import annotations

import unittest

from scripts.dbt_validation_runtime import (
    RuntimeBudget,
    QueryReservation,
    require_nonnegative_integer,
)

from scripts.dbt_validation_estimator import (
    GIB,
    MIB,
    DEFAULT_TOTAL_BUDGET,
    QueryEstimate,
    calculate_budgeted_bytes,
)


def make_estimate(
    query_name="test_query",
    processed_bytes=20 * MIB,
):
    """Create a valid synthetic query estimate."""

    return QueryEstimate(
        query_name=query_name,
        processed_bytes=processed_bytes,
        budgeted_bytes=calculate_budgeted_bytes(
            processed_bytes
        ),
    )


class TestByteValidation(unittest.TestCase):

    def test_zero_accepted(self):

        require_nonnegative_integer(0, "bytes")

    def test_positive_integer_accepted(self):

        require_nonnegative_integer(100, "bytes")

    def test_negative_integer_rejected(self):

        with self.assertRaises(ValueError):

            require_nonnegative_integer(-1, "bytes")

    def test_boolean_rejected(self):

        with self.assertRaises(ValueError):

            require_nonnegative_integer(True, "bytes")

    def test_float_rejected(self):

        with self.assertRaises(ValueError):

            require_nonnegative_integer(10.5, "bytes")

    def test_string_rejected(self):

        with self.assertRaises(ValueError):

            require_nonnegative_integer("100", "bytes")

    def test_none_rejected(self):

        with self.assertRaises(ValueError):

            require_nonnegative_integer(None, "bytes")


class TestBudgetInitialization(unittest.TestCase):

    def test_default_budget(self):

        budget = RuntimeBudget()

        self.assertEqual(
            budget.total_budget,
            DEFAULT_TOTAL_BUDGET,
        )

        self.assertEqual(
            budget.individual_budget,
            GIB,
        )

        self.assertEqual(
            budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET,
        )

        self.assertFalse(budget.blocked)

    def test_custom_lower_budget(self):

        budget = RuntimeBudget(
            total_budget=2 * GIB,
            individual_budget=100 * MIB,
        )

        self.assertEqual(
            budget.total_budget,
            2 * GIB,
        )

        self.assertEqual(
            budget.individual_budget,
            100 * MIB,
        )

    def test_zero_total_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(total_budget=0)

    def test_zero_individual_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(individual_budget=0)

    def test_negative_total_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(total_budget=-1)

    def test_negative_individual_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(individual_budget=-1)

    def test_excessive_total_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(
                total_budget=26 * GIB
            )

    def test_excessive_individual_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(
                individual_budget=2 * GIB
            )

    def test_boolean_budget_rejected(self):

        with self.assertRaises(ValueError):

            RuntimeBudget(total_budget=True)


class TestBudgetReservation(unittest.TestCase):

    def setUp(self):

        self.budget = RuntimeBudget()

    def test_valid_reservation(self):

        reservation = self.budget.reserve(
            make_estimate()
        )

        self.assertIsInstance(
            reservation,
            QueryReservation,
        )

        self.assertEqual(
            reservation.query_name,
            "test_query",
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            20 * MIB,
        )

    def test_reservation_reduces_remaining_budget(self):

        self.budget.reserve(
            make_estimate()
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET - 20 * MIB,
        )

    def test_second_active_reservation_rejected(self):

        self.budget.reserve(
            make_estimate("first")
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Another query reservation is active",
        ):

            self.budget.reserve(
                make_estimate("second")
            )

    def test_empty_query_name_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.reserve(
                make_estimate("")
            )

    def test_whitespace_query_name_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.reserve(
                make_estimate("   ")
            )

    def test_invalid_query_name_type_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.reserve(
                make_estimate(123)
            )

    def test_negative_processed_bytes_rejected(self):

        estimate = QueryEstimate(
            "test_query",
            -1,
            10 * MIB,
        )

        with self.assertRaises(ValueError):

            self.budget.reserve(estimate)

    def test_negative_budgeted_bytes_rejected(self):

        estimate = QueryEstimate(
            "test_query",
            20 * MIB,
            -1,
        )

        with self.assertRaises(ValueError):

            self.budget.reserve(estimate)

    def test_incorrect_budget_calculation_rejected(self):

        estimate = QueryEstimate(
            "test_query",
            20 * MIB,
            10 * MIB,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Invalid query budget calculation",
        ):

            self.budget.reserve(estimate)

    def test_zero_estimate_reserves_minimum(self):

        self.budget.reserve(
            make_estimate(
                processed_bytes=0
            )
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            10 * MIB,
        )

    def test_individual_limit_boundary_accepted(self):

        self.budget.reserve(
            make_estimate(
                processed_bytes=GIB
            )
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            GIB,
        )

    def test_individual_limit_exceeded(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Individual query allowance exceeded",
        ):

            self.budget.reserve(
                make_estimate(
                    processed_bytes=GIB + 1
                )
            )

    def test_exact_cumulative_boundary_accepted(self):

        budget = RuntimeBudget(
            total_budget=20 * MIB
        )

        budget.reserve(
            make_estimate()
        )

        self.assertEqual(
            budget.remaining_bytes,
            0,
        )

    def test_cumulative_limit_exceeded(self):

        budget = RuntimeBudget(
            total_budget=19 * MIB
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Cumulative execution allowance exceeded",
        ):

            budget.reserve(
                make_estimate()
            )

    def test_failed_reservation_preserves_state(self):

        original = self.budget.snapshot()

        with self.assertRaises(RuntimeError):

            self.budget.reserve(
                make_estimate(
                    processed_bytes=2 * GIB
                )
            )

        self.assertEqual(
            self.budget.snapshot(),
            original,
        )


class TestBudgetSettlement(unittest.TestCase):

    def setUp(self):

        self.budget = RuntimeBudget()

        self.budget.reserve(
            make_estimate()
        )

    def test_successful_settlement(self):

        self.budget.settle(
            "test_query",
            15 * MIB,
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            15 * MIB,
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            1,
        )

    def test_unused_allowance_released(self):

        self.budget.settle(
            "test_query",
            12 * MIB,
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET - 12 * MIB,
        )

    def test_zero_billed_bytes_accepted(self):

        self.budget.settle(
            "test_query",
            0,
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET,
        )

    def test_exact_reservation_settlement(self):

        self.budget.settle(
            "test_query",
            20 * MIB,
        )

        self.assertFalse(
            self.budget.blocked
        )

    def test_excessive_actual_billing_blocks_execution(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Actual billed bytes exceeded reservation",
        ):

            self.budget.settle(
                "test_query",
                21 * MIB,
            )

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

    def test_negative_actual_billing_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.settle(
                "test_query",
                -1,
            )

        self.assertEqual(
            self.budget.reserved_bytes,
            20 * MIB,
        )

    def test_unknown_actual_billing_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.settle(
                "test_query",
                None,
            )

        self.assertEqual(
            self.budget.reserved_bytes,
            20 * MIB,
        )

    def test_boolean_actual_billing_rejected(self):

        with self.assertRaises(ValueError):

            self.budget.settle(
                "test_query",
                True,
            )

    def test_wrong_query_identity_rejected(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Active query identity mismatch",
        ):

            self.budget.settle(
                "wrong_query",
                15 * MIB,
            )

    def test_duplicate_settlement_rejected(self):

        self.budget.settle(
            "test_query",
            15 * MIB,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "No active query reservation",
        ):

            self.budget.settle(
                "test_query",
                15 * MIB,
            )

    def test_completed_query_cannot_be_reserved_again(self):

        self.budget.settle(
            "test_query",
            15 * MIB,
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Query already completed",
        ):

            self.budget.reserve(
                make_estimate()
            )

    def test_multiple_sequential_settlements(self):

        self.budget.settle(
            "test_query",
            15 * MIB,
        )

        self.budget.reserve(
            make_estimate("second_query")
        )

        self.budget.settle(
            "second_query",
            18 * MIB,
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            33 * MIB,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            2,
        )

    def test_cumulative_budget_exhaustion(self):

        budget = RuntimeBudget(
            total_budget=30 * MIB
        )

        budget.reserve(
            make_estimate("first")
        )

        budget.settle(
            "first",
            20 * MIB,
        )

        budget.reserve(
            make_estimate(
                "second",
                10 * MIB,
            )
        )

        budget.settle(
            "second",
            10 * MIB,
        )

        self.assertEqual(
            budget.remaining_bytes,
            0,
        )

        with self.assertRaises(RuntimeError):

            budget.reserve(
                make_estimate("third")
            )


class TestUncertainBilling(unittest.TestCase):

    def setUp(self):

        self.budget = RuntimeBudget()

        self.budget.reserve(
            make_estimate()
        )

    def test_uncertain_outcome_blocks_execution(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        self.assertTrue(
            self.budget.blocked
        )

    def test_uncertain_allowance_retained(self):

        self.budget.mark_uncertain(
            "test_query"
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
            self.budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET - 20 * MIB,
        )

    def test_new_query_rejected_after_uncertainty(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        with self.assertRaisesRegex(
            RuntimeError,
            "Runtime budget is blocked",
        ):

            self.budget.reserve(
                make_estimate("another_query")
            )

    def test_uncertain_query_cannot_be_resubmitted(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        with self.assertRaises(RuntimeError):

            self.budget.reserve(
                make_estimate()
            )

    def test_wrong_uncertain_identity_rejected(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Active query identity mismatch",
        ):

            self.budget.mark_uncertain(
                "wrong_query"
            )

    def test_uncertain_query_not_counted_as_completed(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        self.assertEqual(
            self.budget.completed_query_count,
            0,
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            0,
        )

    def test_uncertain_query_recorded_in_snapshot(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        snapshot = self.budget.snapshot()

        self.assertEqual(
            snapshot["uncertain_queries"],
            ["test_query"],
        )

        self.assertTrue(
            snapshot["blocked"]
        )


class TestReservationRelease(unittest.TestCase):

    def setUp(self):

        self.budget = RuntimeBudget()

        self.budget.reserve(
            make_estimate()
        )

    def test_unsubmitted_reservation_released(self):

        self.budget.release_unsubmitted(
            "test_query"
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            0,
        )

        self.assertEqual(
            self.budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET,
        )

    def test_released_query_can_be_reserved_again(self):

        self.budget.release_unsubmitted(
            "test_query"
        )

        self.budget.reserve(
            make_estimate()
        )

        self.assertEqual(
            self.budget.reserved_bytes,
            20 * MIB,
        )

    def test_wrong_release_identity_rejected(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Active query identity mismatch",
        ):

            self.budget.release_unsubmitted(
                "wrong_query"
            )

    def test_duplicate_release_rejected(self):

        self.budget.release_unsubmitted(
            "test_query"
        )

        with self.assertRaises(RuntimeError):

            self.budget.release_unsubmitted(
                "test_query"
            )

    def test_release_does_not_record_billing(self):

        self.budget.release_unsubmitted(
            "test_query"
        )

        self.assertEqual(
            self.budget.actual_billed_bytes,
            0,
        )

        self.assertEqual(
            self.budget.completed_query_count,
            0,
        )

    def test_uncertain_reservation_cannot_be_released(self):

        self.budget.mark_uncertain(
            "test_query"
        )

        with self.assertRaises(RuntimeError):

            self.budget.release_unsubmitted(
                "test_query"
            )

        self.assertTrue(
            self.budget.blocked
        )


class TestBudgetSnapshot(unittest.TestCase):

    def test_initial_snapshot(self):

        budget = RuntimeBudget()

        snapshot = budget.snapshot()

        self.assertEqual(
            snapshot["actual_billed_bytes"],
            0,
        )

        self.assertEqual(
            snapshot["remaining_bytes"],
            DEFAULT_TOTAL_BUDGET,
        )

        self.assertIsNone(
            snapshot["active_query"]
        )

        self.assertFalse(
            snapshot["blocked"]
        )

    def test_active_reservation_snapshot(self):

        budget = RuntimeBudget()

        budget.reserve(
            make_estimate()
        )

        snapshot = budget.snapshot()

        self.assertEqual(
            snapshot["active_query"],
            "test_query",
        )

        self.assertEqual(
            snapshot["reserved_bytes"],
            20 * MIB,
        )

    def test_settled_snapshot(self):

        budget = RuntimeBudget()

        budget.reserve(
            make_estimate()
        )

        budget.settle(
            "test_query",
            15 * MIB,
        )

        snapshot = budget.snapshot()

        self.assertEqual(
            snapshot["actual_billed_bytes"],
            15 * MIB,
        )

        self.assertEqual(
            snapshot["completed_queries"],
            1,
        )

        self.assertIsNone(
            snapshot["active_query"]
        )

    def test_snapshot_is_independent(self):

        budget = RuntimeBudget()

        snapshot = budget.snapshot()

        snapshot["remaining_bytes"] = 0

        self.assertEqual(
            budget.remaining_bytes,
            DEFAULT_TOTAL_BUDGET,
        )

    def test_accounting_reconciliation(self):

        budget = RuntimeBudget()

        budget.reserve(
            make_estimate("first")
        )

        budget.settle(
            "first",
            15 * MIB,
        )

        budget.reserve(
            make_estimate("second")
        )

        budget.mark_uncertain(
            "second"
        )

        snapshot = budget.snapshot()

        accounted_bytes = (
            snapshot["actual_billed_bytes"]
            + snapshot["uncertain_bytes"]
            + snapshot["reserved_bytes"]
            + snapshot["remaining_bytes"]
        )

        self.assertEqual(
            accounted_bytes,
            snapshot["total_budget_bytes"],
        )


if __name__ == "__main__":

    unittest.main()
