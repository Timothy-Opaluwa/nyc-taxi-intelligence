
"""Runtime billing protection for historical dbt validation."""

from __future__ import annotations

from dataclasses import dataclass

from scripts.dbt_validation_estimator import (
    GIB,
    DEFAULT_TOTAL_BUDGET,
    QueryEstimate,
    calculate_budgeted_bytes,
)


def require_nonnegative_integer(
    value: int,
    field_name: str,
) -> None:
    """Reject invalid byte counts."""

    if type(value) is not int or value < 0:

        raise ValueError(
            f"Invalid byte count: {field_name}"
        )


@dataclass(frozen=True)
class QueryReservation:
    """Processing allowance reserved for one query."""

    query_name: str
    estimated_processed_bytes: int
    reserved_bytes: int


class RuntimeBudget:
    """Track actual billed bytes and outstanding reservations."""

    def __init__(
        self,
        total_budget: int = DEFAULT_TOTAL_BUDGET,
        individual_budget: int = GIB,
    ):

        require_nonnegative_integer(
            total_budget,
            "total_budget",
        )

        require_nonnegative_integer(
            individual_budget,
            "individual_budget",
        )

        if total_budget == 0:

            raise ValueError(
                "Total budget must be positive"
            )

        if individual_budget == 0:

            raise ValueError(
                "Individual budget must be positive"
            )

        if total_budget > DEFAULT_TOTAL_BUDGET:

            raise ValueError(
                "Total budget exceeds permitted allowance"
            )

        if individual_budget > GIB:

            raise ValueError(
                "Individual budget exceeds permitted allowance"
            )

        self._total_budget = total_budget

        self._individual_budget = individual_budget

        self._actual_billed_bytes = 0

        self._uncertain_bytes = 0

        self._completed_queries = set()

        self._uncertain_queries = set()

        self._active_reservation = None

        self._blocked = False

    @property
    def total_budget(self) -> int:

        return self._total_budget

    @property
    def individual_budget(self) -> int:

        return self._individual_budget

    @property
    def actual_billed_bytes(self) -> int:

        return self._actual_billed_bytes

    @property
    def uncertain_bytes(self) -> int:

        return self._uncertain_bytes

    @property
    def reserved_bytes(self) -> int:

        if self._active_reservation is None:

            return 0

        return self._active_reservation.reserved_bytes

    @property
    def remaining_bytes(self) -> int:

        return (
            self._total_budget
            - self._actual_billed_bytes
            - self._uncertain_bytes
            - self.reserved_bytes
        )

    @property
    def completed_query_count(self) -> int:

        return len(self._completed_queries)

    @property
    def blocked(self) -> bool:

        return self._blocked

    def reserve(
        self,
        estimate: QueryEstimate,
    ) -> QueryReservation:
        """Reserve an allowance before submitting a query."""

        if self._blocked:

            raise RuntimeError(
                "Runtime budget is blocked"
            )

        if self._active_reservation is not None:

            raise RuntimeError(
                "Another query reservation is active"
            )

        query_name = estimate.query_name

        if (
            not isinstance(query_name, str)
            or not query_name.strip()
        ):

            raise ValueError(
                "Query name must not be empty"
            )

        if query_name in self._completed_queries:

            raise RuntimeError(
                f"Query already completed: {query_name}"
            )

        if query_name in self._uncertain_queries:

            raise RuntimeError(
                f"Query outcome is uncertain: {query_name}"
            )

        require_nonnegative_integer(
            estimate.processed_bytes,
            "processed_bytes",
        )

        require_nonnegative_integer(
            estimate.budgeted_bytes,
            "budgeted_bytes",
        )

        expected_budget = calculate_budgeted_bytes(
            estimate.processed_bytes
        )

        if estimate.budgeted_bytes != expected_budget:

            raise RuntimeError(
                "Invalid query budget calculation"
            )

        if expected_budget > self._individual_budget:

            raise RuntimeError(
                f"Individual query allowance exceeded: "
                f"{query_name}"
            )

        if expected_budget > self.remaining_bytes:

            raise RuntimeError(
                f"Cumulative execution allowance exceeded: "
                f"{query_name}"
            )

        reservation = QueryReservation(
            query_name=query_name,
            estimated_processed_bytes=(
                estimate.processed_bytes
            ),
            reserved_bytes=expected_budget,
        )

        self._active_reservation = reservation

        return reservation

    def _require_active(
        self,
        query_name: str,
    ) -> QueryReservation:

        reservation = self._active_reservation

        if reservation is None:

            raise RuntimeError(
                "No active query reservation"
            )

        if reservation.query_name != query_name:

            raise RuntimeError(
                "Active query identity mismatch"
            )

        return reservation

    def settle(
        self,
        query_name: str,
        actual_billed_bytes: int,
    ) -> None:
        """Record the confirmed billed bytes."""

        reservation = self._require_active(
            query_name
        )

        require_nonnegative_integer(
            actual_billed_bytes,
            "actual_billed_bytes",
        )

        self._actual_billed_bytes += (
            actual_billed_bytes
        )

        self._completed_queries.add(
            query_name
        )

        self._active_reservation = None

        if (
            actual_billed_bytes
            > reservation.reserved_bytes
        ):

            self._blocked = True

            raise RuntimeError(
                "Actual billed bytes exceeded reservation"
            )

        if (
            self._actual_billed_bytes
            > self._total_budget
        ):

            self._blocked = True

            raise RuntimeError(
                "Actual cumulative budget exceeded"
            )

    def mark_uncertain(
        self,
        query_name: str,
    ) -> None:
        """Block execution when billing cannot be confirmed."""

        reservation = self._require_active(
            query_name
        )

        self._uncertain_bytes += (
            reservation.reserved_bytes
        )

        self._uncertain_queries.add(
            query_name
        )

        self._active_reservation = None

        self._blocked = True

    def release_unsubmitted(
        self,
        query_name: str,
    ) -> None:
        """Release only a query known not to be submitted."""

        self._require_active(
            query_name
        )

        self._active_reservation = None

    def snapshot(self) -> dict:
        """Return the current budget accounting state."""

        return {
            "total_budget_bytes": self.total_budget,
            "individual_budget_bytes": (
                self.individual_budget
            ),
            "actual_billed_bytes": (
                self.actual_billed_bytes
            ),
            "uncertain_bytes": self.uncertain_bytes,
            "reserved_bytes": self.reserved_bytes,
            "remaining_bytes": self.remaining_bytes,
            "completed_queries": (
                self.completed_query_count
            ),
            "uncertain_queries": sorted(
                self._uncertain_queries
            ),
            "active_query": (
                self._active_reservation.query_name
                if self._active_reservation
                else None
            ),
            "blocked": self.blocked,
        }
