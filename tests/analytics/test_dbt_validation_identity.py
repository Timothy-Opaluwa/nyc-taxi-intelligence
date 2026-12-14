
"""Automated tests for stable historical workload identity."""

from __future__ import annotations

import hashlib
import json
import re
import unittest

from copy import deepcopy

from scripts.dbt_validation_identity import (
    IDENTITY_VERSION,
    WorkloadIdentityError,
    require_text,
    require_integer,
    build_workload_identity,
    canonical_identity_json,
    calculate_workload_fingerprint,
)


def make_report() -> dict:
    """Create a synthetic historical validation report."""

    return {
        "report_version": "1.0.0",
        "run_id": "a" * 32,
        "created_at": "2026-12-11T12:00:00+00:00",
        "status": "ESTIMATED",
        "mode": "DRY_RUN",
        "full_workload": True,
        "project_id": "test-project",
        "location": "us-central1",
        "warehouse_dataset": "test_warehouse",
        "warehouse_table": "silver_yellow_trips",
        "warehouse_rows": 250,
        "expected_null_partition_rows": 0,
        "total_processed_bytes": 100000,
        "total_budgeted_bytes": 52428800,
        "individual_budget_bytes": 1073741824,
        "cumulative_budget_bytes": 26843545600,
        "remaining_budget_bytes": 26791116800,
        "batches": [
            {
                "batch_id": 1,
                "start_date": "2024-01-01",
                "end_date": "2024-01-03",
                "partition_count": 2,
                "expected_rows": 100,
                "logical_bytes": 10000,
                "quality_processed_bytes": 20000,
                "coverage_processed_bytes": 5000,
                "total_budgeted_bytes": 20971520,
            },
            {
                "batch_id": 2,
                "start_date": "2024-01-03",
                "end_date": "2024-01-06",
                "partition_count": 3,
                "expected_rows": 150,
                "logical_bytes": 15000,
                "quality_processed_bytes": 60000,
                "coverage_processed_bytes": 15000,
                "total_budgeted_bytes": 20971520,
            },
        ],
        "queries": [
            {
                "batch_id": 1,
                "query_type": "quality",
                "query_name": "batch_1_quality",
                "sql": "SELECT 0 AS failures",
                "processed_bytes": 20000,
                "budgeted_bytes": 10485760,
            },
            {
                "batch_id": 1,
                "query_type": "coverage",
                "query_name": "batch_1_coverage",
                "sql": "SELECT 100 AS total_records",
                "processed_bytes": 5000,
                "budgeted_bytes": 10485760,
            },
            {
                "batch_id": 2,
                "query_type": "quality",
                "query_name": "batch_2_quality",
                "sql": "SELECT 0 AS failures",
                "processed_bytes": 60000,
                "budgeted_bytes": 10485760,
            },
            {
                "batch_id": 2,
                "query_type": "coverage",
                "query_name": "batch_2_coverage",
                "sql": "SELECT 150 AS total_records",
                "processed_bytes": 15000,
                "budgeted_bytes": 10485760,
            },
            {
                "batch_id": None,
                "query_type": "null_partition",
                "query_name": "null_partition",
                "sql": "SELECT 0 AS null_pickup_date_records",
                "processed_bytes": 0,
                "budgeted_bytes": 10485760,
            },
        ],
    }


class IdentityTestCase(unittest.TestCase):

    def setUp(self):

        self.report = make_report()

        self.baseline = calculate_workload_fingerprint(
            self.report
        )

    def assert_identity_unchanged(self, modified):

        self.assertEqual(
            calculate_workload_fingerprint(modified),
            self.baseline,
        )

    def assert_identity_changed(self, modified):

        self.assertNotEqual(
            calculate_workload_fingerprint(modified),
            self.baseline,
        )


# CATEGORY 1: INPUT VALIDATION


class TestInputValidation(IdentityTestCase):

    def test_valid_text(self):

        self.assertEqual(
            require_text("warehouse", "name"),
            "warehouse",
        )

    def test_empty_text_rejected(self):

        with self.assertRaises(WorkloadIdentityError):

            require_text("", "name")

    def test_whitespace_text_rejected(self):

        with self.assertRaises(WorkloadIdentityError):

            require_text("   ", "name")

    def test_nonstring_text_rejected(self):

        for value in (None, 123, True, [], {}):

            with self.subTest(value=value):

                with self.assertRaises(
                    WorkloadIdentityError
                ):

                    require_text(value, "name")

    def test_valid_integer(self):

        self.assertEqual(
            require_integer(250, "rows"),
            250,
        )

    def test_zero_integer_allowed(self):

        self.assertEqual(
            require_integer(0, "rows"),
            0,
        )

    def test_negative_integer_rejected(self):

        with self.assertRaises(WorkloadIdentityError):

            require_integer(-1, "rows")

    def test_boolean_integer_rejected(self):

        for value in (True, False):

            with self.subTest(value=value):

                with self.assertRaises(
                    WorkloadIdentityError
                ):

                    require_integer(value, "rows")

    def test_noninteger_values_rejected(self):

        for value in (1.0, "100", None, [], {}):

            with self.subTest(value=value):

                with self.assertRaises(
                    WorkloadIdentityError
                ):

                    require_integer(value, "rows")

    def test_invalid_report_type_rejected(self):

        for value in (None, [], "report", 123):

            with self.subTest(value=value):

                with self.assertRaises(
                    WorkloadIdentityError
                ):

                    build_workload_identity(value)


# CATEGORY 2: STRUCTURE AND RECONCILIATION


class TestWorkloadStructure(IdentityTestCase):

    def test_valid_workload_structure(self):

        identity = build_workload_identity(
            self.report
        )

        self.assertEqual(
            identity["identity_version"],
            IDENTITY_VERSION,
        )

        self.assertEqual(identity["warehouse_rows"], 250)

        self.assertEqual(len(identity["batches"]), 2)

        self.assertEqual(len(identity["queries"]), 5)

    def test_partial_workload_rejected(self):

        self.report["full_workload"] = False

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_empty_batch_collection_rejected(self):

        self.report["batches"] = []

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_duplicate_batch_rejected(self):

        self.report["batches"].append(
            deepcopy(self.report["batches"][0])
        )

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_zero_batch_identifier_rejected(self):

        self.report["batches"][0]["batch_id"] = 0

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_duplicate_query_rejected(self):

        self.report["queries"].append(
            deepcopy(self.report["queries"][0])
        )

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_missing_query_rejected(self):

        self.report["queries"].pop()

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_invalid_query_type_rejected(self):

        self.report["queries"][0]["query_type"] = (
            "unknown"
        )

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_invalid_query_identity_rejected(self):

        self.report["queries"][0]["batch_id"] = 2

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)

    def test_warehouse_row_mismatch_rejected(self):

        self.report["warehouse_rows"] = 251

        with self.assertRaises(WorkloadIdentityError):

            build_workload_identity(self.report)


# CATEGORY 3: FINGERPRINT STABILITY


class TestFingerprintStability(IdentityTestCase):

    def test_repeated_calculation(self):

        self.assert_identity_unchanged(self.report)

    def test_run_identifier_change(self):

        self.report["run_id"] = "b" * 32

        self.assert_identity_unchanged(self.report)

    def test_timestamp_change(self):

        self.report["created_at"] = (
            "2026-12-12T12:00:00+00:00"
        )

        self.assert_identity_unchanged(self.report)

    def test_report_status_change(self):

        self.report["status"] = "REGENERATED"

        self.assert_identity_unchanged(self.report)

    def test_processing_estimate_change(self):

        self.report["total_processed_bytes"] += 1000

        self.report["queries"][0]["processed_bytes"] += 1000

        self.report["batches"][0]["quality_processed_bytes"] += 1000

        self.assert_identity_unchanged(self.report)

    def test_budget_change(self):

        self.report["cumulative_budget_bytes"] += 1000000

        self.report["remaining_budget_bytes"] += 1000000

        self.assert_identity_unchanged(self.report)

    def test_batch_order_change(self):

        self.report["batches"].reverse()

        self.assert_identity_unchanged(self.report)

    def test_query_order_change(self):

        self.report["queries"].reverse()

        self.assert_identity_unchanged(self.report)

    def test_outer_sql_whitespace_change(self):

        self.report["queries"][0]["sql"] = (
            "\n   "
            + self.report["queries"][0]["sql"]
            + "   \n"
        )

        self.assert_identity_unchanged(self.report)

    def test_original_report_not_modified(self):

        original = deepcopy(self.report)

        build_workload_identity(self.report)

        calculate_workload_fingerprint(self.report)

        self.assertEqual(self.report, original)


# CATEGORY 4: FINGERPRINT SENSITIVITY


class TestFingerprintSensitivity(IdentityTestCase):

    def test_project_change(self):

        self.report["project_id"] = "different-project"

        self.assert_identity_changed(self.report)

    def test_location_change(self):

        self.report["location"] = "europe-west3"

        self.assert_identity_changed(self.report)

    def test_dataset_change(self):

        self.report["warehouse_dataset"] = (
            "another_warehouse"
        )

        self.assert_identity_changed(self.report)

    def test_table_change(self):

        self.report["warehouse_table"] = (
            "another_table"
        )

        self.assert_identity_changed(self.report)

    def test_row_count_change(self):

        self.report["warehouse_rows"] += 1

        self.report["batches"][0]["expected_rows"] += 1

        self.assert_identity_changed(self.report)

    def test_null_partition_count_change(self):

        self.report["expected_null_partition_rows"] = 1

        self.report["warehouse_rows"] += 1

        self.assert_identity_changed(self.report)

    def test_logical_storage_change(self):

        self.report["batches"][0]["logical_bytes"] += 100

        self.assert_identity_changed(self.report)

    def test_batch_interval_change(self):

        self.report["batches"][0]["start_date"] = (
            "2023-12-31"
        )

        self.report["batches"][0]["partition_count"] = 3

        self.assert_identity_changed(self.report)

    def test_quality_sql_change(self):

        self.report["queries"][0]["sql"] = (
            "SELECT 1 AS failures"
        )

        self.assert_identity_changed(self.report)

    def test_coverage_sql_change(self):

        self.report["queries"][1]["sql"] = (
            "SELECT 101 AS total_records"
        )

        self.assert_identity_changed(self.report)


# CATEGORY 5: CANONICAL SERIALIZATION


class TestCanonicalSerialization(IdentityTestCase):

    def test_dictionary_order_independence(self):

        first = {"a": 1, "b": 2}

        second = {"b": 2, "a": 1}

        self.assertEqual(
            canonical_identity_json(first),
            canonical_identity_json(second),
        )

    def test_compact_json_representation(self):

        result = canonical_identity_json(
            {"b": 2, "a": 1}
        )

        self.assertEqual(
            result,
            '{"a":1,"b":2}',
        )

    def test_unicode_preserved(self):

        result = canonical_identity_json(
            {"city": "München"}
        )

        self.assertIn("München", result)

        self.assertEqual(
            json.loads(result)["city"],
            "München",
        )

    def test_nonfinite_values_rejected(self):

        for value in (
            float("nan"),
            float("inf"),
            float("-inf"),
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    canonical_identity_json(
                        {"value": value}
                    )

    def test_sha256_fingerprint_format_and_value(self):

        identity = build_workload_identity(
            self.report
        )

        serialized = canonical_identity_json(
            identity
        )

        expected = hashlib.sha256(
            serialized.encode("utf-8")
        ).hexdigest()

        actual = calculate_workload_fingerprint(
            self.report
        )

        self.assertEqual(actual, expected)

        self.assertEqual(len(actual), 64)

        self.assertIsNotNone(
            re.fullmatch(r"[0-9a-f]{64}", actual)
        )


if __name__ == "__main__":

    unittest.main()
