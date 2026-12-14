
"""Automated safety tests for the persistent validation audit journal."""

from __future__ import annotations

import json
import unittest

from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.dbt_validation_audit import (
    AuditError,
    ExecutionAuditJournal,
    AUDIT_VERSION,
    GENESIS_HASH,
    validate_identifier,
    canonical_json,
    calculate_event_hash,
    read_audit_journal,
    inspect_execution_state,
)


EXECUTION_ID = "a" * 32

PLAN_FINGERPRINT = "b" * 64

QUERY_NAME = "batch_1_quality"

MIB = 1024**2


class AuditTestCase(unittest.TestCase):

    def setUp(self):

        self.temporary_directory = TemporaryDirectory()

        self.addCleanup(
            self.temporary_directory.cleanup
        )

        self.directory = Path(
            self.temporary_directory.name
        )

        self.journal = ExecutionAuditJournal(
            execution_id=EXECUTION_ID,
            plan_fingerprint=PLAN_FINGERPRINT,
            directory=self.directory,
        )

    def submit(self, query_name=QUERY_NAME):

        return self.journal.record_event(
            {
                "event": "SUBMISSION_INTENT",
                "query_name": query_name,
                "reserved_bytes": 10 * MIB,
            }
        )

    def complete(self, query_name=QUERY_NAME):

        return self.journal.record_event(
            {
                "event": "QUERY_COMPLETED",
                "query_name": query_name,
                "actual_billed_bytes": 10 * MIB,
                "result": {
                    "failures": 0,
                    "should_warn": False,
                    "should_error": False,
                },
            }
        )

    def fail(self, query_name=QUERY_NAME):

        return self.journal.record_event(
            {
                "event": "QUERY_EXECUTION_FAILED",
                "query_name": query_name,
                "error_type": "TimeoutError",
            }
        )

    def inspect(self):

        return inspect_execution_state(
            self.journal.path
        )

    def read(self):

        return read_audit_journal(
            self.journal.path
        )


class TestAuditUtilities(unittest.TestCase):

    def test_valid_identifier(self):

        validate_identifier(
            EXECUTION_ID,
            32,
            "execution identifier",
        )

    def test_invalid_identifiers(self):

        for value in (
            "",
            "A" * 32,
            "z" * 32,
            "a" * 31,
            "a" * 33,
            None,
            123,
        ):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    validate_identifier(
                        value,
                        32,
                        "execution identifier",
                    )

    def test_canonical_json_key_order(self):

        first = {"b": 2, "a": 1}

        second = {"a": 1, "b": 2}

        self.assertEqual(
            canonical_json(first),
            canonical_json(second),
        )

    def test_date_serialization(self):

        result = canonical_json(
            {"pickup_date": date(2024, 1, 1)}
        )

        self.assertEqual(
            json.loads(result)["pickup_date"],
            "2024-01-01",
        )

    def test_datetime_serialization(self):

        timestamp = datetime(
            2024, 1, 1,
            tzinfo=timezone.utc,
        )

        result = canonical_json(
            {"timestamp": timestamp}
        )

        self.assertEqual(
            json.loads(result)["timestamp"],
            timestamp.isoformat(),
        )

    def test_unsupported_value_rejected(self):

        with self.assertRaises(TypeError):

            canonical_json(
                {"value": object()}
            )

    def test_nan_rejected(self):

        with self.assertRaises(ValueError):

            canonical_json(
                {"value": float("nan")}
            )

    def test_deterministic_hash(self):

        self.assertEqual(
            calculate_event_hash({"a": 1, "b": 2}),
            calculate_event_hash({"b": 2, "a": 1}),
        )

    def test_modified_value_changes_hash(self):

        self.assertNotEqual(
            calculate_event_hash({"amount": 10}),
            calculate_event_hash({"amount": 20}),
        )

    def test_hash_format(self):

        self.assertRegex(
            calculate_event_hash({"value": 1}),
            r"^[0-9a-f]{64}$",
        )


class TestJournalCreation(AuditTestCase):

    def test_journal_file_created(self):

        self.assertTrue(
            self.journal.path.is_file()
        )

    def test_expected_filename(self):

        self.assertEqual(
            self.journal.path.name,
            f"validation_{EXECUTION_ID}.jsonl",
        )

    def test_initial_event(self):

        records = self.read()

        self.assertEqual(len(records), 1)

        self.assertEqual(
            records[0]["payload"]["event"],
            "EXECUTION_STARTED",
        )

    def test_initial_metadata(self):

        record = self.read()[0]

        self.assertEqual(
            record["audit_version"],
            AUDIT_VERSION,
        )

        self.assertEqual(
            record["execution_id"],
            EXECUTION_ID,
        )

        self.assertEqual(
            record["plan_fingerprint"],
            PLAN_FINGERPRINT,
        )

    def test_genesis_hash(self):

        self.assertEqual(
            self.read()[0]["previous_hash"],
            GENESIS_HASH,
        )

    def test_initial_sequence(self):

        self.assertEqual(
            self.read()[0]["sequence"],
            1,
        )

    def test_timestamp_has_timezone(self):

        timestamp = datetime.fromisoformat(
            self.read()[0]["recorded_at"]
        )

        self.assertIsNotNone(
            timestamp.utcoffset()
        )

    def test_existing_journal_not_overwritten(self):

        original = self.journal.path.read_bytes()

        with self.assertRaises(FileExistsError):

            ExecutionAuditJournal(
                execution_id=EXECUTION_ID,
                plan_fingerprint=PLAN_FINGERPRINT,
                directory=self.directory,
            )

        self.assertEqual(
            self.journal.path.read_bytes(),
            original,
        )

    def test_invalid_execution_identifier(self):

        with self.assertRaises(ValueError):

            ExecutionAuditJournal(
                execution_id="invalid",
                plan_fingerprint=PLAN_FINGERPRINT,
                directory=self.directory,
            )

    def test_invalid_plan_fingerprint(self):

        with self.assertRaises(ValueError):

            ExecutionAuditJournal(
                execution_id="c" * 32,
                plan_fingerprint="invalid",
                directory=self.directory,
            )


class TestEventRecording(AuditTestCase):

    def test_event_appended(self):

        self.submit()

        self.assertEqual(
            len(self.read()),
            2,
        )

    def test_sequence_increments(self):

        self.submit()

        self.complete()

        self.assertEqual(
            [
                record["sequence"]
                for record in self.read()
            ],
            [1, 2, 3],
        )

    def test_hash_chain(self):

        self.submit()

        self.complete()

        records = self.read()

        for previous, current in zip(
            records,
            records[1:],
        ):

            self.assertEqual(
                current["previous_hash"],
                previous["event_hash"],
            )

    def test_existing_records_preserved(self):

        original = self.journal.path.read_bytes()

        self.submit()

        self.assertTrue(
            self.journal.path.read_bytes().startswith(
                original
            )
        )

    def test_mutable_input_detached(self):

        event = {
            "event": "SUBMISSION_INTENT",
            "query_name": QUERY_NAME,
            "reserved_bytes": 10 * MIB,
        }

        self.journal.record_event(event)

        event["reserved_bytes"] = 999

        self.assertEqual(
            self.read()[-1]["payload"]["reserved_bytes"],
            10 * MIB,
        )

    def test_unsupported_event_rejected(self):

        with self.assertRaises(ValueError):

            self.journal.record_event(
                {"event": "UNKNOWN_EVENT"}
            )

    def test_non_dictionary_event_rejected(self):

        with self.assertRaises(ValueError):

            self.journal.record_event([])

    def test_duplicate_start_rejected(self):

        with self.assertRaises(AuditError):

            self.journal.record_event(
                {"event": "EXECUTION_STARTED"}
            )

    def test_completion_closes_journal(self):

        self.journal.record_event(
            {"event": "EXECUTION_COMPLETED"}
        )

        with self.assertRaisesRegex(
            AuditError,
            "journal is closed",
        ):

            self.submit()

    def test_failure_closes_journal(self):

        self.journal.record_event(
            {"event": "EXECUTION_FAILED"}
        )

        with self.assertRaises(AuditError):

            self.submit()

    def test_disk_sync_called(self):

        with patch(
            "scripts.dbt_validation_audit.os.fsync"
        ) as synchronize:

            self.submit()

            synchronize.assert_called_once()

    def test_disk_sync_failure_blocks_journal(self):

        with patch(
            "scripts.dbt_validation_audit.os.fsync",
            side_effect=OSError(
                "Simulated storage failure"
            ),
        ):

            with self.assertRaises(OSError):

                self.submit()

        with self.assertRaisesRegex(
            AuditError,
            "journal is blocked",
        ):

            self.complete()


class TestJournalIntegrity(AuditTestCase):

    def setUp(self):

        super().setUp()

        self.submit()

        self.complete()

    def test_valid_journal(self):

        self.assertEqual(
            len(self.read()),
            3,
        )

    def test_modified_billing_detected(self):

        original = self.journal.path.read_bytes()

        modified = original.replace(
            b'"reserved_bytes":10485760',
            b'"reserved_bytes":99999999',
        )

        self.assertNotEqual(
            original,
            modified,
        )

        self.journal.path.write_bytes(modified)

        with self.assertRaisesRegex(
            AuditError,
            "Audit event hash mismatch",
        ):

            self.read()

    def test_deleted_middle_record(self):

        lines = (
            self.journal.path.read_bytes()
            .splitlines(keepends=True)
        )

        self.journal.path.write_bytes(
            lines[0] + lines[2]
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_reordered_records(self):

        lines = (
            self.journal.path.read_bytes()
            .splitlines(keepends=True)
        )

        self.journal.path.write_bytes(
            lines[0] + lines[2] + lines[1]
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_duplicated_record(self):

        lines = (
            self.journal.path.read_bytes()
            .splitlines(keepends=True)
        )

        self.journal.path.write_bytes(
            b"".join(lines + [lines[-1]])
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_incomplete_final_record(self):

        original = self.journal.path.read_bytes()

        self.journal.path.write_bytes(
            original[:-10]
        )

        with self.assertRaisesRegex(
            AuditError,
            "Incomplete final audit record",
        ):

            self.read()

    def test_missing_final_newline(self):

        original = self.journal.path.read_bytes()

        self.journal.path.write_bytes(
            original[:-1]
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_empty_journal(self):

        self.journal.path.write_bytes(b"")

        with self.assertRaisesRegex(
            AuditError,
            "Audit journal is empty",
        ):

            self.read()

    def test_invalid_json(self):

        self.journal.path.write_bytes(
            b"not-json\n"
        )

        with self.assertRaisesRegex(
            AuditError,
            "Invalid audit JSON",
        ):

            self.read()

    def test_invalid_utf8(self):

        self.journal.path.write_bytes(
            b"\xff\n"
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_missing_record_fields(self):

        self.journal.path.write_bytes(
            b'{"sequence":1}\n'
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_modified_previous_hash(self):

        records = self.read()

        records[1]["previous_hash"] = "f" * 64

        self.journal.path.write_text(
            "".join(
                canonical_json(record) + "\n"
                for record in records
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            AuditError,
            "Audit hash chain mismatch",
        ):

            self.read()

    def test_modified_sequence(self):

        records = self.read()

        records[1]["sequence"] = 99

        self.journal.path.write_text(
            "".join(
                canonical_json(record) + "\n"
                for record in records
            ),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            AuditError,
            "Audit sequence mismatch",
        ):

            self.read()

    def test_modified_event_hash(self):

        records = self.read()

        records[-1]["event_hash"] = "f" * 64

        self.journal.path.write_text(
            "".join(
                canonical_json(record) + "\n"
                for record in records
            ),
            encoding="utf-8",
        )

        with self.assertRaises(AuditError):

            self.read()

    def test_tail_removal_limitation(self):

        lines = (
            self.journal.path.read_bytes()
            .splitlines(keepends=True)
        )

        # Removing a complete final record leaves
        # a structurally valid prefix of the journal.

        self.journal.path.write_bytes(
            b"".join(lines[:-1])
        )

        state = self.inspect()

        self.assertEqual(
            state["status"],
            "INCOMPLETE",
        )

        self.assertEqual(
            state["unresolved_queries"],
            [QUERY_NAME],
        )

        self.assertFalse(
            state["automatic_resume_allowed"]
        )


class TestExecutionState(AuditTestCase):

    def test_initial_state(self):

        state = self.inspect()

        self.assertEqual(
            state["status"],
            "INCOMPLETE",
        )

        self.assertEqual(
            state["submitted_queries"],
            [],
        )

    def test_interrupted_submission(self):

        self.submit()

        state = self.inspect()

        self.assertEqual(
            state["unresolved_queries"],
            [QUERY_NAME],
        )

        self.assertEqual(
            state["completed_queries"],
            [],
        )

    def test_completed_query(self):

        self.submit()

        self.complete()

        state = self.inspect()

        self.assertEqual(
            state["completed_queries"],
            [QUERY_NAME],
        )

        self.assertEqual(
            state["unresolved_queries"],
            [],
        )

    def test_completed_execution(self):

        self.submit()

        self.complete()

        self.journal.record_event(
            {"event": "EXECUTION_COMPLETED"}
        )

        self.assertEqual(
            self.inspect()["status"],
            "COMPLETED_RECORDED",
        )

    def test_failed_execution(self):

        self.submit()

        self.fail()

        self.journal.record_event(
            {"event": "EXECUTION_FAILED"}
        )

        state = self.inspect()

        self.assertEqual(
            state["status"],
            "FAILED_RECORDED",
        )

        self.assertEqual(
            state["failed_queries"],
            [QUERY_NAME],
        )

    def test_failed_query_remains_unresolved(self):

        self.submit()

        self.fail()

        self.assertEqual(
            self.inspect()["unresolved_queries"],
            [QUERY_NAME],
        )

    def test_invalid_result_recorded(self):

        self.submit()

        self.journal.record_event(
            {
                "event": "QUERY_RESULT_INVALID",
                "query_name": QUERY_NAME,
            }
        )

        state = self.inspect()

        self.assertEqual(
            state["invalid_result_queries"],
            [QUERY_NAME],
        )

        self.assertEqual(
            state["unresolved_queries"],
            [QUERY_NAME],
        )

    def test_duplicate_submission_rejected(self):

        self.submit()

        self.submit()

        with self.assertRaisesRegex(
            AuditError,
            "Duplicate submission intent",
        ):

            self.inspect()

    def test_outcome_without_submission(self):

        self.complete()

        with self.assertRaisesRegex(
            AuditError,
            "Query outcome without submission intent",
        ):

            self.inspect()

    def test_duplicate_query_outcome(self):

        self.submit()

        self.complete()

        self.complete()

        with self.assertRaisesRegex(
            AuditError,
            "Duplicate query outcome",
        ):

            self.inspect()

    def test_conflicting_query_outcomes(self):

        self.submit()

        self.complete()

        self.fail()

        with self.assertRaises(AuditError):

            self.inspect()

    def test_missing_query_identity(self):

        self.journal.record_event(
            {"event": "SUBMISSION_INTENT"}
        )

        with self.assertRaisesRegex(
            AuditError,
            "Missing query identity",
        ):

            self.inspect()

    def test_blank_query_identity(self):

        self.submit(query_name=" ")

        with self.assertRaises(AuditError):

            self.inspect()

    def test_completion_with_unresolved_query(self):

        self.submit()

        self.journal.record_event(
            {"event": "EXECUTION_COMPLETED"}
        )

        with self.assertRaisesRegex(
            AuditError,
            "unresolved queries",
        ):

            self.inspect()

    def test_multiple_queries(self):

        first = "batch_1_quality"

        second = "batch_1_coverage"

        self.submit(first)

        self.complete(first)

        self.submit(second)

        state = self.inspect()

        self.assertEqual(
            state["completed_queries"],
            [first],
        )

        self.assertEqual(
            state["unresolved_queries"],
            [second],
        )

    def test_batch_reconciliation_event(self):

        self.journal.record_event(
            {
                "event": "BATCH_RECONCILED",
                "batch_id": 1,
            }
        )

        self.assertEqual(
            self.inspect()["reconciled_batches"],
            1,
        )

    def test_automatic_resume_disabled(self):

        self.assertFalse(
            self.inspect()["automatic_resume_allowed"]
        )

        self.submit()

        self.assertFalse(
            self.inspect()["automatic_resume_allowed"]
        )

        self.complete()

        self.journal.record_event(
            {"event": "EXECUTION_COMPLETED"}
        )

        self.assertFalse(
            self.inspect()["automatic_resume_allowed"]
        )

    def test_last_event_hash(self):

        self.submit()

        records = self.read()

        self.assertEqual(
            self.inspect()["last_event_hash"],
            records[-1]["event_hash"],
        )


if __name__ == "__main__":

    unittest.main()
