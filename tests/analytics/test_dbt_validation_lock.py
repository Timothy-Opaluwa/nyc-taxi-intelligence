
"""Automated safety tests for historical execution locking."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest

from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scripts.dbt_validation_lock import (
    HistoricalExecutionLock,
    ExecutionLockError,
    DuplicateWorkloadError,
    validate_fingerprint,
    write_exclusive_json,
    read_json,
)


MODULE = "scripts.dbt_validation_lock"

FINGERPRINT_A = "a" * 64
FINGERPRINT_B = "b" * 64


class LockTestCase(unittest.TestCase):

    def setUp(self):

        self.temporary_directory = TemporaryDirectory()

        self.addCleanup(
            self.temporary_directory.cleanup
        )

        self.directory = Path(
            self.temporary_directory.name
        )

    def make_lock(self, fingerprint=FINGERPRINT_A):

        return HistoricalExecutionLock(
            plan_fingerprint=fingerprint,
            directory=self.directory,
        )


class TestFingerprintValidation(LockTestCase):

    def test_valid_fingerprint(self):

        validate_fingerprint(FINGERPRINT_A)

    def test_short_fingerprint_rejected(self):

        with self.assertRaises(ValueError):

            validate_fingerprint("a" * 63)

    def test_long_fingerprint_rejected(self):

        with self.assertRaises(ValueError):

            validate_fingerprint("a" * 65)

    def test_uppercase_fingerprint_rejected(self):

        with self.assertRaises(ValueError):

            validate_fingerprint("A" * 64)

    def test_nonhexadecimal_fingerprint_rejected(self):

        with self.assertRaises(ValueError):

            validate_fingerprint("z" * 64)

    def test_nonstring_fingerprint_rejected(self):

        for value in (None, 123, True, [], {}):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    validate_fingerprint(value)

    def test_path_traversal_rejected(self):

        with self.assertRaises(ValueError):

            self.make_lock("../unsafe_path")


class TestExclusiveStorage(LockTestCase):

    def test_exclusive_json_creation(self):

        path = self.directory / "record.json"

        write_exclusive_json(
            path,
            {"status": "CLAIMED"},
        )

        self.assertEqual(
            read_json(path),
            {"status": "CLAIMED"},
        )

    def test_existing_file_not_overwritten(self):

        path = self.directory / "record.json"

        write_exclusive_json(
            path,
            {"owner": "original"},
        )

        with self.assertRaises(FileExistsError):

            write_exclusive_json(
                path,
                {"owner": "replacement"},
            )

        self.assertEqual(
            read_json(path),
            {"owner": "original"},
        )

    def test_invalid_json_rejected(self):

        path = self.directory / "record.json"

        path.write_text(
            "{invalid",
            encoding="utf-8",
        )

        with self.assertRaises(json.JSONDecodeError):

            read_json(path)

    def test_nondictionary_json_rejected(self):

        path = self.directory / "record.json"

        path.write_text(
            "[]",
            encoding="utf-8",
        )

        with self.assertRaises(ExecutionLockError):

            read_json(path)

    def test_missing_file_rejected(self):

        with self.assertRaises(FileNotFoundError):

            read_json(
                self.directory / "missing.json"
            )

    def test_fsync_failure_propagates(self):

        path = self.directory / "record.json"

        with patch(
            f"{MODULE}.os.fsync",
            side_effect=OSError("Disk failure"),
        ):

            with self.assertRaisesRegex(
                OSError,
                "Disk failure",
            ):

                write_exclusive_json(
                    path,
                    {"owner": "original"},
                )

        self.assertTrue(path.exists())


class TestLockAcquisition(LockTestCase):

    def test_initial_state(self):

        lock = self.make_lock()

        self.assertFalse(lock.acquired)
        self.assertFalse(lock.claimed)
        self.assertFalse(lock.lock_path.exists())

    def test_successful_acquisition(self):

        lock = self.make_lock()

        lock.acquire()

        self.assertTrue(lock.acquired)
        self.assertTrue(lock.lock_path.exists())

    def test_acquisition_creates_directory(self):

        directory = (
            self.directory / "nested" / "locks"
        )

        lock = HistoricalExecutionLock(
            FINGERPRINT_A,
            directory=directory,
        )

        lock.acquire()

        self.assertTrue(directory.is_dir())
        self.assertTrue(lock.lock_path.exists())

    def test_repeated_acquisition_rejected(self):

        lock = self.make_lock()

        lock.acquire()

        with self.assertRaisesRegex(
            ExecutionLockError,
            "already acquired",
        ):

            lock.acquire()

    def test_competing_owner_rejected(self):

        first = self.make_lock()
        second = self.make_lock(FINGERPRINT_B)

        first.acquire()

        with self.assertRaises(ExecutionLockError):

            second.acquire()

        self.assertFalse(second.acquired)

    def test_competing_owner_preserves_original(self):

        first = self.make_lock()
        second = self.make_lock(FINGERPRINT_B)

        first.acquire()

        original = first.lock_path.read_bytes()

        with self.assertRaises(ExecutionLockError):

            second.acquire()

        self.assertEqual(
            first.lock_path.read_bytes(),
            original,
        )

    def test_ownership_record(self):

        lock = self.make_lock()

        lock.acquire()

        record = read_json(lock.lock_path)

        self.assertEqual(
            record["owner_token"],
            lock.owner_token,
        )

        self.assertEqual(
            record["plan_fingerprint"],
            FINGERPRINT_A,
        )

        self.assertEqual(
            record["process_id"],
            os.getpid(),
        )

        self.assertTrue(record["hostname"])

        timestamp = datetime.fromisoformat(
            record["created_at"]
        )

        self.assertIsNotNone(timestamp.tzinfo)

    def test_unique_owner_tokens(self):

        first = self.make_lock()
        second = self.make_lock()

        self.assertNotEqual(
            first.owner_token,
            second.owner_token,
        )

    def test_release_removes_lock(self):

        lock = self.make_lock()

        lock.acquire()
        lock.release()

        self.assertFalse(lock.acquired)
        self.assertFalse(lock.lock_path.exists())

    def test_subsequent_owner_can_acquire(self):

        first = self.make_lock()
        second = self.make_lock(FINGERPRINT_B)

        first.acquire()
        first.release()

        second.acquire()

        self.assertTrue(second.acquired)

        second.release()


class TestOwnershipProtection(LockTestCase):

    def test_verify_without_acquisition(self):

        lock = self.make_lock()

        with self.assertRaises(ExecutionLockError):

            lock.verify_ownership()

    def test_valid_ownership(self):

        lock = self.make_lock()

        lock.acquire()
        lock.verify_ownership()

    def test_release_without_acquisition(self):

        lock = self.make_lock()

        with self.assertRaises(ExecutionLockError):

            lock.release()

    def test_nonowner_cannot_release(self):

        first = self.make_lock()
        second = self.make_lock()

        first.acquire()

        with self.assertRaises(ExecutionLockError):

            second.release()

        self.assertTrue(first.lock_path.exists())

    def test_modified_owner_token_rejected(self):

        lock = self.make_lock()

        lock.acquire()

        record = read_json(lock.lock_path)

        record["owner_token"] = "modified"

        lock.lock_path.write_text(
            json.dumps(record),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            ExecutionLockError,
            "ownership mismatch",
        ):

            lock.release()

        self.assertTrue(lock.lock_path.exists())

    def test_modified_fingerprint_rejected(self):

        lock = self.make_lock()

        lock.acquire()

        record = read_json(lock.lock_path)

        record["plan_fingerprint"] = FINGERPRINT_B

        lock.lock_path.write_text(
            json.dumps(record),
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            ExecutionLockError,
            "fingerprint mismatch",
        ):

            lock.verify_ownership()

    def test_corrupted_lock_rejected(self):

        lock = self.make_lock()

        lock.acquire()

        lock.lock_path.write_text(
            "{invalid",
            encoding="utf-8",
        )

        with self.assertRaisesRegex(
            ExecutionLockError,
            "cannot be verified",
        ):

            lock.verify_ownership()

    def test_missing_lock_rejected(self):

        lock = self.make_lock()

        lock.acquire()

        lock.lock_path.unlink()

        with self.assertRaises(ExecutionLockError):

            lock.verify_ownership()

    def test_invalid_ownership_structure(self):

        lock = self.make_lock()

        lock.acquire()

        lock.lock_path.write_text(
            "[]",
            encoding="utf-8",
        )

        with self.assertRaises(ExecutionLockError):

            lock.verify_ownership()


class TestWorkloadClaims(LockTestCase):

    def test_claim_requires_lock(self):

        lock = self.make_lock()

        with self.assertRaises(ExecutionLockError):

            lock.claim_workload()

        self.assertFalse(lock.claim_path.exists())

    def test_successful_claim(self):

        lock = self.make_lock()

        lock.acquire()
        lock.claim_workload()

        self.assertTrue(lock.claimed)
        self.assertTrue(lock.claim_path.exists())

    def test_claim_record_contents(self):

        lock = self.make_lock()

        with lock:

            record = read_json(lock.claim_path)

            self.assertEqual(
                record["status"],
                "CLAIMED",
            )

            self.assertEqual(
                record["plan_fingerprint"],
                FINGERPRINT_A,
            )

            self.assertEqual(
                record["owner_token"],
                lock.owner_token,
            )

    def test_repeated_claim_rejected(self):

        lock = self.make_lock()

        lock.acquire()
        lock.claim_workload()

        with self.assertRaises(DuplicateWorkloadError):

            lock.claim_workload()

    def test_claim_survives_success(self):

        lock = self.make_lock()

        with lock:

            self.assertTrue(lock.claimed)

        self.assertFalse(lock.lock_path.exists())
        self.assertTrue(lock.claim_path.exists())

    def test_duplicate_plan_rejected(self):

        first = self.make_lock()

        with first:

            pass

        duplicate = self.make_lock()

        with self.assertRaises(DuplicateWorkloadError):

            with duplicate:

                self.fail(
                    "Duplicate workload was permitted"
                )

    def test_duplicate_rejection_releases_lock(self):

        first = self.make_lock()

        with first:

            pass

        duplicate = self.make_lock()

        with self.assertRaises(DuplicateWorkloadError):

            with duplicate:

                pass

        self.assertFalse(duplicate.acquired)
        self.assertFalse(duplicate.lock_path.exists())

    def test_duplicate_preserves_original_claim(self):

        first = self.make_lock()

        with first:

            pass

        original = first.claim_path.read_bytes()

        duplicate = self.make_lock()

        with self.assertRaises(DuplicateWorkloadError):

            with duplicate:

                pass

        self.assertEqual(
            first.claim_path.read_bytes(),
            original,
        )

    def test_different_plan_permitted(self):

        first = self.make_lock()
        second = self.make_lock(FINGERPRINT_B)

        with first:

            pass

        with second:

            self.assertTrue(second.claimed)

        self.assertTrue(first.claim_path.exists())
        self.assertTrue(second.claim_path.exists())

    def test_corrupted_existing_claim_blocks_reuse(self):

        lock = self.make_lock()

        lock.claim_path.write_text(
            "{invalid",
            encoding="utf-8",
        )

        with self.assertRaises(DuplicateWorkloadError):

            with lock:

                pass

        self.assertTrue(lock.claim_path.exists())
        self.assertFalse(lock.lock_path.exists())


class TestFailureProtection(LockTestCase):

    def test_successful_context_releases_lock(self):

        lock = self.make_lock()

        with lock as owner:

            self.assertIs(owner, lock)
            self.assertTrue(lock.acquired)

        self.assertFalse(lock.acquired)
        self.assertFalse(lock.lock_path.exists())

    def test_failure_preserves_lock(self):

        lock = self.make_lock()

        with self.assertRaises(TimeoutError):

            with lock:

                raise TimeoutError("Interrupted")

        self.assertTrue(lock.lock_path.exists())

    def test_failure_preserves_claim(self):

        lock = self.make_lock()

        with self.assertRaises(RuntimeError):

            with lock:

                raise RuntimeError("Execution failed")

        self.assertTrue(lock.claim_path.exists())

    def test_failure_blocks_different_plan(self):

        first = self.make_lock()

        with self.assertRaises(RuntimeError):

            with first:

                raise RuntimeError("Execution failed")

        second = self.make_lock(FINGERPRINT_B)

        with self.assertRaises(ExecutionLockError):

            second.acquire()

    def test_keyboard_interrupt_preserves_lock(self):

        lock = self.make_lock()

        with self.assertRaises(KeyboardInterrupt):

            with lock:

                raise KeyboardInterrupt()

        self.assertTrue(lock.lock_path.exists())
        self.assertTrue(lock.claim_path.exists())

    def test_original_exception_propagates(self):

        lock = self.make_lock()

        with self.assertRaisesRegex(
            RuntimeError,
            "Original execution failure",
        ):

            with lock:

                raise RuntimeError(
                    "Original execution failure"
                )

    def test_claim_storage_failure_preserves_lock(self):

        lock = self.make_lock()

        with patch.object(
            lock,
            "claim_workload",
            side_effect=OSError("Storage failure"),
        ):

            with self.assertRaises(OSError):

                with lock:

                    self.fail(
                        "Unsafe execution was permitted"
                    )

        self.assertTrue(lock.lock_path.exists())

    def test_acquisition_storage_failure(self):

        lock = self.make_lock()

        with patch(
            f"{MODULE}.write_exclusive_json",
            side_effect=OSError("Storage unavailable"),
        ):

            with self.assertRaises(OSError):

                lock.acquire()

        self.assertFalse(lock.acquired)

    def test_release_failure_preserves_state(self):

        lock = self.make_lock()

        lock.acquire()

        with patch.object(
            Path,
            "unlink",
            side_effect=PermissionError(
                "Cannot remove lock"
            ),
        ):

            with self.assertRaises(PermissionError):

                lock.release()

        self.assertTrue(lock.acquired)
        self.assertTrue(lock.lock_path.exists())


class TestCrossProcessProtection(LockTestCase):

    CHILD_CODE = """
import sys

from pathlib import Path

from scripts.dbt_validation_lock import (
    HistoricalExecutionLock,
    ExecutionLockError,
    DuplicateWorkloadError,
)

lock = HistoricalExecutionLock(
    plan_fingerprint=sys.argv[2],
    directory=Path(sys.argv[1]),
)

try:

    with lock:

        pass

except DuplicateWorkloadError:

    sys.exit(8)

except ExecutionLockError:

    sys.exit(7)

else:

    sys.exit(0)
"""

    def run_child(self, fingerprint):

        return subprocess.run(
            [
                sys.executable,
                "-c",
                self.CHILD_CODE,
                str(self.directory),
                fingerprint,
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_child_rejected_while_parent_holds_lock(self):

        parent = self.make_lock()

        parent.acquire()

        result = self.run_child(FINGERPRINT_B)

        self.assertEqual(
            result.returncode,
            7,
            result.stderr,
        )

        parent.release()

    def test_child_allowed_after_release(self):

        parent = self.make_lock()

        parent.acquire()
        parent.release()

        result = self.run_child(FINGERPRINT_B)

        self.assertEqual(
            result.returncode,
            0,
            result.stderr,
        )

    def test_child_rejects_claimed_plan(self):

        parent = self.make_lock()

        with parent:

            pass

        result = self.run_child(FINGERPRINT_A)

        self.assertEqual(
            result.returncode,
            8,
            result.stderr,
        )

    def test_child_claim_persists(self):

        result = self.run_child(FINGERPRINT_B)

        self.assertEqual(
            result.returncode,
            0,
            result.stderr,
        )

        lock = self.make_lock(FINGERPRINT_B)

        self.assertTrue(lock.claim_path.exists())
        self.assertFalse(lock.lock_path.exists())

    def test_child_blocked_after_parent_failure(self):

        parent = self.make_lock()

        with self.assertRaises(RuntimeError):

            with parent:

                raise RuntimeError("Interrupted")

        result = self.run_child(FINGERPRINT_B)

        self.assertEqual(
            result.returncode,
            7,
            result.stderr,
        )

        self.assertTrue(parent.lock_path.exists())


if __name__ == "__main__":

    unittest.main()
