
"""Local cross-process protection for historical validation."""

from __future__ import annotations

import json
import os
import re
import socket

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


PROJECT_ROOT = Path(__file__).resolve().parents[1]

LOCK_DIRECTORY = (
    PROJECT_ROOT
    / "reports"
    / "dbt_validation_locks"
)


class ExecutionLockError(RuntimeError):
    """Raised when execution ownership cannot be established."""


class DuplicateWorkloadError(ExecutionLockError):
    """Raised when a validation plan has already been claimed."""


def utc_now() -> str:

    return datetime.now(timezone.utc).isoformat()


def validate_fingerprint(fingerprint: str) -> None:

    if (
        not isinstance(fingerprint, str)
        or re.fullmatch(
            r"[0-9a-f]{64}",
            fingerprint,
        ) is None
    ):

        raise ValueError(
            "Invalid validation plan fingerprint"
        )


def write_exclusive_json(
    path: Path,
    payload: dict,
) -> None:
    """Create a new file without overwriting an existing file."""

    with path.open(
        "x",
        encoding="utf-8",
    ) as handle:

        json.dump(
            payload,
            handle,
            indent=2,
        )

        handle.write("\n")

        handle.flush()

        os.fsync(
            handle.fileno()
        )


def read_json(path: Path) -> dict:

    payload = json.loads(
        path.read_text(
            encoding="utf-8"
        )
    )

    if not isinstance(payload, dict):

        raise ExecutionLockError(
            "Invalid execution ownership record"
        )

    return payload


class HistoricalExecutionLock:
    """Exclusive ownership of a local validation workload."""

    def __init__(
        self,
        plan_fingerprint: str,
        directory: Path = LOCK_DIRECTORY,
        *,
        workload_fingerprint: str | None = None,
    ):

        validate_fingerprint(
            plan_fingerprint
        )

        self.plan_fingerprint = (
            plan_fingerprint
        )

        if workload_fingerprint is None:

            workload_fingerprint = plan_fingerprint

        validate_fingerprint(
            workload_fingerprint
        )

        self.workload_fingerprint = (
            workload_fingerprint
        )

        self.directory = Path(
            directory
        ).resolve()

        self.lock_path = (
            self.directory
            / "historical_validation.lock"
        )

        self.claim_path = (
            self.directory
            / f"claim_{self.workload_fingerprint}.json"
        )

        self.owner_token = uuid4().hex

        self._acquired = False

        self._claimed = False

    @property
    def acquired(self) -> bool:

        return self._acquired

    @property
    def claimed(self) -> bool:

        return self._claimed

    def ownership_record(self) -> dict:

        return {
            "owner_token": self.owner_token,
            "plan_fingerprint": self.plan_fingerprint,
            "workload_fingerprint": self.workload_fingerprint,
            "process_id": os.getpid(),
            "hostname": socket.gethostname(),
            "created_at": utc_now(),
        }

    def acquire(self) -> None:

        if self._acquired:

            raise ExecutionLockError(
                "Execution lock already acquired"
            )

        self.directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        try:

            write_exclusive_json(
                self.lock_path,
                self.ownership_record(),
            )

        except FileExistsError as error:

            raise ExecutionLockError(
                "Another execution or unresolved lock exists"
            ) from error

        self._acquired = True

    def verify_ownership(self) -> None:

        if not self._acquired:

            raise ExecutionLockError(
                "Execution lock has not been acquired"
            )

        try:

            ownership = read_json(
                self.lock_path
            )

        except (
            OSError,
            ValueError,
        ) as error:

            raise ExecutionLockError(
                "Execution lock cannot be verified"
            ) from error

        if (
            ownership.get("owner_token")
            != self.owner_token
        ):

            raise ExecutionLockError(
                "Execution lock ownership mismatch"
            )

        if (
            ownership.get("plan_fingerprint")
            != self.plan_fingerprint
        ):

            raise ExecutionLockError(
                "Execution lock fingerprint mismatch"
            )

        if (
            ownership.get("workload_fingerprint")
            != self.workload_fingerprint
        ):

            raise ExecutionLockError(
                "Execution lock workload fingerprint mismatch"
            )


    def claim_workload(self) -> None:

        self.verify_ownership()

        if self._claimed:

            raise DuplicateWorkloadError(
                "Workload already claimed by this execution"
            )

        try:

            write_exclusive_json(
                self.claim_path,
                {
                    **self.ownership_record(),
                    "status": "CLAIMED",
                },
            )

        except FileExistsError as error:

            raise DuplicateWorkloadError(
                "Validation plan has already been claimed"
            ) from error

        self._claimed = True

    def release(self) -> None:

        self.verify_ownership()

        self.lock_path.unlink()

        self._acquired = False

    def __enter__(self):

        self.acquire()

        try:

            self.claim_workload()

        except DuplicateWorkloadError:

            # No new workload was started.
            self.release()

            raise

        # Other storage failures deliberately preserve
        # the lock for manual investigation.

        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):

        if exc_type is None:

            self.release()

        # An unsuccessful execution deliberately retains
        # its lock and persistent workload claim.

        return False
