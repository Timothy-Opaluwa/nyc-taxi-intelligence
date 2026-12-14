
"""Persistent audit journal for historical dbt validation."""

from __future__ import annotations

import hashlib
import json
import os
import re

from datetime import date, datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]

AUDIT_DIRECTORY = (
    PROJECT_ROOT
    / "reports"
    / "dbt_validation_audit"
)

AUDIT_VERSION = "1.0.0"

GENESIS_HASH = "0" * 64

ALLOWED_EVENTS = {
    "EXECUTION_STARTED",
    "SUBMISSION_INTENT",
    "QUERY_COMPLETED",
    "QUERY_EXECUTION_FAILED",
    "QUERY_RESULT_INVALID",
    "BATCH_RECONCILED",
    "EXECUTION_COMPLETED",
    "EXECUTION_FAILED",
}

TERMINAL_EVENTS = {
    "EXECUTION_COMPLETED",
    "EXECUTION_FAILED",
}


class AuditError(RuntimeError):
    """Raised when audit evidence cannot be trusted."""


def utc_timestamp() -> str:
    """Return a timezone-aware UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


def validate_identifier(
    value: str,
    length: int,
    field_name: str,
) -> None:
    """Require a lowercase hexadecimal identifier."""

    if (
        not isinstance(value, str)
        or re.fullmatch(
            rf"[0-9a-f]{{{length}}}",
            value,
        ) is None
    ):

        raise ValueError(
            f"Invalid {field_name}"
        )


def json_default(value):
    """Serialize supported date and datetime values."""

    if isinstance(value, (date, datetime)):

        return value.isoformat()

    raise TypeError(
        f"Unsupported audit value: {type(value).__name__}"
    )


def canonical_json(value) -> str:
    """Produce deterministic JSON serialization."""

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
        default=json_default,
    )


def calculate_event_hash(event: dict) -> str:
    """Calculate the SHA-256 hash of an audit event."""

    return hashlib.sha256(
        canonical_json(event).encode("utf-8")
    ).hexdigest()


class ExecutionAuditJournal:
    """Append-only execution journal for a single writer."""

    def __init__(
        self,
        execution_id: str,
        plan_fingerprint: str,
        directory: Path = AUDIT_DIRECTORY,
    ):

        validate_identifier(
            execution_id,
            32,
            "execution identifier",
        )

        validate_identifier(
            plan_fingerprint,
            64,
            "plan fingerprint",
        )

        self.execution_id = execution_id

        self.plan_fingerprint = plan_fingerprint

        self.directory = Path(directory)

        self.directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.path = (
            self.directory
            / f"validation_{execution_id}.jsonl"
        )

        self._sequence = 0

        self._previous_hash = GENESIS_HASH

        self._closed = False

        self._failed = False

        # Exclusive creation prevents accidental
        # overwriting of an existing execution journal.

        with self.path.open("xb") as file:

            file.flush()

            os.fsync(file.fileno())

        self.record_event(
            {
                "event": "EXECUTION_STARTED",
                "plan_fingerprint": plan_fingerprint,
            }
        )

    def record_event(self, event: dict) -> dict:
        """Persist an event before returning to the caller."""

        if self._closed:

            raise AuditError(
                "Execution journal is closed"
            )

        if self._failed:

            raise AuditError(
                "Execution journal is blocked"
            )

        if not isinstance(event, dict):

            raise ValueError(
                "Audit event must be a dictionary"
            )

        event_type = event.get("event")

        if event_type not in ALLOWED_EVENTS:

            raise ValueError(
                f"Unsupported audit event: {event_type}"
            )

        if (
            event_type == "EXECUTION_STARTED"
            and self._sequence != 0
        ):

            raise AuditError(
                "Execution already started"
            )

        payload = {
            "audit_version": AUDIT_VERSION,
            "execution_id": self.execution_id,
            "plan_fingerprint": self.plan_fingerprint,
            "sequence": self._sequence + 1,
            "recorded_at": utc_timestamp(),
            "previous_hash": self._previous_hash,
            "payload": event,
        }

        # Normalize dates and detach mutable input objects.

        payload = json.loads(
            canonical_json(payload)
        )

        event_hash = calculate_event_hash(
            payload
        )

        record = {
            **payload,
            "event_hash": event_hash,
        }

        encoded_record = (
            canonical_json(record) + "\n"
        ).encode("utf-8")

        try:

            with self.path.open("ab") as file:

                written = file.write(
                    encoded_record
                )

                if written != len(encoded_record):

                    raise OSError(
                        "Incomplete audit write"
                    )

                file.flush()

                os.fsync(file.fileno())

        except BaseException:

            # The disk state may be uncertain.
            # Do not permit further journal writes.

            self._failed = True

            raise

        self._sequence += 1

        self._previous_hash = event_hash

        if event_type in TERMINAL_EVENTS:

            self._closed = True

        return record


def read_audit_journal(path: Path) -> list[dict]:
    """Read and verify an existing audit journal."""

    path = Path(path)

    raw = path.read_bytes()

    if not raw:

        raise AuditError(
            "Audit journal is empty"
        )

    if not raw.endswith(b"\n"):

        raise AuditError(
            "Incomplete final audit record"
        )

    records = []

    previous_hash = GENESIS_HASH

    execution_id = None

    plan_fingerprint = None

    terminal_seen = False

    expected_fields = {
        "audit_version",
        "execution_id",
        "plan_fingerprint",
        "sequence",
        "recorded_at",
        "previous_hash",
        "payload",
        "event_hash",
    }

    for sequence, line in enumerate(
        raw.splitlines(),
        start=1,
    ):

        try:

            record = json.loads(
                line.decode("utf-8")
            )

        except (UnicodeError, ValueError) as error:

            raise AuditError(
                f"Invalid audit JSON at line {sequence}"
            ) from error

        if (
            not isinstance(record, dict)
            or set(record) != expected_fields
        ):

            raise AuditError(
                f"Invalid audit record at line {sequence}"
            )

        if record["audit_version"] != AUDIT_VERSION:

            raise AuditError(
                "Unsupported audit version"
            )

        if (
            type(record["sequence"]) is not int
            or record["sequence"] != sequence
        ):

            raise AuditError(
                "Audit sequence mismatch"
            )

        if record["previous_hash"] != previous_hash:

            raise AuditError(
                "Audit hash chain mismatch"
            )

        supplied_hash = record["event_hash"]

        unsigned_record = {
            key: value
            for key, value in record.items()
            if key != "event_hash"
        }

        calculated_hash = calculate_event_hash(
            unsigned_record
        )

        if supplied_hash != calculated_hash:

            raise AuditError(
                "Audit event hash mismatch"
            )

        validate_identifier(
            record["execution_id"],
            32,
            "execution identifier",
        )

        validate_identifier(
            record["plan_fingerprint"],
            64,
            "plan fingerprint",
        )

        try:

            timestamp = datetime.fromisoformat(
                record["recorded_at"]
            )

        except (TypeError, ValueError) as error:

            raise AuditError(
                "Invalid audit timestamp"
            ) from error

        if timestamp.utcoffset() is None:

            raise AuditError(
                "Audit timestamp must include timezone"
            )

        payload = record["payload"]

        if not isinstance(payload, dict):

            raise AuditError(
                "Invalid audit payload"
            )

        event_type = payload.get("event")

        if event_type not in ALLOWED_EVENTS:

            raise AuditError(
                "Unsupported audit event"
            )

        if terminal_seen:

            raise AuditError(
                "Event recorded after execution termination"
            )

        if sequence == 1:

            if event_type != "EXECUTION_STARTED":

                raise AuditError(
                    "Missing execution start event"
                )

            execution_id = record["execution_id"]

            plan_fingerprint = record[
                "plan_fingerprint"
            ]

            if (
                payload.get("plan_fingerprint")
                != plan_fingerprint
            ):

                raise AuditError(
                    "Initial plan fingerprint mismatch"
                )

        else:

            if event_type == "EXECUTION_STARTED":

                raise AuditError(
                    "Duplicate execution start event"
                )

            if record["execution_id"] != execution_id:

                raise AuditError(
                    "Execution identifier mismatch"
                )

            if (
                record["plan_fingerprint"]
                != plan_fingerprint
            ):

                raise AuditError(
                    "Plan fingerprint mismatch"
                )

        if event_type in TERMINAL_EVENTS:

            terminal_seen = True

        records.append(record)

        previous_hash = supplied_hash

    return records


def inspect_execution_state(path: Path) -> dict:
    """Inspect persisted execution evidence without resuming."""

    records = read_audit_journal(path)

    submitted = set()

    completed = set()

    failed = set()

    invalid_results = set()

    reconciled_batches = 0

    terminal_event = None

    for record in records:

        payload = record["payload"]

        event_type = payload["event"]

        if event_type in {
            "SUBMISSION_INTENT",
            "QUERY_COMPLETED",
            "QUERY_EXECUTION_FAILED",
            "QUERY_RESULT_INVALID",
        }:

            query_name = payload.get("query_name")

            if (
                not isinstance(query_name, str)
                or not query_name.strip()
            ):

                raise AuditError(
                    "Missing query identity in audit event"
                )

            if event_type == "SUBMISSION_INTENT":

                if query_name in submitted:

                    raise AuditError(
                        "Duplicate submission intent"
                    )

                submitted.add(query_name)

            else:

                if query_name not in submitted:

                    raise AuditError(
                        "Query outcome without submission intent"
                    )

                if query_name in (
                    completed | failed | invalid_results
                ):

                    raise AuditError(
                        "Duplicate query outcome"
                    )

                if event_type == "QUERY_COMPLETED":

                    completed.add(query_name)

                elif event_type == "QUERY_EXECUTION_FAILED":

                    failed.add(query_name)

                else:

                    invalid_results.add(query_name)

        elif event_type == "BATCH_RECONCILED":

            reconciled_batches += 1

        elif event_type in TERMINAL_EVENTS:

            terminal_event = event_type

    unresolved = submitted - completed

    if terminal_event == "EXECUTION_COMPLETED":

        if unresolved:

            raise AuditError(
                "Completed execution contains unresolved queries"
            )

        status = "COMPLETED_RECORDED"

    elif terminal_event == "EXECUTION_FAILED":

        status = "FAILED_RECORDED"

    else:

        status = "INCOMPLETE"

    return {
        "execution_id": records[0]["execution_id"],
        "plan_fingerprint": records[0]["plan_fingerprint"],
        "event_count": len(records),
        "submitted_queries": sorted(submitted),
        "completed_queries": sorted(completed),
        "failed_queries": sorted(failed),
        "invalid_result_queries": sorted(invalid_results),
        "unresolved_queries": sorted(unresolved),
        "reconciled_batches": reconciled_batches,
        "terminal_event": terminal_event,
        "status": status,
        "automatic_resume_allowed": False,
        "last_event_hash": records[-1]["event_hash"],
    }
