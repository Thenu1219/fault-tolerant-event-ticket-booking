"""Deterministic evaluation of committed read commands."""

import json
import sqlite3

from pydantic import JsonValue

from src.common.schemas import Command, CommandType, LogEntry
from src.replication.storage import StorageError


ReadResult = tuple[str, str, dict[str, JsonValue], int]


def _parse_read_payload(
    command: Command,
    target_field: str,
) -> tuple[str, str]:
    """Validate the invocation ID and target identifier."""

    payload = command.payload

    if set(payload) != {"request_id", target_field}:
        raise StorageError("Invalid read command payload")

    request_id = payload["request_id"]
    target_id = payload[target_field]

    if not isinstance(request_id, str) or not request_id.strip():
        raise StorageError("Invalid read invocation identifier")

    if not isinstance(target_id, str) or not target_id.strip():
        raise StorageError("Invalid read target identifier")

    return request_id, target_id


def _read_seats(
    db: sqlite3.Connection,
    entry: LogEntry,
) -> ReadResult:
    """Read seat availability at the current log position."""

    request_id, event_id = _parse_read_payload(
        entry.command,
        "event_id",
    )

    event_exists = db.execute(
        """
        SELECT 1
        FROM events
        WHERE event_id = ?
        """,
        (event_id,),
    ).fetchone()

    if event_exists is None:
        return (
            request_id,
            "EVENT_NOT_FOUND",
            {
                "event_id": event_id,
                "seats": [],
            },
            entry.index,
        )

    rows = db.execute(
        """
        SELECT
            s.seat_id,
            b.booking_id IS NULL AS available
        FROM seats AS s
        LEFT JOIN bookings AS b
            ON b.event_id = s.event_id
            AND b.seat_id = s.seat_id
        WHERE s.event_id = ?
        ORDER BY s.seat_id COLLATE BINARY
        """,
        (event_id,),
    ).fetchall()

    seats = [
        {
            "seat_id": seat_id,
            "available": bool(available),
        }
        for seat_id, available in rows
    ]

    return (
        request_id,
        "OK",
        {
            "event_id": event_id,
            "seats": seats,
        },
        entry.index,
    )


# Durable result lookup
def load_request_result(
    db: sqlite3.Connection,
    target_request_id: str,
    before_index: int,
) -> tuple[str, str, dict[str, str], int] | None:
    """Load and validate an existing durable booking result."""

    row = db.execute(
        """
        SELECT
            payload_fingerprint,
            outcome_code,
            result_json,
            applied_index
        FROM request_results
        WHERE request_id = ?
        """,
        (target_request_id,),
    ).fetchone()

    if row is None:
        return None

    fingerprint, outcome, result_json, original_index = row

    if (
        type(original_index) is not int
        or not 0 < original_index < before_index
    ):
        raise StorageError(
            "Invalid persisted request application index"
        )

    if (
        not isinstance(fingerprint, str)
        or len(fingerprint) != 64
        or any(
            char not in "0123456789abcdef"
            for char in fingerprint
        )
    ):
        raise StorageError(
            "Invalid persisted request fingerprint"
        )

    if outcome not in (
        "CONFIRMED",
        "SEAT_ALREADY_BOOKED",
        "EVENT_NOT_FOUND",
        "SEAT_NOT_FOUND",
    ):
        raise StorageError(
            "Invalid persisted request outcome"
        )

    try:
        result_data = json.loads(result_json)
    except (TypeError, ValueError) as exc:
        raise StorageError(
            "Invalid persisted request result"
        ) from exc

    expected_result = {
        "request_id": target_request_id,
        "outcome": outcome,
    }

    if outcome == "CONFIRMED":
        expected_result["booking_id"] = target_request_id

    if result_data != expected_result:
        raise StorageError(
            "Inconsistent persisted request result"
        )

    return (
        fingerprint,
        outcome,
        expected_result,
        original_index,
    )


def _read_request(
    db: sqlite3.Connection,
    entry: LogEntry,
) -> ReadResult:
    """Retrieve the durable outcome of a booking request."""

    request_id, target_request_id = _parse_read_payload(
        entry.command,
        "target_request_id",
    )

    stored = load_request_result(
        db,
        target_request_id,
        entry.index,
    )

    if stored is None:
        return (
            request_id,
            "REQUEST_NOT_FOUND",
            {
                "request_id": target_request_id,
                "outcome": "REQUEST_NOT_FOUND",
            },
            entry.index,
        )

    _, outcome, result_data, original_index = stored

    return (
        request_id,
        outcome,
        result_data,
        original_index,
    )


def evaluate_read(
    db: sqlite3.Connection,
    entry: LogEntry,
) -> ReadResult:
    """Evaluate a read inside the caller's application transaction."""

    if not db.in_transaction:
        raise StorageError(
            "Read application requires an active transaction"
        )

    if entry.command.type == CommandType.READ_SEATS:
        return _read_seats(db, entry)

    if entry.command.type == CommandType.READ_REQUEST:
        return _read_request(db, entry)

    raise StorageError(
        f"Unsupported read command type: {entry.command.type.value}"
    )
