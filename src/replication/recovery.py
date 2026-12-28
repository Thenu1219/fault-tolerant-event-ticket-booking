"""Local validation and replay of durable committed state."""

import sqlite3
import hashlib
import json

from src.common.schemas import (
    BookingRequest,
    CommandType,
    LogEntry,
)
from src.replication.commands import (
    parse_booking_request,
    validate_command,
)
from src.replication.reads import load_request_result
from src.replication.schema import (
    REQUIRED_TABLES,
    SCHEMA_VERSION,
    SEED_EVENT_ID,
    SEED_EVENT_NAME,
    SEED_SEAT_COUNT,
)
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import (
    SQLiteStore,
    StorageError,
    StorageSnapshot,
)


def _validate_database(db: sqlite3.Connection) -> None:
    """Check required schema, metadata and SQLite integrity."""

    tables = {
        row[0]
        for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )
    }

    if not REQUIRED_TABLES.issubset(tables):
        raise StorageError(
            "Recovery requires an initialized database"
        )

    for table in (
        "raft_metadata",
        "state_metadata",
        "clock_metadata",
    ):
        rows = [
            tuple(row)
            for row in db.execute(
                f"SELECT singleton FROM {table}"
            )
        ]

        if rows != [(1,)]:
            raise StorageError(
                f"Invalid singleton metadata in {table}"
            )

    version = db.execute(
        """
        SELECT schema_version
        FROM state_metadata
        WHERE singleton = 1
        """
    ).fetchone()

    if version is None or version[0] != SCHEMA_VERSION:
        raise StorageError("Unsupported database schema version")

    integrity = [
        row[0]
        for row in db.execute("PRAGMA integrity_check")
    ]

    if integrity != ["ok"]:
        raise StorageError("SQLite integrity check failed")

    if db.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
        raise StorageError(
            "Recovery requires foreign key enforcement"
        )

    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise StorageError("SQLite foreign key check failed")


def _validate_seed(db: sqlite3.Connection) -> None:
    """Reject missing, altered or unexpected deterministic seed rows."""

    events = {
        tuple(row)
        for row in db.execute(
            "SELECT event_id, name FROM events"
        )
    }

    if events != {(SEED_EVENT_ID, SEED_EVENT_NAME)}:
        raise StorageError("Invalid seeded event data")

    seats = {
        tuple(row)
        for row in db.execute(
            "SELECT event_id, seat_id FROM seats"
        )
    }

    expected_seats = {
        (SEED_EVENT_ID, f"A{number:02d}")
        for number in range(1, SEED_SEAT_COUNT + 1)
    }

    if seats != expected_seats:
        raise StorageError("Invalid seeded seat data")


def _validate_log(
    store: SQLiteStore,
    snapshot: StorageSnapshot,
) -> list[LogEntry]:
    """Validate the entire durable log, including uncommitted entries."""

    entries = store.entries_from(1)

    if len(entries) != snapshot.last_log_index:
        raise StorageError("Durable Raft log is not contiguous")

    previous_term = 0

    for expected_index, entry in enumerate(entries, start=1):
        if entry.index != expected_index:
            raise StorageError("Durable Raft log is not contiguous")

        if not 1 <= entry.term <= snapshot.current_term:
            raise StorageError("Invalid durable log term")

        if entry.term < previous_term:
            raise StorageError(
                "Durable log terms must be non-decreasing"
            )

        try:
            validate_command(entry.command)

        except ValueError as exc:
            raise StorageError(
                f"Invalid durable command at index {entry.index}"
            ) from exc

        previous_term = entry.term

    if previous_term != snapshot.last_log_term:
        raise StorageError("Inconsistent durable last log term")

    return entries


def _validate_business_state(
    db: sqlite3.Connection,
    entries: list[LogEntry],
    last_applied: int,
) -> None:
    """Check original booking outcomes against the applied log prefix."""

    first_requests: dict[str, tuple[int, BookingRequest]] = {}

    for entry in entries:
        if entry.index > last_applied:
            break

        if entry.command.type == CommandType.BOOK:
            request = parse_booking_request(entry.command)

            first_requests.setdefault(
                request.request_id,
                (entry.index, request),
            )

    result_ids = {
        row[0]
        for row in db.execute(
            "SELECT request_id FROM request_results"
        )
    }

    if result_ids != set(first_requests):
        raise StorageError(
            "Inconsistent durable booking result IDs"
        )

    valid_seats = {
        tuple(row)
        for row in db.execute(
            "SELECT event_id, seat_id FROM seats"
        )
    }

    confirmed_seats: set[tuple[str, str]] = set()
    expected_bookings = set()

    for request_id, (index, request) in first_requests.items():
        stored = load_request_result(
            db,
            request_id,
            last_applied + 1,
        )

        if stored is None:
            raise StorageError("Missing durable booking result")

        fingerprint, outcome, _, original_index = stored

        if original_index != index:
            raise StorageError(
                "Inconsistent original application index"
            )

        if fingerprint != BookingStateMachine._fingerprint(request):
            raise StorageError("Inconsistent booking fingerprint")

        seat = (request.event_id, request.seat_id)

        # Check the original outcome against the verified seed and the
        # earlier confirmed requests in applied-log order.
        if request.event_id != SEED_EVENT_ID:
            expected_outcome = "EVENT_NOT_FOUND"
        elif seat not in valid_seats:
            expected_outcome = "SEAT_NOT_FOUND"
        elif seat in confirmed_seats:
            expected_outcome = "SEAT_ALREADY_BOOKED"
        else:
            expected_outcome = "CONFIRMED"

        if outcome != expected_outcome:
            raise StorageError(
                f"Inconsistent booking outcome at index {index}"
            )

        if outcome == "CONFIRMED":
            confirmed_seats.add(seat)
            expected_bookings.add(
                (
                    request_id,
                    request.event_id,
                    request.seat_id,
                    request.client_id,
                    request_id,
                )
            )

    actual_bookings = {
        tuple(row)
        for row in db.execute(
            """
            SELECT
                booking_id,
                event_id,
                seat_id,
                client_id,
                request_id
            FROM bookings
            """
        )
    }

    if actual_bookings != expected_bookings:
        raise StorageError(
            "Inconsistent durable booking records"
        )


def restore_and_replay(db: sqlite3.Connection) -> StorageSnapshot:
    """Validate local durable state and replay only committed entries."""

    try:
        if db.in_transaction:
            raise StorageError(
                "Recovery requires an idle connection"
            )

        _validate_database(db)
        _validate_seed(db)

        store = SQLiteStore(db)
        snapshot = store.load()
        store.load_clock()

        entries = _validate_log(store, snapshot)

        _validate_business_state(
            db,
            entries,
            snapshot.last_applied,
        )

        BookingStateMachine(db).apply_through(
            snapshot.commit_index
        )

        restored = store.load()

        if (
            restored.commit_index != snapshot.commit_index
            or restored.last_applied != restored.commit_index
        ):
            raise StorageError(
                "Recovery did not reach durable commit index"
            )

        return restored

    except (sqlite3.Error, ValueError, TypeError) as exc:
        raise StorageError(
            "Failed to restore durable state"
        ) from exc


def state_digest(db: sqlite3.Connection) -> str:
    """Hash canonical replicated business state without modifying the database.

    The caller must serialize access and compare digests only at the
    same applied log index.
    """

    try:
        events = [
            tuple(row)
            for row in db.execute(
                """
                SELECT event_id, name
                FROM events
                ORDER BY event_id COLLATE BINARY
                """
            )
        ]

        seats = [
            tuple(row)
            for row in db.execute(
                """
                SELECT event_id, seat_id
                FROM seats
                ORDER BY
                    event_id COLLATE BINARY,
                    seat_id COLLATE BINARY
                """
            )
        ]

        bookings = [
            tuple(row)
            for row in db.execute(
                """
                SELECT
                    booking_id,
                    event_id,
                    seat_id,
                    client_id,
                    request_id
                FROM bookings
                ORDER BY booking_id COLLATE BINARY
                """
            )
        ]

        request_results = [
            (
                request_id,
                fingerprint,
                outcome,
                json.loads(result_json),
                applied_index,
            )
            for (
                request_id,
                fingerprint,
                outcome,
                result_json,
                applied_index,
            ) in db.execute(
                """
                SELECT
                    request_id,
                    payload_fingerprint,
                    outcome_code,
                    result_json,
                    applied_index
                FROM request_results
                ORDER BY request_id COLLATE BINARY
                """
            )
        ]

        canonical = json.dumps(
            {
                "events": events,
                "seats": seats,
                "bookings": bookings,
                "request_results": request_results,
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )

        return hashlib.sha256(
            canonical.encode("utf-8")
        ).hexdigest()

    except (sqlite3.Error, ValueError, TypeError) as exc:
        raise StorageError(
            "Failed to compute replicated state digest"
        ) from exc
