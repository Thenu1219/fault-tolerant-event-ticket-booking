"""Deterministic application of committed Raft log entries."""

import hashlib
import json
import sqlite3

from pydantic import JsonValue, ValidationError

from src.common.schemas import (
    BookingRequest,
    Command,
    CommandType,
    LogEntry,
)
from src.replication.commands import (
    parse_booking_request,
    validate_command,
)
from src.replication.storage import SQLiteStore, StorageError

from dataclasses import dataclass

from src.replication.reads import (
    evaluate_read,
    load_request_result,
)

@dataclass(frozen=True)
class AppliedResult:
    """Outcome of a successfully applied Raft log entry."""

    log_index: int
    log_term: int
    request_id: str
    outcome_code: str
    result_data: dict[str, JsonValue]
    original_applied_index: int
    replayed: bool

class BookingStateMachine:
    """Apply committed commands to the local booking database."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Use the caller-owned, initialized SQLite connection."""

        self._db = db
        self._store = SQLiteStore(db)

    @staticmethod
    def _validate_target(commit_index: int) -> None:
        """Validate the requested application index."""

        if type(commit_index) is not int or not (
            0 <= commit_index <= 2**63 - 1
        ):
            raise ValueError(
                "Application index must be a valid "
                "non-negative SQLite integer"
            )

    def _read_entry(self, index: int) -> LogEntry:
        """Read and validate one persisted Raft log entry."""

        try:
            row = self._db.execute(
                """
                SELECT log_index, term, command_json
                FROM raft_log
                WHERE log_index = ?
                """,
                (index,),
            ).fetchone()

        except sqlite3.Error as exc:
            raise StorageError(
                f"Failed to read log entry {index}"
            ) from exc

        if row is None:
            raise StorageError(
                f"Required log entry {index} is missing"
            )

        log_index, term, command_json = row

        if type(log_index) is not int or log_index != index:
            raise StorageError("Invalid persisted log index")

        if type(term) is not int or not 1 <= term <= 2**63 - 1:
            raise StorageError("Invalid persisted log term")

        try:
            command = Command.model_validate_json(
                command_json,
                strict=True,
                extra="forbid",
            )

            return LogEntry(
                index=log_index,
                term=term,
                command=command,
            )

        except (ValidationError, ValueError) as exc:
            raise StorageError(
                f"Invalid persisted log entry {index}"
            ) from exc

    def apply_through(
        self,
        commit_index: int,
    ) -> list[AppliedResult]:
        """Apply committed log entries in ascending index order."""

        self._validate_target(commit_index)

        if self._db.in_transaction:
            raise StorageError(
                "State application requires an independent transaction"
            )

        snapshot = self._store.load()

        if commit_index > snapshot.commit_index:
            raise ValueError(
                "Application target exceeds durable commit index"
            )

        if commit_index <= snapshot.last_applied:
            return []

        results: list[AppliedResult] = []

        for index in range(
            snapshot.last_applied + 1,
            commit_index + 1,
        ):
            result: AppliedResult | None = None

            try:
                self._db.execute("BEGIN IMMEDIATE")

                try:
                    entry = self._read_entry(index)

                    if entry.term > snapshot.current_term:
                        raise StorageError(
                            "Log entry term exceeds current Raft term"
                        )

                    if entry.command.type == CommandType.BOOK:
                        (
                            request_id,
                            outcome,
                            result_data,
                            original_index,
                            replayed,
                        ) = self._apply_booking(entry)

                        result = AppliedResult(
                            log_index=entry.index,
                            log_term=entry.term,
                            request_id=request_id,
                            outcome_code=outcome,
                            result_data=result_data,
                            original_applied_index=original_index,
                            replayed=replayed,
                        )

                    elif entry.command.type in (
                        CommandType.READ_SEATS,
                        CommandType.READ_REQUEST,
                    ):
                        (
                            request_id,
                            outcome,
                            result_data,
                            original_index,
                        ) = evaluate_read(self._db, entry)

                        result = AppliedResult(
                            log_index=entry.index,
                            log_term=entry.term,
                            request_id=request_id,
                            outcome_code=outcome,
                            result_data=result_data,
                            original_applied_index=original_index,
                            replayed=False,
                        )

                    elif entry.command.type == CommandType.NOOP:
                        try:
                            validate_command(entry.command)

                        except ValueError as exc:
                            raise StorageError(str(exc)) from exc

                    else:
                        raise StorageError(
                            "Unsupported command type: "
                            f"{entry.command.type.value}"
                        )

                    cursor = self._db.execute(
                        """
                        UPDATE state_metadata
                        SET last_applied = ?
                        WHERE singleton = 1
                          AND last_applied = ?
                        """,
                        (index, index - 1),
                    )

                    if cursor.rowcount != 1:
                        raise StorageError(
                            "Applied index update failed"
                        )

                    self._db.execute("COMMIT")

                except BaseException:
                    if self._db.in_transaction:
                        self._db.execute("ROLLBACK")
                    raise

            except sqlite3.Error as exc:
                raise StorageError(
                    f"Failed to apply log entry {index}"
                ) from exc

            if result is not None:
                results.append(result)

        return results

    @staticmethod
    def _parse_booking_request(command: Command) -> BookingRequest:
        """Validate the business payload of a BOOK command."""

        try:
            return parse_booking_request(command)

        except ValueError as exc:
            raise StorageError(str(exc)) from exc

    @staticmethod
    def _fingerprint(request: BookingRequest) -> str:
        """Generate a deterministic fingerprint of booking data."""

        business_payload = {
            "client_id": request.client_id,
            "event_id": request.event_id,
            "seat_id": request.seat_id,
        }

        canonical_json = json.dumps(
            business_payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )

        return hashlib.sha256(
            canonical_json.encode("utf-8")
        ).hexdigest()

    def _apply_new_booking(
        self,
        request: BookingRequest,
    ) -> tuple[str, dict[str, str]]:
        """Apply a new booking within an existing transaction."""

        if not self._db.in_transaction:
            raise StorageError(
                "Booking application requires an active transaction"
            )

        event_exists = self._db.execute(
            """
            SELECT 1
            FROM events
            WHERE event_id = ?
            """,
            (request.event_id,),
        ).fetchone()

        if event_exists is None:
            outcome = "EVENT_NOT_FOUND"

        else:
            seat_exists = self._db.execute(
                """
                SELECT 1
                FROM seats
                WHERE event_id = ?
                  AND seat_id = ?
                """,
                (request.event_id, request.seat_id),
            ).fetchone()

            if seat_exists is None:
                outcome = "SEAT_NOT_FOUND"

            else:
                existing_booking = self._db.execute(
                    """
                    SELECT 1
                    FROM bookings
                    WHERE event_id = ?
                      AND seat_id = ?
                    """,
                    (request.event_id, request.seat_id),
                ).fetchone()

                if existing_booking is not None:
                    outcome = "SEAT_ALREADY_BOOKED"

                else:
                    self._db.execute(
                        """
                        INSERT INTO bookings (
                            booking_id,
                            event_id,
                            seat_id,
                            client_id,
                            request_id
                        )
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            request.request_id,
                            request.event_id,
                            request.seat_id,
                            request.client_id,
                            request.request_id,
                        ),
                    )

                    outcome = "CONFIRMED"

        result_data = {
            "request_id": request.request_id,
            "outcome": outcome,
        }

        if outcome == "CONFIRMED":
            result_data["booking_id"] = request.request_id

        return outcome, result_data

    def _apply_booking(
        self,
        entry: LogEntry,
    ) -> tuple[str, str, dict[str, str], int, bool]:
        """Apply or replay a booking within an active transaction."""

        if not self._db.in_transaction:
            raise StorageError(
                "Booking application requires an active transaction"
            )

        request = self._parse_booking_request(entry.command)
        fingerprint = self._fingerprint(request)

        existing = load_request_result(
            self._db,
            request.request_id,
            entry.index,
        )

        if existing is not None:
            (
                stored_fingerprint,
                stored_outcome,
                result_data,
                original_index,
            ) = existing

            if stored_fingerprint != fingerprint:
                return (
                    request.request_id,
                    "ID_REUSE",
                    {
                        "request_id": request.request_id,
                        "outcome": "ID_REUSE",
                    },
                    original_index,
                    False,
                )

            return (
                request.request_id,
                stored_outcome,
                result_data,
                original_index,
                True,
            )

        outcome, result_data = self._apply_new_booking(
            request
        )

        result_json = json.dumps(
            result_data,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )

        self._db.execute(
            """
            INSERT INTO request_results (
                request_id,
                payload_fingerprint,
                outcome_code,
                result_json,
                applied_index
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                request.request_id,
                fingerprint,
                outcome,
                result_json,
                entry.index,
            ),
        )

        return (
            request.request_id,
            outcome,
            result_data,
            entry.index,
            False,
        )
