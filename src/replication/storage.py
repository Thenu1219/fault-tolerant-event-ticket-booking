"""Durable Raft metadata, log and Lamport clock storage."""

import json
import sqlite3
from dataclasses import dataclass

from pydantic import ValidationError

from src.common.schemas import Command, LogEntry
from src.replication.commands import require_raw_fields, validate_command


class StorageError(RuntimeError):
    """Raised when a durable storage operation fails."""


@dataclass(frozen=True, slots=True)
class StorageSnapshot:
    """Immutable snapshot of persistent Raft state."""

    current_term: int
    voted_for: str | None
    commit_index: int
    last_applied: int
    last_log_index: int
    last_log_term: int


class SQLiteStore:
    """Storage adapter for an initialized SQLite database."""

    def __init__(self, db: sqlite3.Connection) -> None:
        """Use a caller-owned, initialized SQLite connection.

        Write operations require an idle connection.
        The caller must serialize access to a shared connection.
        """
        self._db = db

    def load(self) -> StorageSnapshot:
        """Load and validate the durable Raft state."""
        try:
            row = self._db.execute(
                """
                SELECT
                    rm.current_term,
                    rm.voted_for,
                    rm.commit_index,
                    sm.last_applied,
                    COALESCE(rl.log_index, 0),
                    COALESCE(rl.term, 0)
                FROM raft_metadata AS rm
                CROSS JOIN state_metadata AS sm
                LEFT JOIN raft_log AS rl
                    ON rl.log_index = (
                        SELECT MAX(log_index)
                        FROM raft_log
                    )
                WHERE rm.singleton = 1
                    AND sm.singleton = 1
                """
            ).fetchone()

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to load Raft metadata"
            ) from exc

        if row is None:
            raise StorageError(
                "Required Raft metadata is missing"
            )

        snapshot = StorageSnapshot(*row)

        numeric_fields = (
            snapshot.current_term,
            snapshot.commit_index,
            snapshot.last_applied,
            snapshot.last_log_index,
            snapshot.last_log_term,
        )

        if any(
            type(value) is not int or value < 0
            for value in numeric_fields
        ):
            raise StorageError(
                "Invalid numeric Raft metadata"
            )

        if snapshot.voted_for is not None and (
            not isinstance(snapshot.voted_for, str)
            or not snapshot.voted_for.strip()
        ):
            raise StorageError(
                "Invalid persisted vote"
            )

        if not (
            0 <= snapshot.last_applied
            <= snapshot.commit_index
            <= snapshot.last_log_index
        ):
            raise StorageError(
                "Invalid Raft progress indices"
            )

        return snapshot

    def persist_term_vote(
        self,
        term: int,
        voted_for: str | None,
    ) -> None:
        """Atomically persist a valid Raft term and vote."""

        if type(term) is not int or not (
            0 <= term <= 2**63 - 1
        ):
            raise ValueError(
                "Term must be a valid non-negative SQLite integer"
            )

        if voted_for is not None and (
            not isinstance(voted_for, str)
            or not voted_for.strip()
        ):
            raise ValueError(
                "Vote must be None or a non-empty node identifier"
            )

        if self._db.in_transaction:
            raise StorageError(
                "Storage operation requires an independent transaction"
            )

        try:
            self._db.execute("BEGIN IMMEDIATE")

            try:
                current = self.load()

                if term < current.current_term:
                    raise ValueError(
                        "Current term cannot regress"
                    )

                if (
                    term == current.current_term
                    and current.voted_for is not None
                    and voted_for != current.voted_for
                ):
                    raise ValueError(
                        "Cannot change or clear an existing "
                        "vote in the same term"
                    )

                if (
                    term != current.current_term
                    or voted_for != current.voted_for
                ):
                    cursor = self._db.execute(
                        """
                        UPDATE raft_metadata
                        SET current_term = ?,
                            voted_for = ?
                        WHERE singleton = 1
                        """,
                        (term, voted_for),
                    )

                    if cursor.rowcount != 1:
                        raise StorageError(
                            "Raft metadata update failed"
                        )

                self._db.execute("COMMIT")

            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to persist Raft term and vote"
            ) from exc

    def load_clock(self) -> int:
        """Load and validate the durable Lamport counter."""
        try:
            row = self._db.execute(
                """
                SELECT lamport
                FROM clock_metadata
                WHERE singleton = 1
                """
            ).fetchone()

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to load logical clock"
            ) from exc

        if row is None:
            raise StorageError(
                "Required clock metadata is missing"
            )

        value = row[0]

        if type(value) is not int or value < 0:
            raise StorageError(
                "Invalid persisted logical clock"
            )

        return value

    def persist_clock(self, value: int) -> None:
        """Atomically persist a non-regressing Lamport counter."""

        if type(value) is not int or not (
            0 <= value <= 2**63 - 1
        ):
            raise ValueError(
                "Clock must be a valid non-negative SQLite integer"
            )

        if self._db.in_transaction:
            raise StorageError(
                "Storage operation requires an independent transaction"
            )

        try:
            self._db.execute("BEGIN IMMEDIATE")

            try:
                current = self.load_clock()

                if value < current:
                    raise ValueError(
                        "Logical clock cannot regress"
                    )

                if value != current:
                    cursor = self._db.execute(
                        """
                        UPDATE clock_metadata
                        SET lamport = ?
                        WHERE singleton = 1
                        """,
                        (value,),
                    )

                    if cursor.rowcount != 1:
                        raise StorageError(
                            "Clock metadata update failed"
                        )

                self._db.execute("COMMIT")

            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to persist logical clock"
            ) from exc

    @staticmethod
    def _validate_log_integer(
        value: int,
        name: str,
        minimum: int = 0,
    ) -> None:
        """Validate an integer used in Raft log operations."""

        if type(value) is not int or not (
            minimum <= value <= 2**63 - 1
        ):
            raise ValueError(
                f"{name} must be a valid SQLite integer "
                f"greater than or equal to {minimum}"
            )

    def term_at(self, index: int) -> int | None:
        """Return the term stored at a particular log index."""

        self._validate_log_integer(index, "Log index")

        if index == 0:
            return 0

        try:
            row = self._db.execute(
                """
                SELECT term
                FROM raft_log
                WHERE log_index = ?
                """,
                (index,),
            ).fetchone()

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to read Raft log term"
            ) from exc

        if row is None:
            return None

        term = row[0]

        if type(term) is not int or not (
            1 <= term <= 2**63 - 1
        ):
            raise StorageError(
                "Invalid persisted Raft log term"
            )

        return term

    def entries_from(
        self,
        start_index: int,
    ) -> list[LogEntry]:
        """Return ordered log entries from a positive index."""

        self._validate_log_integer(
            start_index,
            "Start index",
            minimum=1,
        )

        try:
            rows = self._db.execute(
                """
                SELECT log_index, term, command_json
                FROM raft_log
                WHERE log_index >= ?
                ORDER BY log_index ASC
                """,
                (start_index,),
            ).fetchall()

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to read Raft log entries"
            ) from exc

        entries: list[LogEntry] = []

        for index, term, command_json in rows:
            try:
                self._validate_log_integer(
                    index, "Stored log index", minimum=1
                )

                self._validate_log_integer(
                    term, "Stored log term", minimum=1
                )

                command = Command.model_validate_json(
                    command_json,
                    strict=True,
                    extra="forbid",
                )

                entry = LogEntry(
                    index=index,
                    term=term,
                    command=command,
                )

            except (ValidationError, ValueError) as exc:
                raise StorageError(
                    "Invalid persisted Raft log entry"
                ) from exc

            entries.append(entry)

        return entries

    @staticmethod
    def _serialize_command(command: Command) -> str:
        """Serialize a command consistently for durable storage."""

        return json.dumps(
            command.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )

    def append_or_replace(
        self,
        prev_index: int,
        prev_term: int,
        entries: list[LogEntry],
    ) -> bool:
        """Atomically append entries or replace a conflicting suffix."""

        self._validate_log_integer(
            prev_index, "Previous log index"
        )

        self._validate_log_integer(
            prev_term, "Previous log term"
        )

        if not isinstance(entries, list):
            raise ValueError("Entries must be a list")

        prepared_entries: list[tuple[int, int, str]] = []

        expected_index = prev_index + 1

        for entry in entries:
            if not isinstance(entry, LogEntry):
                raise ValueError("Invalid log entry")

            try:
                require_raw_fields(entry, LogEntry)
                validate_command(entry.command)
                self._validate_log_integer(
                    entry.index, "Log entry index", minimum=1
                )

                self._validate_log_integer(
                    entry.term, "Log entry term", minimum=1
                )

                validated = LogEntry.model_validate(
                    entry.model_dump(
                        mode="python",
                        warnings="error",
                    ),
                    strict=True,
                    extra="forbid",
                )

                validate_command(validated.command)

                command_json = self._serialize_command(
                    validated.command
                )

            except (
                ValidationError,
                ValueError,
                TypeError,
                AttributeError,
            ) as exc:
                raise ValueError("Invalid log entry") from exc

            if validated.index != expected_index:
                raise ValueError(
                    "Incoming log indices must be contiguous"
                )

            prepared_entries.append(
                (
                    validated.index,
                    validated.term,
                    command_json,
                )
            )

            expected_index += 1

        if self._db.in_transaction:
            raise StorageError(
                "Storage operation requires an independent transaction"
            )

        try:
            self._db.execute("BEGIN IMMEDIATE")

            try:
                current = self.load()

                if self.term_at(prev_index) != prev_term:
                    self._db.execute("ROLLBACK")
                    return False

                previous_term = prev_term

                for _, entry_term, _ in prepared_entries:
                    if entry_term > current.current_term:
                        raise ValueError(
                            "Log entry term exceeds current Raft term"
                        )

                    if entry_term < previous_term:
                        raise ValueError(
                            "Incoming log terms must be non-decreasing"
                        )

                    previous_term = entry_term

                insert_from = len(prepared_entries)

                for position, incoming in enumerate(
                    prepared_entries
                ):
                    index, term, command_json = incoming

                    existing = self._db.execute(
                        """
                        SELECT term, command_json
                        FROM raft_log
                        WHERE log_index = ?
                        """,
                        (index,),
                    ).fetchone()

                    if existing is None:
                        if index <= current.last_log_index:
                            raise StorageError(
                                "Unexpected gap in persisted Raft log"
                            )

                        insert_from = position
                        break

                    existing_term, existing_json = existing

                    if type(existing_term) is not int or not (
                        1 <= existing_term <= 2**63 - 1
                    ):
                        raise StorageError(
                            "Invalid persisted Raft log term"
                        )

                    if existing_term == term:
                        try:
                            existing_command = (
                                Command.model_validate_json(
                                    existing_json,
                                    strict=True,
                                    extra="forbid",
                                )
                            )

                            normalized_json = (
                                self._serialize_command(
                                    existing_command
                                )
                            )

                        except (
                            ValidationError,
                            ValueError,
                            TypeError,
                        ) as exc:
                            raise StorageError(
                                "Invalid persisted Raft command"
                            ) from exc

                        if normalized_json != command_json:
                            raise StorageError(
                                "Different commands have the same "
                                "log index and term"
                            )

                        continue

                    if index <= current.commit_index:
                        self._db.execute("ROLLBACK")
                        return False

                    self._db.execute(
                        """
                        DELETE FROM raft_log
                        WHERE log_index >= ?
                        """,
                        (index,),
                    )

                    insert_from = position
                    break

                if insert_from < len(prepared_entries):
                    self._db.executemany(
                        """
                        INSERT INTO raft_log (
                            log_index,
                            term,
                            command_json
                        )
                        VALUES (?, ?, ?)
                        """,
                        prepared_entries[insert_from:],
                    )

                self._db.execute("COMMIT")
                return True

            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to reconcile Raft log"
            ) from exc

    def persist_commit(self, index: int) -> None:
        """Atomically persist a valid, non-regressing commit index."""

        self._validate_log_integer(
            index, "Commit index"
        )

        if self._db.in_transaction:
            raise StorageError(
                "Storage operation requires an independent transaction"
            )

        try:
            self._db.execute("BEGIN IMMEDIATE")

            try:
                current = self.load()

                if index < current.commit_index:
                    raise ValueError(
                        "Commit index cannot regress"
                    )

                if index > current.last_log_index:
                    raise ValueError(
                        "Commit index cannot exceed the last log index"
                    )

                if index < current.last_applied:
                    raise ValueError(
                        "Commit index cannot be below last applied"
                    )

                if index > current.commit_index:
                    entry_count = self._db.execute(
                        """
                        SELECT COUNT(*)
                        FROM raft_log
                        WHERE log_index BETWEEN 1 AND ?
                        """,
                        (index,),
                    ).fetchone()[0]

                    if entry_count != index:
                        raise StorageError(
                            "Cannot commit a log with missing entries"
                        )

                    self.term_at(index)

                    cursor = self._db.execute(
                        """
                        UPDATE raft_metadata
                        SET commit_index = ?
                        WHERE singleton = 1
                        """,
                        (index,),
                    )

                    if cursor.rowcount != 1:
                        raise StorageError(
                            "Commit index update failed"
                        )

                self._db.execute("COMMIT")

            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

        except sqlite3.Error as exc:
            raise StorageError(
                "Failed to persist commit index"
            ) from exc
