"""Tests for durable validation and restart recovery."""

import sqlite3
import json
from contextlib import closing

import pytest

from src.common.schemas import (
    Command,
    CommandType,
    LogEntry,
)
from src.replication.recovery import (
    restore_and_replay,
    state_digest,
)
from src.replication.schema import initialize
from src.replication.storage import (
    SQLiteStore,
    StorageError,
)
from src.replication.state_machine import BookingStateMachine


@pytest.fixture
def db(tmp_path):
    with closing(
        sqlite3.connect(tmp_path / "node.db")
    ) as connection:
        initialize(connection)
        yield connection


def make_booking_entry(
    index,
    term=1,
    request_id="req-001",
    seat_id="A01",
    event_id="event-1",
    client_id="client-001",
):
    return LogEntry(
        index=index,
        term=term,
        command=Command(
            type=CommandType.BOOK,
            payload={
                "request_id": request_id,
                "client_id": client_id,
                "event_id": event_id,
                "seat_id": seat_id,
            },
        ),
    )


def make_noop(index, term):
    return LogEntry(
        index=index,
        term=term,
        command=Command(
            type=CommandType.NOOP,
            payload={},
        ),
    )


def test_sr09_recover_fresh_database(db):
    store = SQLiteStore(db)

    before = store.load()
    changes_before = db.total_changes

    restored = restore_and_replay(db)

    assert restored == before
    assert restored.current_term == 0
    assert restored.commit_index == 0
    assert restored.last_applied == 0
    assert restored.last_log_index == 0
    assert restored.last_log_term == 0

    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_sr09_reject_uninitialized_database(tmp_path):
    with closing(
        sqlite3.connect(tmp_path / "uninitialized.db")
    ) as connection:
        with pytest.raises(
            StorageError,
            match="initialized database",
        ):
            restore_and_replay(connection)


def test_sr09_reject_active_transaction(db):
    db.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(
            StorageError,
            match="idle connection",
        ):
            restore_and_replay(db)

        assert db.in_transaction

    finally:
        db.rollback()


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param(
            "DELETE FROM seats WHERE seat_id = 'A01'",
            id="missing-seat",
        ),
        pytest.param(
            """
            UPDATE seats
            SET seat_id = 'Z01'
            WHERE seat_id = 'A01'
            """,
            id="incorrect-seat-same-count",
        ),
        pytest.param(
            """
            INSERT INTO seats (event_id, seat_id)
            VALUES ('event-1', 'A101')
            """,
            id="unexpected-seat",
        ),
        pytest.param(
            """
            UPDATE events
            SET name = 'Incorrect Event'
            WHERE event_id = 'event-1'
            """,
            id="incorrect-event-name",
        ),
        pytest.param(
            """
            INSERT INTO events (event_id, name)
            VALUES ('event-2', 'Unexpected Event')
            """,
            id="unexpected-event",
        ),
    ],
)
def test_sr15_reject_invalid_seed(db, statement):
    with db:
        db.execute(statement)

    events_before = db.execute(
        "SELECT * FROM events ORDER BY event_id"
    ).fetchall()

    seats_before = db.execute(
        "SELECT * FROM seats ORDER BY event_id, seat_id"
    ).fetchall()

    changes_before = db.total_changes

    with pytest.raises(
        StorageError,
        match="Invalid seeded",
    ):
        restore_and_replay(db)

    assert db.execute(
        "SELECT * FROM events ORDER BY event_id"
    ).fetchall() == events_before

    assert db.execute(
        "SELECT * FROM seats ORDER BY event_id, seat_id"
    ).fetchall() == seats_before

    assert db.total_changes == changes_before
    assert not db.in_transaction


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param(
            """
            UPDATE state_metadata
            SET schema_version = 999
            WHERE singleton = 1
            """,
            id="schema-version",
        ),
        pytest.param(
            "DELETE FROM clock_metadata WHERE singleton = 1",
            id="missing-clock",
        ),
        pytest.param(
            "DELETE FROM raft_metadata WHERE singleton = 1",
            id="missing-raft-metadata",
        ),
        pytest.param(
            """
            UPDATE raft_metadata
            SET commit_index = 1
            WHERE singleton = 1
            """,
            id="commit-beyond-log",
        ),
        pytest.param(
            """
            UPDATE state_metadata
            SET last_applied = 1
            WHERE singleton = 1
            """,
            id="applied-beyond-commit",
        ),
        pytest.param(
            """
            UPDATE raft_metadata
            SET voted_for = ' '
            WHERE singleton = 1
            """,
            id="invalid-persisted-vote",
        ),
    ],
)
def test_sr14_reject_invalid_metadata(db, statement):
    with db:
        db.execute(statement)

    changes_before = db.total_changes

    with pytest.raises(StorageError):
        restore_and_replay(db)

    assert db.total_changes == changes_before
    assert not db.in_transaction


@pytest.mark.parametrize(
    "statement, parameters",
    [
        pytest.param(
            "DELETE FROM raft_log WHERE log_index = 2",
            (),
            id="missing-entry",
        ),
        pytest.param(
            "UPDATE raft_log SET term = 0 WHERE log_index = 2",
            (),
            id="zero-term",
        ),
        pytest.param(
            "UPDATE raft_log SET term = 1 WHERE log_index = 3",
            (),
            id="descending-term",
        ),
        pytest.param(
            "UPDATE raft_log SET term = 4 WHERE log_index = 3",
            (),
            id="future-term",
        ),
        pytest.param(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 3
            """,
            ("not-valid-json",),
            id="invalid-json",
        ),
        *[
            pytest.param(
                """
                UPDATE raft_log
                SET command_json = ?
                WHERE log_index = 3
                """,
                (
                    Command(
                        type=command_type,
                        payload=payload,
                    ).model_dump_json(),
                ),
                id=f"invalid-{command_type.value}",
            )
            for command_type, payload in [
                (CommandType.BOOK, {}),
                (CommandType.READ_SEATS, {}),
                (CommandType.READ_REQUEST, {}),
                (CommandType.NOOP, {"unexpected": True}),
            ]
        ],
    ],
)
def test_sr13_reject_corrupt_log_before_replay(
    db,
    statement,
    parameters,
):
    store = SQLiteStore(db)

    store.persist_term_vote(3, None)

    entries = [
        make_booking_entry(1),
        make_noop(2, 2),
        make_noop(3, 3),
    ]

    assert store.append_or_replace(
        0, 0, entries
    )

    store.persist_commit(1)

    # Simulate durable corruption after a valid append.
    with db:
        db.execute(statement, parameters)

    snapshot_before = store.load()

    rows_before = db.execute(
        """
        SELECT log_index, term, command_json
        FROM raft_log
        ORDER BY log_index
        """
    ).fetchall()

    changes_before = db.total_changes

    with pytest.raises(StorageError):
        restore_and_replay(db)

    assert store.load() == snapshot_before
    assert store.load().last_applied == 0

    assert db.execute(
        """
        SELECT log_index, term, command_json
        FROM raft_log
        ORDER BY log_index
        """
    ).fetchall() == rows_before

    assert db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0] == 0

    assert db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0] == 0

    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_recovery_rejects_foreign_key_corruption(db):
    # Disable enforcement only to simulate persisted corruption.
    db.execute("PRAGMA foreign_keys = OFF")

    with db:
        db.execute(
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
                "invalid-booking",
                "missing-event",
                "A01",
                "client-001",
                "invalid-request",
            ),
        )

    db.execute("PRAGMA foreign_keys = ON")

    changes_before = db.total_changes

    with pytest.raises(
        StorageError,
        match="foreign key check failed",
    ):
        restore_and_replay(db)

    assert db.total_changes == changes_before
    assert not db.in_transaction


# FTB-018: Restart and committed recovery verification
def read_booking_rows(db):
    return db.execute(
        """
        SELECT
            booking_id,
            event_id,
            seat_id,
            client_id,
            request_id
        FROM bookings
        ORDER BY booking_id
        """
    ).fetchall()


def read_result_rows(db):
    return db.execute(
        """
        SELECT
            request_id,
            payload_fingerprint,
            outcome_code,
            result_json,
            applied_index
        FROM request_results
        ORDER BY request_id
        """
    ).fetchall()


# Restart already-applied state
def test_sr10_restart_already_applied_state(tmp_path):
    path = tmp_path / "restart-applied.db"

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        entries = [
            make_booking_entry(1),
        ]

        assert store.append_or_replace(0, 0, entries)

        store.persist_commit(1)

        BookingStateMachine(connection).apply_through(1)

        snapshot_before = store.load()
        bookings_before = read_booking_rows(connection)
        results_before = read_result_rows(connection)

    # Open a new connection to the same durable database.
    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        changes_before = connection.total_changes

        restored = restore_and_replay(connection)

        assert restored == snapshot_before
        assert restored.commit_index == 1
        assert restored.last_applied == 1

        assert read_booking_rows(connection) == bookings_before
        assert read_result_rows(connection) == results_before

        assert len(bookings_before) == 1
        assert len(results_before) == 1

        assert connection.total_changes == changes_before

        assert restore_and_replay(connection) == restored
        assert connection.total_changes == changes_before

        assert not connection.in_transaction


# Replay committed but unapplied entries
def test_sr11_restart_replays_committed_entries(tmp_path):
    path = tmp_path / "committed-pending.db"

    entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A02",
        ),
        make_noop(3, term=1),
    ]

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        assert store.append_or_replace(0, 0, entries)

        store.persist_commit(3)

        BookingStateMachine(connection).apply_through(1)

        assert store.load().last_applied == 1
        assert store.load().commit_index == 3

        assert len(read_booking_rows(connection)) == 1

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        restored = restore_and_replay(connection)

        assert restored.commit_index == 3
        assert restored.last_applied == 3
        assert restored.last_log_index == 3

        assert SQLiteStore(connection).entries_from(1) == entries

        assert len(read_booking_rows(connection)) == 2

        results = read_result_rows(connection)

        assert len(results) == 2

        assert [
            (row[0], row[2], row[4])
            for row in results
        ] == [
            ("req-001", "CONFIRMED", 1),
            ("req-002", "CONFIRMED", 2),
        ]

        changes_before = connection.total_changes

        assert restore_and_replay(connection) == restored
        assert connection.total_changes == changes_before

        assert not connection.in_transaction


# Preserve uncommitted log suffix
def test_sr12_restart_preserves_uncommitted_suffix(tmp_path):
    path = tmp_path / "uncommitted-suffix.db"

    entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A02",
        ),
        make_booking_entry(
            3,
            request_id="req-003",
            seat_id="A03",
        ),
    ]

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        assert store.append_or_replace(0, 0, entries)

        store.persist_commit(1)

        assert store.load().last_applied == 0

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        restored = restore_and_replay(connection)

        assert restored.commit_index == 1
        assert restored.last_applied == 1
        assert restored.last_log_index == 3

        assert SQLiteStore(connection).entries_from(1) == entries

        bookings = read_booking_rows(connection)
        results = read_result_rows(connection)

        assert len(bookings) == 1
        assert bookings[0][4] == "req-001"

        assert len(results) == 1
        assert results[0][0] == "req-001"

        changes_before = connection.total_changes

        assert restore_and_replay(connection) == restored
        assert connection.total_changes == changes_before

        assert not connection.in_transaction


# Idempotency after actual restart
@pytest.mark.parametrize(
    "seat_id, expected_outcome, expected_replayed",
    [
        ("A01", "CONFIRMED", True),
        ("A02", "ID_REUSE", False),
    ],
)
def test_sr19_booking_idempotency_after_restart(
    tmp_path,
    seat_id,
    expected_outcome,
    expected_replayed,
):
    path = tmp_path / "restart-idempotency.db"

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        assert store.append_or_replace(
            0,
            0,
            [make_booking_entry(1)],
        )

        store.persist_commit(1)

        BookingStateMachine(connection).apply_through(1)

        original_bookings = read_booking_rows(connection)
        original_results = read_result_rows(connection)

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        restored = restore_and_replay(connection)

        assert restored.last_applied == 1

        store = SQLiteStore(connection)
        store.persist_term_vote(2, None)

        repeated_entry = make_booking_entry(
            2,
            request_id="req-001",
            seat_id=seat_id,
            term=2,
        )

        assert store.append_or_replace(
            1,
            1,
            [repeated_entry],
        )

        store.persist_commit(2)

        results = BookingStateMachine(
            connection
        ).apply_through(2)

        assert len(results) == 1

        result = results[0]

        assert result.outcome_code == expected_outcome
        assert result.replayed is expected_replayed
        assert result.original_applied_index == 1

        assert read_booking_rows(connection) == original_bookings
        assert read_result_rows(connection) == original_results

        assert store.load().last_applied == 2

        changes_before = connection.total_changes

        assert restore_and_replay(connection).last_applied == 2

        assert connection.total_changes == changes_before


# Recovery transaction failure
@pytest.mark.parametrize(
    "failure",
    [
        pytest.param((sqlite3.SQLITE_INSERT, "request_results", None),
                     id="result-insert-failure"),
        pytest.param((sqlite3.SQLITE_UPDATE, "state_metadata", "last_applied"),
                     id="applied-index-failure"),
    ],
)
def test_sr20_recovery_failure_rolls_back_only_failing_entry(
    tmp_path,
    failure,
    monkeypatch,
):
    path = tmp_path / "recovery-failure.db"

    entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A02",
        ),
        make_booking_entry(
            3,
            request_id="req-003",
            seat_id="A03",
        ),
    ]

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        assert store.append_or_replace(0, 0, entries)

        store.persist_commit(3)

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        store = SQLiteStore(connection)
        read_entry = BookingStateMachine._read_entry
        denied = []

        def authorizer(action, table, column, database, source):
            if (action, table, column) == failure:
                denied.append(failure)
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        def arm_second_entry(machine, index):
            # Keep the schema canonical. Inject a real SQLite failure only
            # during the second committed entry, after the read-only audit.
            if index == 2:
                connection.set_authorizer(authorizer)
            return read_entry(machine, index)

        with monkeypatch.context() as patch:
            patch.setattr(BookingStateMachine, "_read_entry", arm_second_entry)
            try:
                with pytest.raises(StorageError):
                    restore_and_replay(connection)
            finally:
                connection.set_authorizer(None)
        assert denied == [failure]

        snapshot = store.load()

        assert snapshot.commit_index == 3
        assert snapshot.last_applied == 1
        assert snapshot.last_log_index == 3

        assert store.entries_from(1) == entries

        bookings = read_booking_rows(connection)
        results = read_result_rows(connection)

        assert len(bookings) == 1
        assert bookings[0][4] == "req-001"

        assert len(results) == 1
        assert results[0][0] == "req-001"
        assert results[0][4] == 1

        assert not connection.in_transaction

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)

        restored = restore_and_replay(connection)

        assert restored.commit_index == 3
        assert restored.last_applied == 3
        assert restored.last_log_index == 3

        assert len(read_booking_rows(connection)) == 3
        assert len(read_result_rows(connection)) == 3

        assert SQLiteStore(connection).entries_from(1) == entries

        assert not connection.in_transaction


# Test durable business-state corruption
@pytest.mark.parametrize(
    "statement",
    [
        pytest.param(
            """
            DELETE FROM request_results
            WHERE request_id = 'req-001'
            """,
            id="missing-result",
        ),
        pytest.param(
            """
            INSERT INTO request_results
            SELECT
                'unexpected-request',
                payload_fingerprint,
                outcome_code,
                result_json,
                applied_index
            FROM request_results
            WHERE request_id = 'req-001'
            """,
            id="unexpected-result",
        ),
        pytest.param(
            """
            UPDATE request_results
            SET applied_index = 0
            WHERE request_id = 'req-001'
            """,
            id="invalid-original-index",
        ),
        pytest.param(
            """
            UPDATE request_results
            SET applied_index = 2
            WHERE request_id = 'req-001'
            """,
            id="inconsistent-original-index",
        ),
        pytest.param(
            f"""
            UPDATE request_results
            SET payload_fingerprint = '{"a" * 64}'
            WHERE request_id = 'req-001'
            """,
            id="incorrect-fingerprint",
        ),
        pytest.param(
            """
            UPDATE request_results
            SET outcome_code = 'INVALID_OUTCOME'
            WHERE request_id = 'req-001'
            """,
            id="invalid-outcome",
        ),
        pytest.param(
            """
            UPDATE request_results
            SET result_json = '{}'
            WHERE request_id = 'req-001'
            """,
            id="inconsistent-result-json",
        ),
        pytest.param(
            """
            DELETE FROM bookings
            WHERE request_id = 'req-001'
            """,
            id="missing-confirmed-booking",
        ),
        pytest.param(
            """
            UPDATE bookings
            SET client_id = 'incorrect-client'
            WHERE request_id = 'req-001'
            """,
            id="inconsistent-booking-record",
        ),
        pytest.param(
            """
            INSERT INTO bookings
            VALUES (
                'req-002',
                'event-1',
                'A03',
                'client-001',
                'req-002'
            )
            """,
            id="booking-for-rejected-request",
        ),
    ],
)
def test_recovery_rejects_corrupt_business_state(
    db,
    statement,
):
    store = SQLiteStore(db)

    store.persist_term_vote(1, None)

    entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A01",
        ),
        make_booking_entry(
            3,
            request_id="req-003",
            seat_id="A02",
        ),
    ]

    assert store.append_or_replace(0, 0, entries)

    store.persist_commit(3)

    BookingStateMachine(db).apply_through(2)

    assert store.load().last_applied == 2

    assert [
        (row[0], row[2])
        for row in read_result_rows(db)
    ] == [
        ("req-001", "CONFIRMED"),
        ("req-002", "SEAT_ALREADY_BOOKED"),
    ]

    with db:
        db.execute(statement)

    bookings_before = read_booking_rows(db)
    results_before = read_result_rows(db)
    snapshot_before = store.load()
    changes_before = db.total_changes

    with pytest.raises(StorageError):
        restore_and_replay(db)

    assert read_booking_rows(db) == bookings_before
    assert read_result_rows(db) == results_before
    assert store.load() == snapshot_before

    assert store.load().last_applied == 2
    assert store.load().commit_index == 3

    assert db.total_changes == changes_before
    assert not db.in_transaction


# FTB-018: Deterministic business-state digest
@pytest.fixture
def digest_replicas(tmp_path):
    """Open two independent file-backed replica databases."""

    with (
        closing(
            sqlite3.connect(tmp_path / "replica-1.db")
        ) as first,
        closing(
            sqlite3.connect(tmp_path / "replica-2.db")
        ) as second,
    ):
        initialize(first)
        initialize(second)

        yield first, second


def apply_digest_entries(
    db,
    entries,
    current_term=1,
    voted_for=None,
):
    store = SQLiteStore(db)

    store.persist_term_vote(
        current_term,
        voted_for,
    )

    assert store.append_or_replace(
        0, 0, entries
    )

    store.persist_commit(len(entries))

    restored = restore_and_replay(db)

    assert restored.last_applied == len(entries)

    return restored


# Identical replica business states
def test_sr16_identical_replica_business_states(
    digest_replicas,
):
    first, second = digest_replicas

    entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A01",
        ),
        make_noop(3, term=1),
    ]

    first_snapshot = apply_digest_entries(
        first, entries
    )

    second_snapshot = apply_digest_entries(
        second, entries
    )

    assert (
        first_snapshot.last_applied
        == second_snapshot.last_applied
        == 3
    )

    first_changes = first.total_changes
    second_changes = second.total_changes

    first_digest = state_digest(first)
    second_digest = state_digest(second)

    assert first_digest == second_digest

    assert isinstance(first_digest, str)
    assert len(first_digest) == 64

    assert all(
        character in "0123456789abcdef"
        for character in first_digest
    )

    assert first.total_changes == first_changes
    assert second.total_changes == second_changes

    assert not first.in_transaction
    assert not second.in_transaction


# Exclude node-local metadata
def test_sr17_node_local_metadata_excluded(
    digest_replicas,
):
    first, second = digest_replicas

    entries = [
        make_booking_entry(1),
    ]

    first_snapshot = apply_digest_entries(
        first,
        entries,
        current_term=1,
        voted_for="node-1",
    )

    second_snapshot = apply_digest_entries(
        second,
        entries,
        current_term=7,
        voted_for="node-2",
    )

    first_store = SQLiteStore(first)
    second_store = SQLiteStore(second)

    first_store.persist_clock(10)
    second_store.persist_clock(500)

    assert first_store.load_clock() == 10
    assert second_store.load_clock() == 500

    assert first_snapshot.current_term == 1
    assert second_snapshot.current_term == 7

    assert first_snapshot.voted_for == "node-1"
    assert second_snapshot.voted_for == "node-2"

    assert (
        first_snapshot.last_applied
        == second_snapshot.last_applied
        == 1
    )

    assert state_digest(first) == state_digest(second)


# Different bookings produce different digests
def test_sr18_different_booking_states_have_different_digests(
    digest_replicas,
):
    first, second = digest_replicas

    first_snapshot = apply_digest_entries(
        first,
        [
            make_booking_entry(
                1,
                request_id="req-001",
                seat_id="A01",
            ),
        ],
    )

    second_snapshot = apply_digest_entries(
        second,
        [
            make_booking_entry(
                1,
                request_id="req-001",
                seat_id="A02",
            ),
        ],
    )

    assert (
        first_snapshot.last_applied
        == second_snapshot.last_applied
        == 1
    )

    assert read_booking_rows(first) != read_booking_rows(second)

    assert state_digest(first) != state_digest(second)


### Additional digest safety tests
# Request outcomes affect the digest
def test_digest_includes_durable_request_results(
    digest_replicas,
):
    first, second = digest_replicas

    first_entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-002",
            seat_id="A01",
        ),
    ]

    second_entries = [
        make_booking_entry(
            1,
            request_id="req-001",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-003",
            seat_id="A01",
        ),
    ]

    first_snapshot = apply_digest_entries(
        first, first_entries
    )

    second_snapshot = apply_digest_entries(
        second, second_entries
    )

    assert (
        first_snapshot.last_applied
        == second_snapshot.last_applied
        == 2
    )

    assert read_booking_rows(first) == read_booking_rows(second)

    assert read_result_rows(first) != read_result_rows(second)

    assert state_digest(first) != state_digest(second)


# Original application index affects the digest
def test_digest_includes_original_application_index(
    digest_replicas,
):
    first, second = digest_replicas

    first_snapshot = apply_digest_entries(
        first,
        [
            make_booking_entry(1),
            make_noop(2, term=1),
        ],
    )

    second_snapshot = apply_digest_entries(
        second,
        [
            make_noop(1, term=1),
            make_booking_entry(2),
        ],
    )

    assert (
        first_snapshot.last_applied
        == second_snapshot.last_applied
        == 2
    )

    assert read_booking_rows(first) == read_booking_rows(second)

    first_result = read_result_rows(first)[0]
    second_result = read_result_rows(second)[0]

    assert first_result[:-1] == second_result[:-1]

    assert first_result[-1] == 1
    assert second_result[-1] == 2

    assert state_digest(first) != state_digest(second)


# JSON formatting does not affect the digest
def test_digest_canonicalizes_result_json(db):
    apply_digest_entries(
        db,
        [make_booking_entry(1)],
    )

    digest_before = state_digest(db)

    original_json = db.execute(
        """
        SELECT result_json
        FROM request_results
        WHERE request_id = 'req-001'
        """
    ).fetchone()[0]

    reformatted_json = json.dumps(
        json.loads(original_json),
        indent=4,
        sort_keys=False,
    )

    assert reformatted_json != original_json

    with db:
        db.execute(
            """
            UPDATE request_results
            SET result_json = ?
            WHERE request_id = 'req-001'
            """,
            (reformatted_json,),
        )

    changes_before = db.total_changes

    assert state_digest(db) == digest_before

    assert db.total_changes == changes_before
    assert not db.in_transaction


# Uncommitted log entries do not affect the digest
def test_digest_excludes_uncommitted_suffix(db):
    apply_digest_entries(
        db,
        [make_booking_entry(1)],
    )

    digest_before = state_digest(db)

    store = SQLiteStore(db)

    pending_entry = make_booking_entry(
        2,
        request_id="req-002",
        seat_id="A02",
    )

    assert store.append_or_replace(
        1,
        1,
        [pending_entry],
    )

    snapshot = store.load()

    assert snapshot.last_log_index == 2
    assert snapshot.commit_index == 1
    assert snapshot.last_applied == 1

    changes_before = db.total_changes

    assert state_digest(db) == digest_before

    assert db.total_changes == changes_before
    assert not db.in_transaction


# Digest preserves caller-owned transaction
def test_digest_preserves_caller_transaction(db):
    db.execute("BEGIN")

    try:
        changes_before = db.total_changes

        digest = state_digest(db)

        assert len(digest) == 64
        assert db.in_transaction
        assert db.total_changes == changes_before

    finally:
        db.rollback()

    assert not db.in_transaction


# Invalid persisted JSON fails safely
def test_digest_rejects_invalid_result_json(db):
    apply_digest_entries(
        db,
        [make_booking_entry(1)],
    )

    with db:
        db.execute(
            """
            UPDATE request_results
            SET result_json = 'not-valid-json'
            WHERE request_id = 'req-001'
            """
        )

    changes_before = db.total_changes

    with pytest.raises(
        StorageError,
        match="Failed to compute replicated state digest",
    ):
        state_digest(db)

    assert db.total_changes == changes_before
    assert not db.in_transaction


@pytest.mark.parametrize("nested", [False, True])
def test_audit_unknown_durable_command_fields(db, nested):
    store = SQLiteStore(db)
    store.persist_term_vote(1, None)

    assert store.append_or_replace(
        0,
        0,
        [make_booking_entry(1), make_noop(2, 1)],
    )

    store.persist_commit(1)

    raw = {
        "type": "NOOP",
        "payload": {},
    }

    if nested:
        raw["ordering_key"] = {
            "logical_timestamp": 1,
            "node_id": "node1",
            "request_id": "req-002",
            "unexpected": True,
        }
    else:
        raw["unexpected"] = True

    with db:
        db.execute(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 2
            """,
            (json.dumps(raw),),
        )

    before = store.load()
    changes_before = db.total_changes

    with pytest.raises(StorageError):
        restore_and_replay(db)

    assert store.load() == before
    assert db.total_changes == changes_before

    assert db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0] == 0

    assert db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0] == 0

    assert not db.in_transaction


def prepare_audit_booking_outcomes(db):
    store = SQLiteStore(db)
    store.persist_term_vote(1, None)

    entries = [
        make_booking_entry(1, request_id="req-001"),
        make_booking_entry(2, request_id="req-002"),
        make_booking_entry(
            3,
            request_id="req-003",
            event_id="missing-event",
        ),
        make_booking_entry(
            4,
            request_id="req-004",
            seat_id="missing-seat",
        ),
        make_booking_entry(5, request_id="req-001"),
        make_booking_entry(
            6,
            request_id="req-001",
            seat_id="A02",
        ),
        make_booking_entry(
            7,
            request_id="req-005",
            seat_id="A02",
        ),
    ]

    assert store.append_or_replace(0, 0, entries)

    store.persist_commit(7)

    BookingStateMachine(db).apply_through(6)

    return store


@pytest.mark.parametrize(
    "request_id, wrong_outcome",
    [
        ("req-001", "SEAT_ALREADY_BOOKED"),
        ("req-001", "EVENT_NOT_FOUND"),
        ("req-001", "SEAT_NOT_FOUND"),
        ("req-002", "SEAT_NOT_FOUND"),
        ("req-003", "SEAT_NOT_FOUND"),
        ("req-004", "EVENT_NOT_FOUND"),
    ],
)
def test_audit_rejects_impossible_booking_outcome(
    db,
    request_id,
    wrong_outcome,
):
    store = prepare_audit_booking_outcomes(db)

    # Simulate mutually consistent result and booking rows whose
    # outcome contradicts the original applied log.
    with db:
        db.execute(
            "DELETE FROM bookings WHERE request_id = ?",
            (request_id,),
        )

        db.execute(
            """
            UPDATE request_results
            SET outcome_code = ?, result_json = ?
            WHERE request_id = ?
            """,
            (
                wrong_outcome,
                json.dumps({
                    "request_id": request_id,
                    "outcome": wrong_outcome,
                }),
                request_id,
            ),
        )

    before = store.load()
    bookings_before = read_booking_rows(db)
    results_before = read_result_rows(db)
    changes_before = db.total_changes

    with pytest.raises(
        StorageError,
        match="Inconsistent booking outcome",
    ):
        restore_and_replay(db)

    assert store.load() == before
    assert before.last_applied == 6
    assert before.commit_index == 7

    assert read_booking_rows(db) == bookings_before
    assert read_result_rows(db) == results_before

    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_audit_accepts_valid_booking_outcomes(db):
    prepare_audit_booking_outcomes(db)

    restored = restore_and_replay(db)

    assert restored.last_applied == restored.commit_index == 7

    assert [
        (row[0], row[2])
        for row in read_result_rows(db)
    ] == [
        ("req-001", "CONFIRMED"),
        ("req-002", "SEAT_ALREADY_BOOKED"),
        ("req-003", "EVENT_NOT_FOUND"),
        ("req-004", "SEAT_NOT_FOUND"),
        ("req-005", "CONFIRMED"),
    ]

    assert len(read_booking_rows(db)) == 2
    assert not db.in_transaction
