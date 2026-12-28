"""Tests for deterministic booking state machine application."""

import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import (
    BookingRequest,
    Command,
    CommandType,
    LogEntry,
)
from src.replication.schema import initialize
from src.replication.state_machine import (
    AppliedResult,
    BookingStateMachine,
)
from src.replication.storage import SQLiteStore, StorageError


@pytest.fixture
def db(tmp_path):
    """Provide an initialized temporary SQLite database."""

    with closing(
        sqlite3.connect(tmp_path / "node.db")
    ) as connection:
        initialize(connection)
        yield connection


@pytest.fixture
def machine(db):
    return BookingStateMachine(db)


def add_noops(db, count, commit_index):
    """Append NOOP entries and persist the requested commit index."""

    store = SQLiteStore(db)
    store.persist_term_vote(1, None)

    entries = [
        LogEntry(
            index=index,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        )
        for index in range(1, count + 1)
    ]

    assert store.append_or_replace(0, 0, entries) is True
    store.persist_commit(commit_index)


def business_counts(db):
    """Return booking and request-result row counts."""

    return (
        db.execute(
            "SELECT COUNT(*) FROM bookings"
        ).fetchone()[0],
        db.execute(
            "SELECT COUNT(*) FROM request_results"
        ).fetchone()[0],
    )


# Empty committed log
def test_sm01_empty_committed_log(db, machine):
    result = machine.apply_through(0)

    assert result == []
    assert SQLiteStore(db).load().last_applied == 0
    assert business_counts(db) == (0, 0)
    assert db.in_transaction is False


# Apply committed NOOP
def test_sm05_apply_committed_noop(db, machine):
    add_noops(db, count=1, commit_index=1)

    result = machine.apply_through(1)

    assert result == []

    snapshot = SQLiteStore(db).load()

    assert snapshot.last_applied == 1
    assert snapshot.commit_index == 1
    assert business_counts(db) == (0, 0)
    assert db.in_transaction is False


# Apply only committed entries
def test_sm06_apply_only_committed_noops(db, machine):
    add_noops(db, count=3, commit_index=2)

    result = machine.apply_through(2)

    assert result == []

    snapshot = SQLiteStore(db).load()

    assert snapshot.last_applied == 2
    assert snapshot.commit_index == 2
    assert snapshot.last_log_index == 3
    assert business_counts(db) == (0, 0)


# Reapply previously applied entries
def test_sm18_reapply_noop_range(db, machine):
    add_noops(db, count=2, commit_index=2)

    machine.apply_through(2)

    assert machine.apply_through(2) == []
    assert machine.apply_through(1) == []
    assert SQLiteStore(db).load().last_applied == 2
    assert business_counts(db) == (0, 0)


# Reject uncommitted application target
def test_sm20_reject_target_beyond_commit(db, machine):
    add_noops(db, count=3, commit_index=1)

    with pytest.raises(ValueError):
        machine.apply_through(3)

    snapshot = SQLiteStore(db).load()

    assert snapshot.last_applied == 0
    assert snapshot.commit_index == 1
    assert snapshot.last_log_index == 3
    assert business_counts(db) == (0, 0)


# Reject invalid application index
@pytest.mark.parametrize(
    "invalid_index",
    [-1, True, False, 1.5, "1", None, 2**63],
)
def test_sm27_invalid_application_index(
    db,
    machine,
    invalid_index,
):
    with pytest.raises(ValueError):
        machine.apply_through(invalid_index)

    assert SQLiteStore(db).load().last_applied == 0
    assert business_counts(db) == (0, 0)
    assert db.in_transaction is False


def test_valid_booking_payload(machine):
    command = Command(
        type=CommandType.BOOK,
        payload={
            "request_id": "req-1",
            "client_id": "client-1",
            "event_id": "event-1",
            "seat_id": "A01",
        },
    )

    request = machine._parse_booking_request(command)

    assert request.request_id == "req-1"
    assert request.client_id == "client-1"
    assert request.event_id == "event-1"
    assert request.seat_id == "A01"


@pytest.mark.parametrize(
    "changes",
    [
        {"request_id": ""},
        {"client_id": ""},
        {"event_id": 123},
        {"seat_id": None},
        {"unexpected_field": "invalid"},
    ],
)
def test_invalid_booking_payload(machine, changes):
    payload = {
        "request_id": "req-1",
        "client_id": "client-1",
        "event_id": "event-1",
        "seat_id": "A01",
    }

    payload.update(changes)

    command = Command(
        type=CommandType.BOOK,
        payload=payload,
    )

    with pytest.raises(StorageError):
        machine._parse_booking_request(command)


def test_missing_booking_payload_field(machine):
    command = Command(
        type=CommandType.BOOK,
        payload={
            "request_id": "req-1",
            "client_id": "client-1",
            "event_id": "event-1",
        },
    )

    with pytest.raises(StorageError):
        machine._parse_booking_request(command)


def test_fingerprint_is_deterministic(machine):
    first = Command(
        type=CommandType.BOOK,
        payload={
            "request_id": "req-1",
            "client_id": "client-1",
            "event_id": "event-1",
            "seat_id": "A01",
        },
    )

    second = Command(
        type=CommandType.BOOK,
        payload={
            "seat_id": "A01",
            "event_id": "event-1",
            "client_id": "client-1",
            "request_id": "req-2",
        },
    )

    first_request = machine._parse_booking_request(first)
    second_request = machine._parse_booking_request(second)

    first_hash = machine._fingerprint(first_request)
    second_hash = machine._fingerprint(second_request)

    assert first_hash == second_hash
    assert len(first_hash) == 64


@pytest.mark.parametrize(
    "changes",
    [
        {"client_id": "client-2"},
        {"event_id": "event-2"},
        {"seat_id": "A02"},
    ],
)
def test_fingerprint_changes_with_business_payload(
    machine, changes
):
    original_payload = {
        "request_id": "req-1",
        "client_id": "client-1",
        "event_id": "event-1",
        "seat_id": "A01",
    }

    changed_payload = {
        **original_payload,
        **changes,
    }

    original = machine._parse_booking_request(
        Command(
            type=CommandType.BOOK,
            payload=original_payload,
        )
    )

    changed = machine._parse_booking_request(
        Command(
            type=CommandType.BOOK,
            payload=changed_payload,
        )
    )

    assert (
        machine._fingerprint(original)
        != machine._fingerprint(changed)
    )


@pytest.mark.parametrize(
    "event_id, seat_id, expected_outcome",
    [
        ("event-1", "A01", "CONFIRMED"),
        ("missing-event", "A01", "EVENT_NOT_FOUND"),
        ("event-1", "Z99", "SEAT_NOT_FOUND"),
    ],
)
def test_new_booking_decision(
    db,
    machine,
    event_id,
    seat_id,
    expected_outcome,
):
    request = BookingRequest(
        request_id="req-1",
        client_id="client-1",
        event_id=event_id,
        seat_id=seat_id,
    )

    db.execute("BEGIN IMMEDIATE")

    try:
        outcome, result = machine._apply_new_booking(
            request
        )

        assert outcome == expected_outcome
        assert result["outcome"] == expected_outcome
        assert result["request_id"] == "req-1"

        if expected_outcome == "CONFIRMED":
            assert result["booking_id"] == "req-1"

            booking = db.execute(
                """
                SELECT booking_id, event_id, seat_id,
                       client_id, request_id
                FROM bookings
                """
            ).fetchone()

            assert booking == (
                "req-1",
                event_id,
                seat_id,
                "client-1",
                "req-1",
            )

        else:
            assert "booking_id" not in result
            assert business_counts(db) == (0, 0)

    finally:
        db.execute("ROLLBACK")


def test_new_booking_prevents_seat_conflict(
    db, machine
):
    first = BookingRequest(
        request_id="req-1",
        client_id="client-1",
        event_id="event-1",
        seat_id="A01",
    )

    second = BookingRequest(
        request_id="req-2",
        client_id="client-2",
        event_id="event-1",
        seat_id="A01",
    )

    db.execute("BEGIN IMMEDIATE")

    try:
        first_outcome, first_result = (
            machine._apply_new_booking(first)
        )

        second_outcome, second_result = (
            machine._apply_new_booking(second)
        )

        assert first_outcome == "CONFIRMED"
        assert first_result["booking_id"] == "req-1"

        assert second_outcome == "SEAT_ALREADY_BOOKED"
        assert "booking_id" not in second_result

        assert business_counts(db) == (1, 0)

        booking = db.execute(
            """
            SELECT request_id, client_id, seat_id
            FROM bookings
            """
        ).fetchone()

        assert booking == (
            "req-1",
            "client-1",
            "A01",
        )

    finally:
        db.execute("ROLLBACK")


def test_new_booking_requires_transaction(
    db, machine
):
    request = BookingRequest(
        request_id="req-1",
        client_id="client-1",
        event_id="event-1",
        seat_id="A01",
    )

    assert not db.in_transaction

    with pytest.raises(
        StorageError,
        match="active transaction",
    ):
        machine._apply_new_booking(request)

    assert business_counts(db) == (0, 0)

# Reusable booking entry helper
def make_booking_entry(
    index,
    request_id="req-1",
    client_id="client-1",
    event_id="event-1",
    seat_id="A01",
    term=1,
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


# Successful request replay test
def test_deduplication_successful_request(
    db, machine
):
    db.execute("BEGIN IMMEDIATE")

    try:
        first = machine._apply_booking(
            make_booking_entry(1)
        )

        retry = machine._apply_booking(
            make_booking_entry(2)
        )

        assert first[1] == "CONFIRMED"
        assert first[3] == 1
        assert first[4] is False

        assert retry[1] == "CONFIRMED"
        assert retry[2] == first[2]
        assert retry[3] == 1
        assert retry[4] is True

        assert business_counts(db) == (1, 1)

    finally:
        db.execute("ROLLBACK")


# Rejected request replay test
def test_deduplication_rejected_request(
    db, machine
):
    db.execute("BEGIN IMMEDIATE")

    try:
        first = machine._apply_booking(
            make_booking_entry(
                1,
                seat_id="Z99",
            )
        )

        retry = machine._apply_booking(
            make_booking_entry(
                2,
                seat_id="Z99",
            )
        )

        assert first[1] == "SEAT_NOT_FOUND"
        assert retry[1] == "SEAT_NOT_FOUND"

        assert first[2] == retry[2]
        assert retry[3] == 1
        assert retry[4] is True

        assert business_counts(db) == (0, 1)

    finally:
        db.execute("ROLLBACK")


# Conflicting request ID test
def test_deduplication_conflicting_request_id(
    db, machine
):
    db.execute("BEGIN IMMEDIATE")

    try:
        first = machine._apply_booking(
            make_booking_entry(1)
        )

        before = db.execute(
            """
            SELECT *
            FROM request_results
            WHERE request_id = ?
            """,
            ("req-1",),
        ).fetchone()

        conflicting = machine._apply_booking(
            make_booking_entry(
                2,
                seat_id="A02",
            )
        )

        after = db.execute(
            """
            SELECT *
            FROM request_results
            WHERE request_id = ?
            """,
            ("req-1",),
        ).fetchone()

        assert first[1] == "CONFIRMED"

        assert conflicting[1] == "ID_REUSE"
        assert conflicting[3] == 1
        assert conflicting[4] is False

        assert before == after
        assert business_counts(db) == (1, 1)

        booking = db.execute(
            """
            SELECT seat_id
            FROM bookings
            """
        ).fetchone()

        assert booking[0] == "A01"

    finally:
        db.execute("ROLLBACK")


# Invalid stored outcome test
def test_deduplication_invalid_stored_result(
    db, machine
):
    db.execute("BEGIN IMMEDIATE")

    try:
        machine._apply_booking(
            make_booking_entry(1)
        )

        db.execute(
            """
            UPDATE request_results
            SET result_json = ?
            WHERE request_id = ?
            """,
            ("{}", "req-1"),
        )

        with pytest.raises(StorageError):
            machine._apply_booking(
                make_booking_entry(2)
            )

        assert business_counts(db) == (1, 1)

    finally:
        db.execute("ROLLBACK")

# Committed log helper
def add_committed_entries(db, entries, commit_index):
    store = SQLiteStore(db)

    store.persist_term_vote(
        max(entry.term for entry in entries),
        None,
    )

    assert store.append_or_replace(
        0,
        0,
        entries,
    ) is True

    store.persist_commit(commit_index)


# Apply one committed booking
def test_sm02_apply_committed_booking(db, machine):
    add_committed_entries(
        db,
        [make_booking_entry(1)],
        1,
    )

    results = machine.apply_through(1)

    assert len(results) == 1

    assert results[0] == AppliedResult(
        log_index=1,
        log_term=1,
        request_id="req-1",
        outcome_code="CONFIRMED",
        result_data={
            "request_id": "req-1",
            "outcome": "CONFIRMED",
            "booking_id": "req-1",
        },
        original_applied_index=1,
        replayed=False,
    )

    assert business_counts(db) == (1, 1)
    assert SQLiteStore(db).load().last_applied == 1
    assert not db.in_transaction


# Multiple entries applied in order
def test_sm03_apply_entries_in_order(db, machine):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        LogEntry(
            index=2,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
        make_booking_entry(
            3,
            request_id="req-2",
            seat_id="A02",
        ),
    ]

    add_committed_entries(db, entries, 3)

    results = machine.apply_through(3)

    assert [result.log_index for result in results] == [
        1,
        3,
    ]

    assert business_counts(db) == (2, 2)
    assert SQLiteStore(db).load().last_applied == 3


# Multiple available seats
def test_sm04_book_different_available_seats(
    db, machine
):
    entries = [
        make_booking_entry(
            index,
            request_id=f"req-{index}",
            seat_id=f"A{index:02d}",
        )
        for index in range(1, 6)
    ]

    add_committed_entries(db, entries, 5)

    results = machine.apply_through(5)

    assert len(results) == 5

    assert all(
        result.outcome_code == "CONFIRMED"
        for result in results
    )

    assert business_counts(db) == (5, 5)
    assert SQLiteStore(db).load().last_applied == 5


# Uncommitted booking protection
def test_sm06_uncommitted_booking_not_applied(
    db, machine
):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
        ),
    ]

    add_committed_entries(db, entries, 1)

    results = machine.apply_through(1)

    assert len(results) == 1
    assert results[0].request_id == "req-1"

    assert business_counts(db) == (1, 1)

    snapshot = SQLiteStore(db).load()

    assert snapshot.last_applied == 1
    assert snapshot.commit_index == 1
    assert snapshot.last_log_index == 2


# Prevent double booking
def test_sm07_conflicting_bookings(db, machine):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            client_id="client-1",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            client_id="client-2",
        ),
    ]

    add_committed_entries(db, entries, 2)

    results = machine.apply_through(2)

    assert [result.outcome_code for result in results] == [
        "CONFIRMED",
        "SEAT_ALREADY_BOOKED",
    ]

    assert business_counts(db) == (1, 2)
    assert SQLiteStore(db).load().last_applied == 2

    booking = db.execute(
        """
        SELECT request_id, client_id, seat_id
        FROM bookings
        """
    ).fetchone()

    assert booking == (
        "req-1",
        "client-1",
        "A01",
    )


# Successful booking retry
def test_sm08_replay_successful_booking(db, machine):
    entries = [
        make_booking_entry(1),
        make_booking_entry(2),
    ]

    add_committed_entries(db, entries, 2)

    first, retry = machine.apply_through(2)

    assert first.outcome_code == "CONFIRMED"
    assert retry.outcome_code == "CONFIRMED"

    assert first.log_index == 1
    assert retry.log_index == 2

    assert retry.original_applied_index == 1
    assert retry.result_data == first.result_data

    assert first.replayed is False
    assert retry.replayed is True

    assert business_counts(db) == (1, 1)
    assert SQLiteStore(db).load().last_applied == 2


# Rejected booking retry
def test_sm09_replay_rejected_booking(db, machine):
    entries = [
        make_booking_entry(1, seat_id="Z99"),
        make_booking_entry(2, seat_id="Z99"),
    ]

    add_committed_entries(db, entries, 2)

    first, retry = machine.apply_through(2)

    assert first.outcome_code == "SEAT_NOT_FOUND"
    assert retry.outcome_code == first.outcome_code

    assert retry.result_data == first.result_data
    assert retry.original_applied_index == 1
    assert retry.replayed is True

    assert business_counts(db) == (0, 1)
    assert SQLiteStore(db).load().last_applied == 2


# Request ID reuse protection
def test_sm10_sm11_request_id_reuse(db, machine):
    entries = [
        make_booking_entry(1, seat_id="A01"),
        make_booking_entry(2, seat_id="A02"),
    ]

    add_committed_entries(db, entries, 2)

    first = machine.apply_through(1)[0]

    original = db.execute(
        "SELECT * FROM request_results"
    ).fetchone()

    conflicting = machine.apply_through(2)[0]

    persisted = db.execute(
        "SELECT * FROM request_results"
    ).fetchone()

    assert first.outcome_code == "CONFIRMED"
    assert conflicting.outcome_code == "ID_REUSE"

    assert conflicting.log_index == 2
    assert conflicting.original_applied_index == 1
    assert conflicting.replayed is False

    assert original == persisted
    assert business_counts(db) == (1, 1)

    assert SQLiteStore(db).load().last_applied == 2


# Missing event or seat
@pytest.mark.parametrize(
    "event_id, seat_id, expected_outcome",
    [
        ("missing-event", "A01", "EVENT_NOT_FOUND"),
        ("event-1", "Z99", "SEAT_NOT_FOUND"),
    ],
)
def test_sm12_sm13_missing_booking_resource(
    db,
    machine,
    event_id,
    seat_id,
    expected_outcome,
):
    add_committed_entries(
        db,
        [
            make_booking_entry(
                1,
                event_id=event_id,
                seat_id=seat_id,
            )
        ],
        1,
    )

    result = machine.apply_through(1)[0]

    assert result.outcome_code == expected_outcome
    assert result.replayed is False

    assert business_counts(db) == (0, 1)
    assert SQLiteStore(db).load().last_applied == 1

    stored_outcome = db.execute(
        """
        SELECT outcome_code
        FROM request_results
        """
    ).fetchone()[0]

    assert stored_outcome == expected_outcome


# Failure after booking insertion
def test_sm14_outcome_failure_rolls_back_booking(
    db, machine
):
    add_committed_entries(
        db,
        [make_booking_entry(1)],
        1,
    )

    db.execute(
        """
        CREATE TRIGGER fail_request_result
        BEFORE INSERT ON request_results
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected request result failure'
            );
        END
        """
    )

    with pytest.raises(
        StorageError,
        match="Failed to apply log entry 1",
    ):
        machine.apply_through(1)

    assert business_counts(db) == (0, 0)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 1
    assert snapshot.last_applied == 0
    assert snapshot.last_log_index == 1

    assert not db.in_transaction

    db.execute("DROP TRIGGER fail_request_result")

    results = machine.apply_through(1)

    assert len(results) == 1
    assert results[0].outcome_code == "CONFIRMED"

    assert business_counts(db) == (1, 1)
    assert SQLiteStore(db).load().last_applied == 1


# Failure during last_applied update
def test_sm15_progress_failure_rolls_back_entry(
    db, machine
):
    add_committed_entries(
        db,
        [make_booking_entry(1)],
        1,
    )

    db.execute(
        """
        CREATE TRIGGER fail_applied_index
        BEFORE UPDATE OF last_applied
        ON state_metadata
        WHEN NEW.last_applied = 1
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected applied index failure'
            );
        END
        """
    )

    with pytest.raises(
        StorageError,
        match="Failed to apply log entry 1",
    ):
        machine.apply_through(1)

    assert business_counts(db) == (0, 0)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 1
    assert snapshot.last_applied == 0

    assert not db.in_transaction

    db.execute("DROP TRIGGER fail_applied_index")

    results = machine.apply_through(1)

    assert len(results) == 1
    assert results[0].outcome_code == "CONFIRMED"

    assert business_counts(db) == (1, 1)
    assert SQLiteStore(db).load().last_applied == 1


# Preserve earlier successfully applied entries
def test_sm16_later_entry_failure_preserves_earlier(
    db, machine
):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
        ),
    ]

    add_committed_entries(db, entries, 2)

    db.execute(
        """
        CREATE TRIGGER fail_second_request
        BEFORE INSERT ON request_results
        WHEN NEW.request_id = 'req-2'
        BEGIN
            SELECT RAISE(
                ABORT,
                'Injected second entry failure'
            );
        END
        """
    )

    with pytest.raises(
        StorageError,
        match="Failed to apply log entry 2",
    ):
        machine.apply_through(2)

    assert business_counts(db) == (1, 1)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1
    assert snapshot.last_log_index == 2

    bookings = db.execute(
        """
        SELECT request_id, seat_id
        FROM bookings
        ORDER BY request_id
        """
    ).fetchall()

    assert bookings == [
        ("req-1", "A01"),
    ]

    assert not db.in_transaction

    db.execute("DROP TRIGGER fail_second_request")

    results = machine.apply_through(2)

    assert len(results) == 1
    assert results[0].log_index == 2
    assert results[0].request_id == "req-2"
    assert results[0].outcome_code == "CONFIRMED"

    assert business_counts(db) == (2, 2)
    assert SQLiteStore(db).load().last_applied == 2

    assert machine.apply_through(2) == []


# Transaction ownership test
def test_application_preserves_external_transaction(
    db, machine
):
    add_committed_entries(
        db,
        [make_booking_entry(1)],
        1,
    )

    db.execute("BEGIN IMMEDIATE")

    try:
        db.execute(
            """
            UPDATE clock_metadata
            SET lamport = 7
            WHERE singleton = 1
            """
        )

        with pytest.raises(
            StorageError,
            match="independent transaction",
        ):
            machine.apply_through(1)

        assert db.in_transaction

        clock_value = db.execute(
            """
            SELECT lamport
            FROM clock_metadata
            WHERE singleton = 1
            """
        ).fetchone()[0]

        assert clock_value == 7
        assert business_counts(db) == (0, 0)
        assert SQLiteStore(db).load().last_applied == 0

    finally:
        db.execute("ROLLBACK")

    stored_clock = db.execute(
        """
        SELECT lamport
        FROM clock_metadata
        WHERE singleton = 1
        """
    ).fetchone()[0]

    assert stored_clock == 0
    assert not db.in_transaction


# Database reopening and durable outcomes
def test_sm17_booking_survives_restart(tmp_path):
    db_path = tmp_path / "restart.db"

    with closing(sqlite3.connect(db_path)) as db:
        initialize(db)

        entries = [
            make_booking_entry(1),
            make_booking_entry(2),
        ]

        add_committed_entries(db, entries, 1)

        machine = BookingStateMachine(db)

        first = machine.apply_through(1)[0]

        assert first.outcome_code == "CONFIRMED"
        assert business_counts(db) == (1, 1)

        original_booking = db.execute(
            "SELECT * FROM bookings"
        ).fetchone()

        original_outcome = db.execute(
            "SELECT * FROM request_results"
        ).fetchone()

    with closing(sqlite3.connect(db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        machine = BookingStateMachine(db)

        snapshot = store.load()

        assert snapshot.commit_index == 1
        assert snapshot.last_applied == 1
        assert snapshot.last_log_index == 2

        assert business_counts(db) == (1, 1)

        assert db.execute(
            "SELECT * FROM bookings"
        ).fetchone() == original_booking

        assert db.execute(
            "SELECT * FROM request_results"
        ).fetchone() == original_outcome

        store.persist_commit(2)

        retry = machine.apply_through(2)[0]

        assert retry.outcome_code == "CONFIRMED"
        assert retry.replayed is True
        assert retry.original_applied_index == 1
        assert retry.log_index == 2

        assert retry.result_data == first.result_data
        assert business_counts(db) == (1, 1)

        assert store.load().last_applied == 2


# Prevent duplicate application
def test_sm18_reapply_bookings_without_duplicate_effects(
    db, machine
):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
        ),
    ]

    add_committed_entries(db, entries, 2)

    results = machine.apply_through(2)

    assert len(results) == 2
    assert business_counts(db) == (2, 2)

    original_bookings = db.execute(
        """
        SELECT *
        FROM bookings
        ORDER BY request_id
        """
    ).fetchall()

    original_outcomes = db.execute(
        """
        SELECT *
        FROM request_results
        ORDER BY request_id
        """
    ).fetchall()

    assert machine.apply_through(2) == []
    assert machine.apply_through(1) == []
    assert machine.apply_through(0) == []

    assert db.execute(
        """
        SELECT *
        FROM bookings
        ORDER BY request_id
        """
    ).fetchall() == original_bookings

    assert db.execute(
        """
        SELECT *
        FROM request_results
        ORDER BY request_id
        """
    ).fetchall() == original_outcomes

    assert business_counts(db) == (2, 2)
    assert SQLiteStore(db).load().last_applied == 2


# Recover pending committed entries
def test_sm19_recover_pending_committed_entries(
    tmp_path
):
    db_path = tmp_path / "pending.db"

    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
        ),
        make_booking_entry(
            3,
            request_id="req-3",
            seat_id="A01",
        ),
        make_booking_entry(
            4,
            request_id="req-4",
            seat_id="A04",
        ),
    ]

    with closing(sqlite3.connect(db_path)) as db:
        initialize(db)

        add_committed_entries(db, entries, 3)

        machine = BookingStateMachine(db)

        first = machine.apply_through(1)

        assert len(first) == 1
        assert business_counts(db) == (1, 1)

        snapshot = SQLiteStore(db).load()

        assert snapshot.commit_index == 3
        assert snapshot.last_applied == 1
        assert snapshot.last_log_index == 4

    with closing(sqlite3.connect(db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        machine = BookingStateMachine(db)

        snapshot = store.load()

        assert snapshot.commit_index == 3
        assert snapshot.last_applied == 1

        results = machine.apply_through(
            snapshot.commit_index
        )

        assert [
            result.log_index
            for result in results
        ] == [2, 3]

        assert [
            result.outcome_code
            for result in results
        ] == [
            "CONFIRMED",
            "SEAT_ALREADY_BOOKED",
        ]

        assert business_counts(db) == (2, 3)

        snapshot = store.load()

        assert snapshot.last_applied == 3
        assert snapshot.commit_index == 3
        assert snapshot.last_log_index == 4

        with pytest.raises(ValueError):
            machine.apply_through(4)

        assert business_counts(db) == (2, 3)

        assert machine.apply_through(3) == []


# Replica testing helpers
def make_replica_test_entries():
    return [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            client_id="client-2",
            seat_id="A01",
        ),
        make_booking_entry(
            3,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            4,
            request_id="req-1",
            seat_id="A02",
        ),
        LogEntry(
            index=5,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
        make_booking_entry(
            6,
            request_id="req-3",
            seat_id="A02",
        ),
        make_booking_entry(
            7,
            request_id="req-2",
            client_id="client-2",
            seat_id="A01",
        ),
        make_booking_entry(
            8,
            request_id="req-4",
            event_id="missing-event",
        ),
        make_booking_entry(
            9,
            request_id="req-5",
            seat_id="Z99",
        ),
    ]


def read_replica_state(db):
    bookings = db.execute(
        """
        SELECT
            booking_id,
            event_id,
            seat_id,
            client_id,
            request_id
        FROM bookings
        ORDER BY request_id
        """
    ).fetchall()

    outcomes = db.execute(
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

    snapshot = SQLiteStore(db).load()

    return (
        bookings,
        outcomes,
        snapshot.commit_index,
        snapshot.last_applied,
    )


# Identical logs produce identical states
def test_sm21_identical_replica_states(tmp_path):
    entries = make_replica_test_entries()

    with (
        closing(
            sqlite3.connect(tmp_path / "node-a.db")
        ) as first_db,
        closing(
            sqlite3.connect(tmp_path / "node-b.db")
        ) as second_db,
    ):
        initialize(first_db)
        initialize(second_db)

        add_committed_entries(first_db, entries, 9)
        add_committed_entries(second_db, entries, 9)

        first_results = BookingStateMachine(
            first_db
        ).apply_through(9)

        second_results = BookingStateMachine(
            second_db
        ).apply_through(9)

        assert first_results == second_results

        assert [
            result.outcome_code
            for result in first_results
        ] == [
            "CONFIRMED",
            "SEAT_ALREADY_BOOKED",
            "CONFIRMED",
            "ID_REUSE",
            "CONFIRMED",
            "SEAT_ALREADY_BOOKED",
            "EVENT_NOT_FOUND",
            "SEAT_NOT_FOUND",
        ]

        assert business_counts(first_db) == (2, 5)
        assert business_counts(second_db) == (2, 5)

        assert (
            read_replica_state(first_db)
            == read_replica_state(second_db)
        )


# Different application batch sizes
def test_sm22_replica_batch_size_independence(
    tmp_path
):
    entries = make_replica_test_entries()

    with (
        closing(
            sqlite3.connect(tmp_path / "batch-a.db")
        ) as first_db,
        closing(
            sqlite3.connect(tmp_path / "batch-b.db")
        ) as second_db,
    ):
        initialize(first_db)
        initialize(second_db)

        add_committed_entries(first_db, entries, 9)
        add_committed_entries(second_db, entries, 9)

        first_machine = BookingStateMachine(first_db)
        second_machine = BookingStateMachine(second_db)

        first_results = first_machine.apply_through(9)

        second_results = []

        for target in (1, 4, 5, 7, 9):
            second_results.extend(
                second_machine.apply_through(target)
            )

        assert first_results == second_results

        assert (
            read_replica_state(first_db)
            == read_replica_state(second_db)
        )

        assert business_counts(first_db) == (2, 5)
        assert business_counts(second_db) == (2, 5)


# Replica consistency after restart
def test_sm23_replica_consistency_after_restart(
    tmp_path
):
    entries = make_replica_test_entries()

    reference_path = tmp_path / "reference.db"
    restarted_path = tmp_path / "restarted.db"

    with closing(
        sqlite3.connect(reference_path)
    ) as db:
        initialize(db)

        add_committed_entries(db, entries, 9)

        reference_results = BookingStateMachine(
            db
        ).apply_through(9)

        reference_state = read_replica_state(db)

    with closing(
        sqlite3.connect(restarted_path)
    ) as db:
        initialize(db)

        add_committed_entries(db, entries, 9)

        restarted_results = BookingStateMachine(
            db
        ).apply_through(4)

        assert SQLiteStore(db).load().last_applied == 4

    with closing(
        sqlite3.connect(restarted_path)
    ) as db:
        initialize(db)

        machine = BookingStateMachine(db)

        restarted_results.extend(
            machine.apply_through(9)
        )

        assert restarted_results == reference_results
        assert read_replica_state(db) == reference_state

        assert business_counts(db) == (2, 5)
        assert SQLiteStore(db).load().last_applied == 9


# Deterministic conflict winner
@pytest.mark.parametrize(
    "first_request, second_request",
    [
        ("req-a", "req-b"),
        ("req-b", "req-a"),
    ],
)
def test_sm24_committed_order_determines_winner(
    db,
    machine,
    first_request,
    second_request,
):
    entries = [
        make_booking_entry(
            1,
            request_id=first_request,
            client_id=f"client-{first_request}",
        ),
        make_booking_entry(
            2,
            request_id=second_request,
            client_id=f"client-{second_request}",
        ),
    ]

    add_committed_entries(db, entries, 2)

    first, second = machine.apply_through(2)

    assert first.request_id == first_request
    assert first.outcome_code == "CONFIRMED"

    assert second.request_id == second_request
    assert second.outcome_code == "SEAT_ALREADY_BOOKED"

    winner = db.execute(
        """
        SELECT request_id
        FROM bookings
        WHERE event_id = 'event-1'
          AND seat_id = 'A01'
        """
    ).fetchone()[0]

    assert winner == first_request
    assert business_counts(db) == (1, 2)


### Missing and invalid log handling
# Invalid persisted log entries
@pytest.mark.parametrize(
    "corruption",
    [
        "missing-entry",
        "invalid-json",
        "invalid-term",
        "invalid-booking-payload",
        "future-term",
    ],
)
def test_sm25_invalid_log_stops_application(
    db, machine, corruption
):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
        ),
        make_booking_entry(
            3,
            request_id="req-3",
            seat_id="A03",
        ),
    ]

    add_committed_entries(db, entries, 3)

    machine.apply_through(1)

    if corruption == "missing-entry":
        db.execute(
            """
            DELETE FROM raft_log
            WHERE log_index = 2
            """
        )

    elif corruption == "invalid-json":
        db.execute(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 2
            """,
            ("not-valid-json",),
        )

    elif corruption == "invalid-term":
        db.execute(
            """
            UPDATE raft_log
            SET term = 0
            WHERE log_index = 2
            """
        )

    elif corruption == "invalid-booking-payload":
        invalid_command = Command(
            type=CommandType.BOOK,
            payload={},
        )

        db.execute(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 2
            """,
            (invalid_command.model_dump_json(),),
        )

    elif corruption == "future-term":
        db.execute(
            """
            UPDATE raft_log
            SET term = 2
            WHERE log_index = 2
            """
        )

    db.commit()

    with pytest.raises(StorageError):
        machine.apply_through(3)

    last_applied = db.execute(
        """
        SELECT last_applied
        FROM state_metadata
        WHERE singleton = 1
        """
    ).fetchone()[0]

    assert last_applied == 1
    assert business_counts(db) == (1, 1)

    assert not db.in_transaction


# Invalid read commands
@pytest.mark.parametrize(
    "command_type",
    [
        CommandType.READ_SEATS,
        CommandType.READ_REQUEST,
    ],
)
def test_sm26_invalid_read_payload_stops_application(
    db, machine, command_type
):
    entries = [
        make_booking_entry(1),
        LogEntry(
            index=2,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
    ]

    add_committed_entries(db, entries, 2)

    invalid_command = Command(
        type=command_type,
        payload={},
    )

    # Simulate corruption of an already committed log entry.
    with db:
        db.execute(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 2
            """,
            (invalid_command.model_dump_json(),),
        )

    with pytest.raises(
        StorageError,
        match="Invalid read command payload",
    ):
        machine.apply_through(2)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1
    assert business_counts(db) == (1, 1)
    assert not db.in_transaction


# Verify valid historical log terms
def test_historical_term_is_applied(db, machine):
    entries = [
        make_booking_entry(
            1,
            request_id="req-1",
            seat_id="A01",
            term=1,
        ),
        make_booking_entry(
            2,
            request_id="req-2",
            seat_id="A02",
            term=2,
        ),
    ]

    add_committed_entries(db, entries, 2)

    results = machine.apply_through(2)

    assert [result.log_term for result in results] == [
        1,
        2,
    ]

    assert all(
        result.outcome_code == "CONFIRMED"
        for result in results
    )

    assert business_counts(db) == (2, 2)

    snapshot = SQLiteStore(db).load()

    assert snapshot.current_term == 2
    assert snapshot.last_applied == 2


# Verify corrupted durable outcomes
@pytest.mark.parametrize(
    "stored_outcome, stored_json, stored_fingerprint, retry_seat",
    [
        (
            None,
            '{"request_id":"req-1","outcome":"CONFIRMED"}',
            None,
            "A01",
        ),
        (
            None,
            (
                '{"request_id":"req-1",'
                '"outcome":"CONFIRMED",'
                '"booking_id":"incorrect-id"}'
            ),
            None,
            "A01",
        ),
        (
            "UNKNOWN_OUTCOME",
            '{"request_id":"req-1","outcome":"UNKNOWN_OUTCOME"}',
            None,
            "A01",
        ),
        (
            None,
            None,
            "invalid-fingerprint",
            "A01",
        ),
        (
            None,
            "{}",
            None,
            "A02",
        ),
    ],
    ids=[
        "missing-booking-id",
        "incorrect-booking-id",
        "unknown-outcome",
        "invalid-fingerprint",
        "corrupt-original-with-id-reuse",
    ],
)
def test_corrupted_durable_outcome_fails_closed(
    db,
    machine,
    stored_outcome,
    stored_json,
    stored_fingerprint,
    retry_seat,
):
    entries = [
        make_booking_entry(1),
        make_booking_entry(
            2,
            seat_id=retry_seat,
        ),
    ]

    add_committed_entries(db, entries, 2)

    first = machine.apply_through(1)[0]

    assert first.outcome_code == "CONFIRMED"

    db.execute(
        """
        UPDATE request_results
        SET outcome_code = COALESCE(?, outcome_code),
            result_json = COALESCE(?, result_json),
            payload_fingerprint = COALESCE(
                ?, payload_fingerprint
            )
        WHERE request_id = 'req-1'
        """,
        (
            stored_outcome,
            stored_json,
            stored_fingerprint,
        ),
    )

    db.commit()

    with pytest.raises(StorageError):
        machine.apply_through(2)

    assert business_counts(db) == (1, 1)
    assert not db.in_transaction

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1


def test_sr06_corrupt_noop_stops_application(db, machine):
    entries = [
        make_booking_entry(1),
        LogEntry(
            index=2,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
    ]

    add_committed_entries(db, entries, 2)

    invalid_command = Command(
        type=CommandType.NOOP,
        payload={"unexpected": True},
    )

    with db:
        db.execute(
            """
            UPDATE raft_log
            SET command_json = ?
            WHERE log_index = 2
            """,
            (invalid_command.model_dump_json(),),
        )

    with pytest.raises(
        StorageError,
        match="Invalid NOOP command payload",
    ):
        machine.apply_through(2)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1
    assert business_counts(db) == (1, 1)
    assert not db.in_transaction
