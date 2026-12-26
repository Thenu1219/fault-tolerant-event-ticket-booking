"""Tests for deterministic replicated reads."""

import json
import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import Command, CommandType, LogEntry
from src.replication.reads import evaluate_read
from src.replication.schema import initialize
from src.replication.storage import StorageError
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import SQLiteStore


@pytest.fixture
def db():
    """Provide an initialized independent SQLite database."""

    with closing(sqlite3.connect(":memory:")) as connection:
        initialize(connection)
        yield connection


def make_seats_read(
    index=1,
    request_id="read-001",
    event_id="event-1",
):
    return LogEntry(
        index=index,
        term=1,
        command=Command(
            type=CommandType.READ_SEATS,
            payload={
                "request_id": request_id,
                "event_id": event_id,
            },
        ),
    )


def test_seats_helper_fresh_event(db):
    db.execute("BEGIN IMMEDIATE")

    request_id, outcome, data, index = evaluate_read(
        db,
        make_seats_read(),
    )

    assert request_id == "read-001"
    assert outcome == "OK"
    assert index == 1
    assert data["event_id"] == "event-1"
    assert len(data["seats"]) == 100

    assert all(
        seat["available"] is True
        for seat in data["seats"]
    )

    seat_ids = [
        seat["seat_id"]
        for seat in data["seats"]
    ]

    assert seat_ids == sorted(seat_ids)
    assert db.in_transaction
    db.rollback()


def test_seats_helper_booked_seat(db):
    db.execute("BEGIN IMMEDIATE")

    db.execute(
        """
        INSERT INTO bookings
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            "booking-001",
            "event-1",
            "A02",
            "client-001",
            "booking-001",
        ),
    )

    _, outcome, data, _ = evaluate_read(
        db,
        make_seats_read(),
    )

    availability = {
        seat["seat_id"]: seat["available"]
        for seat in data["seats"]
    }

    assert outcome == "OK"
    assert len(availability) == 100
    assert availability["A02"] is False
    assert availability["A01"] is True
    assert db.in_transaction
    db.rollback()


def test_seats_helper_unknown_event(db):
    db.execute("BEGIN IMMEDIATE")

    request_id, outcome, data, index = evaluate_read(
        db,
        make_seats_read(event_id="missing-event"),
    )

    assert request_id == "read-001"
    assert outcome == "EVENT_NOT_FOUND"
    assert data["event_id"] == "missing-event"
    assert data["seats"] == []
    assert index == 1
    db.rollback()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"request_id": "read-001"},
        {"request_id": " ", "event_id": "event-1"},
        {"request_id": 123, "event_id": "event-1"},
        {
            "request_id": "read-001",
            "event_id": "event-1",
            "extra": True,
        },
    ],
)
def test_seats_helper_invalid_payload(db, payload):
    db.execute("BEGIN IMMEDIATE")

    entry = LogEntry(
        index=1,
        term=1,
        command=Command(
            type=CommandType.READ_SEATS,
            payload=payload,
        ),
    )

    with pytest.raises(StorageError):
        evaluate_read(db, entry)

    assert db.in_transaction
    db.rollback()


def test_read_requires_active_transaction(db):
    with pytest.raises(
        StorageError,
        match="active transaction",
    ):
        evaluate_read(db, make_seats_read())

    assert not db.in_transaction


def make_request_read(
    index=2,
    request_id="read-002",
    target_request_id="booking-001",
):
    return LogEntry(
        index=index,
        term=1,
        command=Command(
            type=CommandType.READ_REQUEST,
            payload={
                "request_id": request_id,
                "target_request_id": target_request_id,
            },
        ),
    )


def seed_request_result(
    db,
    outcome="CONFIRMED",
    applied_index=1,
    fingerprint="a" * 64,
    result_json=None,
):
    """Insert a stored booking outcome for read helper tests."""

    if result_json is None:
        result_data = {
            "request_id": "booking-001",
            "outcome": outcome,
        }

        if outcome == "CONFIRMED":
            result_data["booking_id"] = "booking-001"

        result_json = json.dumps(result_data)

    db.execute(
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
            "booking-001",
            fingerprint,
            outcome,
            result_json,
            applied_index,
        ),
    )


@pytest.mark.parametrize(
    "stored_outcome",
    [
        "CONFIRMED",
        "SEAT_ALREADY_BOOKED",
        "EVENT_NOT_FOUND",
        "SEAT_NOT_FOUND",
    ],
)
def test_request_helper_existing_outcome(db, stored_outcome):
    db.execute("BEGIN IMMEDIATE")
    seed_request_result(db, outcome=stored_outcome)

    request_id, outcome, data, original_index = evaluate_read(
        db,
        make_request_read(),
    )

    assert request_id == "read-002"
    assert outcome == stored_outcome
    assert data["request_id"] == "booking-001"
    assert data["outcome"] == stored_outcome
    assert original_index == 1

    if stored_outcome == "CONFIRMED":
        assert data["booking_id"] == "booking-001"
    else:
        assert "booking_id" not in data

    count = db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert count == 1
    assert db.in_transaction
    db.rollback()


def test_request_helper_unknown_request(db):
    db.execute("BEGIN IMMEDIATE")

    request_id, outcome, data, index = evaluate_read(
        db,
        make_request_read(
            target_request_id="missing-request",
        ),
    )

    assert request_id == "read-002"
    assert outcome == "REQUEST_NOT_FOUND"
    assert data["request_id"] == "missing-request"
    assert data["outcome"] == "REQUEST_NOT_FOUND"
    assert index == 2

    count = db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert count == 0
    db.rollback()


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"request_id": "read-002"},
        {
            "request_id": "read-002",
            "target_request_id": " ",
        },
        {
            "request_id": "read-002",
            "target_request_id": 123,
        },
    ],
)
def test_request_helper_invalid_payload(db, payload):
    db.execute("BEGIN IMMEDIATE")

    entry = LogEntry(
        index=2,
        term=1,
        command=Command(
            type=CommandType.READ_REQUEST,
            payload=payload,
        ),
    )

    with pytest.raises(StorageError):
        evaluate_read(db, entry)

    assert db.in_transaction
    db.rollback()


@pytest.mark.parametrize(
    "overrides",
    [
        {"outcome": "INVALID_OUTCOME"},
        {"applied_index": 2},
        {"result_json": "{}"},
        {"fingerprint": "invalid"},
    ],
)
def test_request_helper_corrupted_result(db, overrides):
    db.execute("BEGIN IMMEDIATE")
    seed_request_result(db, **overrides)

    with pytest.raises(StorageError):
        evaluate_read(db, make_request_read())

    assert db.in_transaction
    db.rollback()


def commit_entries(db, entries, commit_index):
    """Persist log entries and the durable commit watermark."""

    store = SQLiteStore(db)
    store.persist_term_vote(1, None)

    assert store.append_or_replace(0, 0, entries) is True

    store.persist_commit(commit_index)


def make_booking_entry(
    index=1,
    request_id="booking-001",
    seat_id="A02",
):
    return LogEntry(
        index=index,
        term=1,
        command=Command(
            type=CommandType.BOOK,
            payload={
                "request_id": request_id,
                "client_id": "client-001",
                "event_id": "event-1",
                "seat_id": seat_id,
            },
        ),
    )


def test_rd01_apply_fresh_event_read(db):
    commit_entries(
        db,
        [make_seats_read()],
        1,
    )

    results = BookingStateMachine(db).apply_through(1)

    assert len(results) == 1

    result = results[0]

    assert result.log_index == 1
    assert result.log_term == 1
    assert result.request_id == "read-001"
    assert result.outcome_code == "OK"
    assert result.original_applied_index == 1
    assert result.replayed is False

    assert len(result.result_data["seats"]) == 100

    assert all(
        seat["available"] is True
        for seat in result.result_data["seats"]
    )

    assert SQLiteStore(db).load().last_applied == 1
    assert not db.in_transaction


def test_rd02_read_after_committed_booking(db):
    entries = [
        make_booking_entry(),
        make_seats_read(index=2),
    ]

    commit_entries(db, entries, 2)

    results = BookingStateMachine(db).apply_through(2)

    assert len(results) == 2
    assert results[0].outcome_code == "CONFIRMED"

    read_result = results[1]

    assert read_result.log_index == 2
    assert read_result.outcome_code == "OK"

    availability = {
        seat["seat_id"]: seat["available"]
        for seat in read_result.result_data["seats"]
    }

    assert availability["A02"] is False
    assert availability["A01"] is True
    assert SQLiteStore(db).load().last_applied == 2


def test_rd06_read_confirmed_booking_request(db):
    entries = [
        make_booking_entry(),
        make_request_read(index=2),
    ]

    commit_entries(db, entries, 2)

    results = BookingStateMachine(db).apply_through(2)

    booking_result, read_result = results

    assert read_result.outcome_code == "CONFIRMED"
    assert read_result.request_id == "read-002"
    assert read_result.result_data == booking_result.result_data

    assert read_result.log_index == 2
    assert read_result.original_applied_index == 1
    assert read_result.replayed is False

    assert SQLiteStore(db).load().last_applied == 2

    count = db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert count == 1


def test_rd05_rd08_missing_read_targets(db):
    entries = [
        make_seats_read(
            index=1,
            event_id="missing-event",
        ),
        make_request_read(
            index=2,
            target_request_id="missing-request",
        ),
    ]

    commit_entries(db, entries, 2)

    results = BookingStateMachine(db).apply_through(2)

    assert len(results) == 2
    assert results[0].outcome_code == "EVENT_NOT_FOUND"
    assert results[1].outcome_code == "REQUEST_NOT_FOUND"

    assert results[0].log_index == 1
    assert results[1].log_index == 2

    assert SQLiteStore(db).load().last_applied == 2

    for table in ("bookings", "request_results"):
        count = db.execute(
            f"SELECT COUNT(*) FROM {table}"
        ).fetchone()[0]

        assert count == 0

    assert not db.in_transaction


def test_rd03_rd04_rd10_read_order_within_batch(db):
    entries = [
        make_seats_read(
            index=1,
            request_id="read-before",
        ),
        make_booking_entry(index=2),
        make_seats_read(
            index=3,
            request_id="read-after",
        ),
    ]

    commit_entries(db, entries, 3)

    results = BookingStateMachine(db).apply_through(3)

    before, booking, after = results

    before_availability = {
        seat["seat_id"]: seat["available"]
        for seat in before.result_data["seats"]
    }

    after_availability = {
        seat["seat_id"]: seat["available"]
        for seat in after.result_data["seats"]
    }

    assert before.request_id == "read-before"
    assert before.log_index == 1
    assert before_availability["A02"] is True

    assert booking.outcome_code == "CONFIRMED"

    assert after.request_id == "read-after"
    assert after.log_index == 3
    assert after_availability["A02"] is False

    assert SQLiteStore(db).load().last_applied == 3


def test_request_read_before_and_after_booking(db):
    entries = [
        make_request_read(
            index=1,
            request_id="read-before",
        ),
        make_booking_entry(index=2),
        make_request_read(
            index=3,
            request_id="read-after",
        ),
    ]

    commit_entries(db, entries, 3)

    results = BookingStateMachine(db).apply_through(3)

    assert results[0].outcome_code == "REQUEST_NOT_FOUND"
    assert results[1].outcome_code == "CONFIRMED"
    assert results[2].outcome_code == "CONFIRMED"

    assert results[2].request_id == "read-after"
    assert results[2].original_applied_index == 2


def test_rd07_read_rejected_booking_request(db):
    entries = [
        make_booking_entry(
            index=1,
            request_id="booking-001",
        ),
        make_booking_entry(
            index=2,
            request_id="booking-002",
        ),
        make_request_read(
            index=3,
            target_request_id="booking-002",
        ),
    ]

    commit_entries(db, entries, 3)

    results = BookingStateMachine(db).apply_through(3)

    assert results[0].outcome_code == "CONFIRMED"
    assert results[1].outcome_code == "SEAT_ALREADY_BOOKED"

    read_result = results[2]

    assert read_result.outcome_code == "SEAT_ALREADY_BOOKED"
    assert read_result.result_data == results[1].result_data
    assert read_result.original_applied_index == 2
    assert read_result.replayed is False

    booking_count = db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    assert booking_count == 1


def test_rd11_uncommitted_read_is_not_applied(db):
    entries = [
        make_booking_entry(index=1),
        make_seats_read(index=2),
    ]

    commit_entries(db, entries, 1)

    machine = BookingStateMachine(db)

    results = machine.apply_through(1)

    assert len(results) == 1
    assert results[0].outcome_code == "CONFIRMED"

    with pytest.raises(
        ValueError,
        match="exceeds durable commit index",
    ):
        machine.apply_through(2)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 1
    assert snapshot.last_applied == 1
    assert snapshot.last_log_index == 2

    assert not db.in_transaction

    SQLiteStore(db).persist_commit(2)

    results = machine.apply_through(2)

    assert len(results) == 1
    assert results[0].outcome_code == "OK"
    assert results[0].log_index == 2
    assert SQLiteStore(db).load().last_applied == 2


def test_rd12_rd13_reads_are_transient(db):
    entries = [
        make_seats_read(
            index=1,
            request_id="read-001",
        ),
        make_seats_read(
            index=2,
            request_id="read-002",
        ),
    ]

    commit_entries(db, entries, 2)

    machine = BookingStateMachine(db)

    results = machine.apply_through(2)

    assert len(results) == 2
    assert results[0].request_id == "read-001"
    assert results[1].request_id == "read-002"

    assert results[0].replayed is False
    assert results[1].replayed is False

    assert SQLiteStore(db).load().last_applied == 2

    booking_count = db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    request_count = db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert booking_count == 0
    assert request_count == 0

    assert machine.apply_through(2) == []
    assert not db.in_transaction


def test_rd14_read_application_failure_rolls_back(db):
    entries = [
        make_booking_entry(index=1),
        make_seats_read(index=2),
    ]

    commit_entries(db, entries, 2)

    machine = BookingStateMachine(db)

    machine.apply_through(1)

    db.execute(
        """
        CREATE TRIGGER fail_read_application
        BEFORE UPDATE OF last_applied ON state_metadata
        WHEN NEW.last_applied = 2
        BEGIN
            SELECT RAISE(ABORT, 'Simulated read failure');
        END
        """
    )

    db.commit()

    with pytest.raises(
        StorageError,
        match="Failed to apply log entry 2",
    ):
        machine.apply_through(2)

    snapshot = SQLiteStore(db).load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1
    assert not db.in_transaction

    assert db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0] == 1

    assert db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0] == 1

    db.execute(
        "DROP TRIGGER fail_read_application"
    )

    db.commit()

    results = machine.apply_through(2)

    assert len(results) == 1
    assert results[0].log_index == 2
    assert results[0].outcome_code == "OK"
    assert SQLiteStore(db).load().last_applied == 2
    assert not db.in_transaction


def test_rd15_rd17_identical_replica_read_results(tmp_path):
    entries = [
        make_booking_entry(index=1),
        make_seats_read(index=2),
        make_request_read(index=3),
    ]

    with (
        closing(
            sqlite3.connect(tmp_path / "replica-a.db")
        ) as first,
        closing(
            sqlite3.connect(tmp_path / "replica-b.db")
        ) as second,
    ):
        initialize(first)
        initialize(second)

        commit_entries(first, entries, 3)
        commit_entries(second, entries, 3)

        first_machine = BookingStateMachine(first)
        second_machine = BookingStateMachine(second)

        first_results = first_machine.apply_through(3)

        second_results = (
            second_machine.apply_through(1)
            + second_machine.apply_through(2)
            + second_machine.apply_through(3)
        )

        assert first_results == second_results

        seat_ids = [
            seat["seat_id"]
            for seat in first_results[1].result_data["seats"]
        ]

        assert len(seat_ids) == 100
        assert seat_ids == sorted(seat_ids)

        assert SQLiteStore(first).load().last_applied == 3
        assert SQLiteStore(second).load().last_applied == 3

        for table in ("bookings", "request_results"):
            first_rows = first.execute(
                f"SELECT * FROM {table} ORDER BY request_id"
            ).fetchall()

            second_rows = second.execute(
                f"SELECT * FROM {table} ORDER BY request_id"
            ).fetchall()

            assert first_rows == second_rows


def test_rd16_read_application_after_restart(tmp_path):
    database_path = tmp_path / "restart.db"

    entries = [
        make_booking_entry(index=1),
        make_seats_read(index=2),
        make_request_read(index=3),
    ]

    with closing(
        sqlite3.connect(database_path)
    ) as db:
        initialize(db)
        commit_entries(db, entries, 3)

        results = BookingStateMachine(db).apply_through(2)

        assert len(results) == 2

        snapshot = SQLiteStore(db).load()

        assert snapshot.commit_index == 3
        assert snapshot.last_applied == 2

    with closing(
        sqlite3.connect(database_path)
    ) as reopened:
        initialize(reopened)

        machine = BookingStateMachine(reopened)

        snapshot = SQLiteStore(reopened).load()

        assert snapshot.commit_index == 3
        assert snapshot.last_applied == 2

        results = machine.apply_through(3)

        assert len(results) == 1

        result = results[0]

        assert result.log_index == 3
        assert result.request_id == "read-002"
        assert result.original_applied_index == 1
        assert result.outcome_code == "CONFIRMED"

        assert result.result_data == {
            "request_id": "booking-001",
            "outcome": "CONFIRMED",
            "booking_id": "booking-001",
        }

        assert result.replayed is False
        assert machine.apply_through(3) == []

        assert SQLiteStore(reopened).load().last_applied == 3

        assert reopened.execute(
            "SELECT COUNT(*) FROM bookings"
        ).fetchone()[0] == 1

        assert reopened.execute(
            "SELECT COUNT(*) FROM request_results"
        ).fetchone()[0] == 1


def test_rd18_book_noop_and_read_compatibility(db):
    entries = [
        make_booking_entry(index=1),
        LogEntry(
            index=2,
            term=1,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
        make_booking_entry(index=3),
        make_request_read(index=4),
    ]

    commit_entries(db, entries, 4)

    results = BookingStateMachine(db).apply_through(4)

    assert len(results) == 3

    original, duplicate, read_result = results

    assert original.log_index == 1
    assert original.outcome_code == "CONFIRMED"
    assert original.replayed is False

    assert duplicate.log_index == 3
    assert duplicate.replayed is True
    assert duplicate.original_applied_index == 1
    assert duplicate.result_data == original.result_data

    assert read_result.log_index == 4
    assert read_result.outcome_code == "CONFIRMED"
    assert read_result.replayed is False
    assert read_result.result_data == original.result_data

    assert SQLiteStore(db).load().last_applied == 4

    assert db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0] == 1

    assert db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0] == 1

    assert not db.in_transaction
