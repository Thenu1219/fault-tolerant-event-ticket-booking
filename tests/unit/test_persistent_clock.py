"""Tests for persistent Lamport clock and restart continuity."""

import sqlite3
from contextlib import closing

import pytest

from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.wall_clock import WallClock
from src.replication.schema import initialize
from src.replication.storage import SQLiteStore, StorageError


@pytest.fixture
def db(tmp_path):
    connection = sqlite3.connect(tmp_path / "node.db")

    try:
        initialize(connection)
        yield connection
    finally:
        connection.close()


@pytest.fixture
def store(db):
    return SQLiteStore(db)


@pytest.fixture
def clock(store):
    return PersistentLamportClock(store)


def test_pc01_initialize_fresh_database(store, clock):
    assert clock.value == 0
    assert store.load_clock() == 0


def test_pc02_restore_existing_counter(store):
    store.persist_clock(25)

    clock = PersistentLamportClock(store)

    assert clock.value == 25


def test_pc03_local_event_persisted(store, clock):
    assert clock.tick() == 1
    assert clock.value == 1
    assert store.load_clock() == 1


def test_pc04_send_event_persisted(store, clock):
    assert clock.send() == 1
    assert clock.value == 1
    assert store.load_clock() == 1


def test_pc05_receive_lower_remote_timestamp(store):
    store.persist_clock(10)

    clock = PersistentLamportClock(store)

    assert clock.receive(3) == 11
    assert store.load_clock() == 11


def test_pc06_receive_higher_remote_timestamp(
    store, clock
):
    assert clock.receive(20) == 21
    assert store.load_clock() == 21


def test_pc07_receive_equal_timestamp(store):
    store.persist_clock(10)

    clock = PersistentLamportClock(store)

    assert clock.receive(10) == 11
    assert store.load_clock() == 11


@pytest.mark.parametrize(
    "remote",
    [
        -1,
        1.5,
        "1",
        True,
        False,
        None,
        2**63 - 1,
        2**63,
    ],
)
def test_pc08_invalid_remote_does_not_mutate(
    store, clock, remote
):
    clock.tick()

    with pytest.raises((TypeError, ValueError)):
        clock.receive(remote)

    assert clock.value == 1
    assert store.load_clock() == 1


@pytest.mark.parametrize(
    "operation",
    ["tick", "send", "receive"],
)
def test_pc09_persistence_failure(
    store, clock, monkeypatch, operation
):
    def fail_persistence(value):
        raise StorageError("Simulated persistence failure")

    monkeypatch.setattr(
        store,
        "persist_clock",
        fail_persistence,
    )

    with pytest.raises(StorageError):
        if operation == "receive":
            clock.receive(10)
        else:
            getattr(clock, operation)()

    assert store.load_clock() == 0


def test_pc10_clock_fails_closed_after_error(
    store, clock, monkeypatch
):
    original_persist = store.persist_clock

    def fail_persistence(value):
        raise StorageError("Simulated storage failure")

    monkeypatch.setattr(
        store,
        "persist_clock",
        fail_persistence,
    )

    with pytest.raises(StorageError):
        clock.tick()

    monkeypatch.setattr(
        store,
        "persist_clock",
        original_persist,
    )

    with pytest.raises(StorageError):
        _ = clock.value

    with pytest.raises(StorageError):
        clock.tick()

    with pytest.raises(StorageError):
        clock.send()

    with pytest.raises(StorageError):
        clock.receive(20)

    assert store.load_clock() == 0

    recovered = PersistentLamportClock(store)

    assert recovered.value == 0
    assert recovered.tick() == 1


def test_pc11_restart_after_local_event(tmp_path):
    path = tmp_path / "restart_local.db"

    with closing(sqlite3.connect(path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        clock = PersistentLamportClock(store)

        assert clock.tick() == 1
        assert clock.tick() == 2

    with closing(sqlite3.connect(path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        restored = PersistentLamportClock(store)

        assert restored.value == 2
        assert restored.tick() == 3
        assert store.load_clock() == 3


def test_pc12_restart_after_receive_event(tmp_path):
    path = tmp_path / "restart_receive.db"

    with closing(sqlite3.connect(path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        clock = PersistentLamportClock(store)

        assert clock.receive(50) == 51

    with closing(sqlite3.connect(path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        restored = PersistentLamportClock(store)

        assert restored.value == 51
        assert restored.send() == 52
        assert store.load_clock() == 52


def test_pc13_independent_node_databases(tmp_path):
    with (
        closing(
            sqlite3.connect(tmp_path / "node1.db")
        ) as first_db,
        closing(
            sqlite3.connect(tmp_path / "node2.db")
        ) as second_db,
    ):
        initialize(first_db)
        initialize(second_db)

        first_store = SQLiteStore(first_db)
        second_store = SQLiteStore(second_db)

        first = PersistentLamportClock(first_store)
        second = PersistentLamportClock(second_store)

        assert first.receive(20) == 21

        assert second.value == 0
        assert second.tick() == 1

        assert first_store.load_clock() == 21
        assert second_store.load_clock() == 1


def test_pc14_wall_clock_skew_isolation(store, clock):
    wall_clock = WallClock(lambda: 100.0)

    wall_clock.set_offset(10000)

    assert wall_clock.now() == 110.0
    assert clock.tick() == 1

    wall_clock.set_offset(-10000)

    assert wall_clock.now() == 90.0
    assert clock.send() == 2

    wall_clock.set_offset(0)

    assert wall_clock.now() == 100.0
    assert clock.receive(10) == 11

    assert store.load_clock() == 11


@pytest.mark.parametrize(
    "operation, expected",
    [
        ("tick", 1),
        ("send", 1),
        ("receive", 11),
    ],
)
def test_pc15_persistence_before_return(
    db, store, monkeypatch, operation, expected
):
    events = []

    original_persist = store.persist_clock

    path = db.execute(
        "PRAGMA database_list"
    ).fetchone()[2]

    def tracked_persist(value):
        events.append("persist_started")

        original_persist(value)

        # Verify that another connection can see the
        # committed timestamp before the caller gets it.
        with closing(sqlite3.connect(path)) as reader:
            durable_value = SQLiteStore(
                reader
            ).load_clock()

            assert durable_value == value

        events.append("persist_completed")

    monkeypatch.setattr(
        store,
        "persist_clock",
        tracked_persist,
    )

    clock = PersistentLamportClock(store)

    if operation == "receive":
        result = clock.receive(10)
    else:
        result = getattr(clock, operation)()

    events.append("timestamp_returned")

    assert result == expected

    assert events == [
        "persist_started",
        "persist_completed",
        "timestamp_returned",
    ]


@pytest.mark.parametrize(
    "invalid_value",
    [-1, True, "5", None, 2**63],
)
def test_reject_invalid_restored_counter(
    store, monkeypatch, invalid_value
):
    monkeypatch.setattr(
        store,
        "load_clock",
        lambda: invalid_value,
    )

    with pytest.raises(StorageError):
        PersistentLamportClock(store)


def test_clock_initialization_propagates_load_failure(
    store, monkeypatch
):
    def fail_load():
        raise StorageError("Cannot load durable counter")

    monkeypatch.setattr(
        store,
        "load_clock",
        fail_load,
    )

    with pytest.raises(StorageError):
        PersistentLamportClock(store)


def test_clock_rejects_timestamp_overflow(store):
    maximum = PersistentLamportClock.MAX_TIMESTAMP

    store.persist_clock(maximum)

    clock = PersistentLamportClock(store)

    with pytest.raises(OverflowError):
        clock.tick()

    assert clock.value == maximum
    assert store.load_clock() == maximum


def test_uncertain_persistence_requires_recovery(
    store, clock, monkeypatch
):
    original_persist = store.persist_clock

    def commit_then_fail(value):
        original_persist(value)

        raise StorageError(
            "Simulated uncertain persistence result"
        )

    monkeypatch.setattr(
        store,
        "persist_clock",
        commit_then_fail,
    )

    with pytest.raises(StorageError):
        clock.tick()

    assert store.load_clock() == 1

    with pytest.raises(StorageError):
        clock.send()

    monkeypatch.setattr(
        store,
        "persist_clock",
        original_persist,
    )

    recovered = PersistentLamportClock(store)

    assert recovered.value == 1
    assert recovered.tick() == 2