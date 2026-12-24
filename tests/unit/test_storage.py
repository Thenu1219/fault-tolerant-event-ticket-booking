"""Tests for durable Raft and logical clock storage."""

import sqlite3

import pytest

from src.replication.schema import initialize
from src.replication.storage import (
    SQLiteStore,
    StorageError,
    StorageSnapshot,
)
from dataclasses import FrozenInstanceError


@pytest.fixture
def db(tmp_path):
    """Create an isolated, initialized node database."""
    connection = sqlite3.connect(
        tmp_path / "node.db"
    )

    try:
        initialize(connection)
        yield connection
    finally:
        connection.close()


@pytest.fixture
def store(db):
    """Create a storage adapter for the test database."""
    return SQLiteStore(db)


def test_st01_load_fresh_database(store):
    snapshot = store.load()

    assert snapshot == StorageSnapshot(
        current_term=0,
        voted_for=None,
        commit_index=0,
        last_applied=0,
        last_log_index=0,
        last_log_term=0,
    )


def test_st02_load_empty_raft_log(db, store):
    count = db.execute(
        "SELECT COUNT(*) FROM raft_log"
    ).fetchone()[0]

    assert count == 0

    snapshot = store.load()

    assert snapshot.last_log_index == 0
    assert snapshot.last_log_term == 0


def test_st03_load_populated_log(db, store):
    with db:
        db.executemany(
            """
            INSERT INTO raft_log (
                log_index,
                term,
                command_json
            )
            VALUES (?, ?, ?)
            """,
            [
                (1, 1, "{}"),
                (2, 1, "{}"),
                (3, 2, "{}"),
            ],
        )

        db.execute(
            """
            UPDATE raft_metadata
            SET current_term = 2,
                commit_index = 2
            WHERE singleton = 1
            """
        )

        db.execute(
            """
            UPDATE state_metadata
            SET last_applied = 1
            WHERE singleton = 1
            """
        )

    snapshot = store.load()

    assert snapshot.current_term == 2
    assert snapshot.voted_for is None
    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1
    assert snapshot.last_log_index == 3
    assert snapshot.last_log_term == 2


def test_st04_persist_term_and_vote(db, store):
    store.persist_term_vote(5, "node1")

    snapshot = store.load()

    assert snapshot.current_term == 5
    assert snapshot.voted_for == "node1"

    row = db.execute(
        """
        SELECT current_term, voted_for
        FROM raft_metadata
        WHERE singleton = 1
        """
    ).fetchone()

    assert tuple(row) == (5, "node1")
    assert not db.in_transaction


def test_st05_persist_higher_term_without_vote(store):
    store.persist_term_vote(5, "node1")

    store.persist_term_vote(6, None)

    snapshot = store.load()

    assert snapshot.current_term == 6
    assert snapshot.voted_for is None


def test_st06_identical_same_term_vote_is_idempotent(
    db, store
):
    store.persist_term_vote(5, "node1")

    before = store.load()
    changes_before = db.total_changes

    store.persist_term_vote(5, "node1")

    assert store.load() == before
    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_st07_reject_conflicting_same_term_vote(
    db, store
):
    store.persist_term_vote(5, "node1")

    before = store.load()

    with pytest.raises(ValueError):
        store.persist_term_vote(5, "node2")

    assert store.load() == before
    assert not db.in_transaction


def test_st08_reject_clearing_same_term_vote(
    db, store
):
    store.persist_term_vote(5, "node1")

    before = store.load()

    with pytest.raises(ValueError):
        store.persist_term_vote(5, None)

    assert store.load() == before
    assert not db.in_transaction


def test_st09_reject_term_regression(db, store):
    store.persist_term_vote(5, "node1")

    before = store.load()

    with pytest.raises(ValueError):
        store.persist_term_vote(4, "node1")

    assert store.load() == before
    assert not db.in_transaction


def test_first_vote_in_existing_term(store):
    store.persist_term_vote(5, None)

    store.persist_term_vote(5, "node2")

    snapshot = store.load()

    assert snapshot.current_term == 5
    assert snapshot.voted_for == "node2"


def test_st10_reopen_database_after_vote(tmp_path):
    path = tmp_path / "restart.db"

    connection = sqlite3.connect(path)

    try:
        initialize(connection)
        store = SQLiteStore(connection)

        store.persist_term_vote(5, "node2")
    finally:
        connection.close()

    reopened = sqlite3.connect(path)

    try:
        restored = SQLiteStore(reopened).load()

        assert restored.current_term == 5
        assert restored.voted_for == "node2"
    finally:
        reopened.close()


@pytest.mark.parametrize(
    ("term", "voted_for"),
    [
        (-1, None),
        (True, None),
        (1.5, None),
        ("5", None),
        (2**63, None),
        (5, ""),
        (5, "   "),
        (5, 123),
        (5, False),
    ],
)
def test_st11_reject_invalid_term_or_vote(
    db, store, term, voted_for
):
    store.persist_term_vote(2, "node1")

    before = store.load()
    changes_before = db.total_changes

    with pytest.raises(ValueError):
        store.persist_term_vote(term, voted_for)

    assert store.load() == before
    assert db.total_changes == changes_before
    assert not db.in_transaction


@pytest.mark.parametrize(
    ("commit_index", "last_applied"),
    [
        (1, 0),
        (0, 1),
    ],
)
def test_st12_reject_invalid_progress_watermarks(
    db, store, commit_index, last_applied
):
    with db:
        db.execute(
            """
            UPDATE raft_metadata
            SET commit_index = ?
            WHERE singleton = 1
            """,
            (commit_index,),
        )

        db.execute(
            """
            UPDATE state_metadata
            SET last_applied = ?
            WHERE singleton = 1
            """,
            (last_applied,),
        )

    with pytest.raises(StorageError):
        store.load()


@pytest.mark.parametrize(
    "delete_statement",
    [
        "DELETE FROM raft_metadata WHERE singleton = 1",
        "DELETE FROM state_metadata WHERE singleton = 1",
    ],
)
def test_st13_reject_missing_metadata(
    db, store, delete_statement
):
    with db:
        db.execute(delete_statement)

    with pytest.raises(StorageError):
        store.load()


def test_st14_write_failure_rolls_back(db, store):
    store.persist_term_vote(5, "node1")

    before = store.load()

    with db:
        db.execute(
            """
            CREATE TEMP TRIGGER fail_raft_metadata_update
            AFTER UPDATE ON raft_metadata
            BEGIN
                SELECT RAISE(
                    FAIL,
                    'Simulated metadata write failure'
                );
            END
            """
        )

    with pytest.raises(StorageError):
        store.persist_term_vote(6, "node2")

    assert store.load() == before
    assert not db.in_transaction

    row = db.execute(
        """
        SELECT current_term, voted_for
        FROM raft_metadata
        WHERE singleton = 1
        """
    ).fetchone()

    assert tuple(row) == (5, "node1")

    with db:
        db.execute(
            "DROP TRIGGER fail_raft_metadata_update"
        )

    store.persist_term_vote(6, "node2")

    restored = store.load()

    assert restored.current_term == 6
    assert restored.voted_for == "node2"


def test_st15_load_initial_logical_clock(store):
    assert store.load_clock() == 0


def test_st16_persist_logical_clock(db, store):
    store.persist_clock(10)

    assert store.load_clock() == 10

    row = db.execute(
        """
        SELECT lamport
        FROM clock_metadata
        WHERE singleton = 1
        """
    ).fetchone()

    assert row[0] == 10
    assert not db.in_transaction


def test_st17_reopen_database_after_clock_write(tmp_path):
    path = tmp_path / "clock_restart.db"

    connection = sqlite3.connect(path)

    try:
        initialize(connection)
        store = SQLiteStore(connection)

        store.persist_clock(42)
    finally:
        connection.close()

    reopened = sqlite3.connect(path)

    try:
        restored = SQLiteStore(reopened)

        assert restored.load_clock() == 42
    finally:
        reopened.close()


def test_st18_reject_logical_clock_regression(db, store):
    store.persist_clock(10)

    changes_before = db.total_changes

    with pytest.raises(ValueError):
        store.persist_clock(9)

    assert store.load_clock() == 10
    assert db.total_changes == changes_before
    assert not db.in_transaction


@pytest.mark.parametrize(
    "value",
    [
        -1,
        True,
        False,
        1.5,
        "10",
        None,
        2**63,
    ],
)
def test_st19_reject_invalid_clock_input(
    db, store, value
):
    store.persist_clock(10)

    changes_before = db.total_changes

    with pytest.raises(ValueError):
        store.persist_clock(value)

    assert store.load_clock() == 10
    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_st20_independent_node_databases(tmp_path):
    db1 = sqlite3.connect(tmp_path / "node1.db")
    db2 = sqlite3.connect(tmp_path / "node2.db")

    try:
        initialize(db1)
        initialize(db2)

        store1 = SQLiteStore(db1)
        store2 = SQLiteStore(db2)

        store1.persist_term_vote(5, "node1")
        store1.persist_clock(20)

        assert store2.load() == StorageSnapshot(
            current_term=0,
            voted_for=None,
            commit_index=0,
            last_applied=0,
            last_log_index=0,
            last_log_term=0,
        )
        assert store2.load_clock() == 0

        store2.persist_term_vote(3, "node2")
        store2.persist_clock(7)

        assert store1.load().current_term == 5
        assert store1.load().voted_for == "node1"
        assert store1.load_clock() == 20

        assert store2.load().current_term == 3
        assert store2.load().voted_for == "node2"
        assert store2.load_clock() == 7

    finally:
        db1.close()
        db2.close()


def test_st21_failed_persistence_preserves_prior_state(
    db, store
):
    store.persist_term_vote(5, "node1")
    store.persist_clock(10)

    raft_before = store.load()

    with db:
        db.execute(
            """
            CREATE TEMP TRIGGER fail_clock_update
            AFTER UPDATE ON clock_metadata
            BEGIN
                SELECT RAISE(
                    FAIL,
                    'Simulated clock write failure'
                );
            END
            """
        )

    with pytest.raises(StorageError):
        store.persist_clock(20)

    assert store.load_clock() == 10
    assert store.load() == raft_before
    assert not db.in_transaction

    with db:
        db.execute(
            "DROP TRIGGER fail_clock_update"
        )

    store.persist_clock(20)

    assert store.load_clock() == 20
    assert store.load() == raft_before


def test_identical_clock_value_is_idempotent(db, store):
    store.persist_clock(10)

    changes_before = db.total_changes

    store.persist_clock(10)

    assert store.load_clock() == 10
    assert db.total_changes == changes_before
    assert not db.in_transaction


def test_missing_clock_metadata_fails_closed(db, store):
    with db:
        db.execute(
            """
            DELETE FROM clock_metadata
            WHERE singleton = 1
            """
        )

    with pytest.raises(StorageError):
        store.load_clock()

    with pytest.raises(StorageError):
        store.persist_clock(10)

    assert not db.in_transaction


def test_clock_persistence_preserves_external_transaction(
    db, store
):
    db.execute("BEGIN")

    try:
        db.execute(
            """
            UPDATE clock_metadata
            SET lamport = 5
            WHERE singleton = 1
            """
        )

        with pytest.raises(StorageError):
            store.persist_clock(10)

        assert db.in_transaction
        assert store.load_clock() == 5

    finally:
        db.rollback()

    assert store.load_clock() == 0


def test_explicit_autocommit_mode(tmp_path):
    path = tmp_path / "autocommit.db"

    connection = sqlite3.connect(path)

    try:
        initialize(connection)
        connection.autocommit = True

        store = SQLiteStore(connection)

        store.persist_term_vote(5, "node1")
        assert not connection.in_transaction

        store.persist_clock(20)
        assert not connection.in_transaction

    finally:
        connection.close()

    reopened = sqlite3.connect(path)

    try:
        store = SQLiteStore(reopened)

        assert store.load().current_term == 5
        assert store.load().voted_for == "node1"
        assert store.load_clock() == 20

    finally:
        reopened.close()


def test_autocommit_mode_write_failure(db, store):
    db.autocommit = True

    store.persist_clock(10)

    db.execute(
        """
        CREATE TEMP TRIGGER fail_autocommit_update
        AFTER UPDATE ON clock_metadata
        BEGIN
            SELECT RAISE(FAIL, 'Simulated failure');
        END
        """
    )

    with pytest.raises(StorageError):
        store.persist_clock(20)

    assert store.load_clock() == 10
    assert not db.in_transaction


def test_raft_persistence_preserves_external_transaction(
    db, store
):
    db.execute("BEGIN")

    try:
        db.execute(
            """
            UPDATE raft_metadata
            SET current_term = 5,
                voted_for = 'node1'
            WHERE singleton = 1
            """
        )

        with pytest.raises(StorageError):
            store.persist_term_vote(6, "node2")

        assert db.in_transaction
        assert store.load().current_term == 5
        assert store.load().voted_for == "node1"

    finally:
        db.rollback()

    assert store.load().current_term == 0
    assert store.load().voted_for is None


def test_storage_snapshot_is_immutable(store):
    snapshot = store.load()

    with pytest.raises(FrozenInstanceError):
        snapshot.current_term = 10

    assert snapshot.current_term == 0
    assert store.load().current_term == 0
