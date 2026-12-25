"""Tests for durable Raft log storage."""

import sqlite3

import pytest

from src.common.schemas import Command, CommandType, LogEntry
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


def make_entry(index, term):
    return LogEntry(
        index=index,
        term=term,
        command=Command(
            type=CommandType.NOOP,
            payload={},
        ),
    )


def seed_log(db, entries):
    """Insert valid log entries directly for read tests."""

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
                (
                    entry.index,
                    entry.term,
                    entry.command.model_dump_json(),
                )
                for entry in entries
            ],
        )


def test_lg01_read_sentinel_term(store):
    assert store.term_at(0) == 0


def test_lg02_read_existing_entry_term(db, store):
    seed_log(db, [make_entry(1, 2)])

    assert store.term_at(1) == 2


def test_lg03_read_nonexistent_entry(store):
    assert store.term_at(10) is None


def test_lg04_read_ordered_log_entries(db, store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    seed_log(db, list(reversed(entries)))

    assert store.entries_from(1) == entries
    assert store.entries_from(2) == entries[1:]
    assert store.entries_from(4) == []


@pytest.mark.parametrize(
    "index",
    [-1, True, 1.5, "1", None, 2**63],
)
def test_term_at_rejects_invalid_index(store, index):
    with pytest.raises(ValueError):
        store.term_at(index)


@pytest.mark.parametrize(
    "index",
    [0, -1, True, 1.5, "1", None, 2**63],
)
def test_entries_from_rejects_invalid_index(store, index):
    with pytest.raises(ValueError):
        store.entries_from(index)


def test_entries_from_rejects_invalid_command(db, store):
    with db:
        db.execute(
            """
            INSERT INTO raft_log (
                log_index,
                term,
                command_json
            )
            VALUES (?, ?, ?)
            """,
            (1, 1, "{}"),
        )

    with pytest.raises(StorageError):
        store.entries_from(1)


def test_entries_from_empty_log(store):
    assert store.entries_from(1) == []


def test_term_at_rejects_invalid_persisted_term(db, store):
    with db:
        db.execute(
            """
            INSERT INTO raft_log (
                log_index,
                term,
                command_json
            )
            VALUES (?, ?, ?)
            """,
            (1, 0, "{}"),
        )

    with pytest.raises(StorageError):
        store.term_at(1)


def test_lg05_append_first_entry(store):
    entry = make_entry(1, 1)

    assert store.append_or_replace(0, 0, [entry])
    assert store.entries_from(1) == [entry]


def test_lg06_append_multiple_entries(store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, entries)
    assert store.entries_from(1) == entries


def test_lg07_reject_incorrect_previous_term(store):
    original = [make_entry(1, 1)]

    assert store.append_or_replace(0, 0, original)

    assert not store.append_or_replace(
        1, 2, [make_entry(2, 2)]
    )

    assert store.entries_from(1) == original


def test_lg08_reject_missing_previous_index(store):
    assert not store.append_or_replace(
        5, 1, [make_entry(6, 1)]
    )

    assert store.entries_from(1) == []


def test_lg09_reject_noncontiguous_indices(store):
    with pytest.raises(ValueError):
        store.append_or_replace(
            0,
            0,
            [make_entry(1, 1), make_entry(3, 1)],
        )

    assert store.entries_from(1) == []


def test_lg10_reject_invalid_command_data(store):
    invalid_command = Command.model_construct(
        type="INVALID",
        payload={},
    )

    entry = LogEntry.model_construct(
        index=1,
        term=1,
        command=invalid_command,
    )

    with pytest.raises(ValueError):
        store.append_or_replace(0, 0, [entry])

    assert store.entries_from(1) == []


def test_lg11_repeat_identical_append(db, store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
    ]

    assert store.append_or_replace(0, 0, entries)

    changes_before = db.total_changes

    assert store.append_or_replace(0, 0, entries)

    assert store.entries_from(1) == entries
    assert db.total_changes == changes_before


def test_lg12_matching_entries_extend_log(store):
    first = make_entry(1, 1)
    second = make_entry(2, 1)
    third = make_entry(3, 2)

    assert store.append_or_replace(
        0, 0, [first, second]
    )

    assert store.append_or_replace(
        1, 1, [second, third]
    )

    assert store.entries_from(1) == [
        first, second, third
    ]


def test_lg13_replace_conflicting_suffix(store):
    original = [
        make_entry(1, 1),
        make_entry(2, 2),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, original)

    replacement = [make_entry(2, 3)]

    assert store.append_or_replace(
        1, 1, replacement
    )

    assert store.entries_from(1) == [
        original[0],
        replacement[0],
    ]


def test_lg14_preserve_matching_prefix(store):
    original = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, original)

    replacement = make_entry(3, 3)

    assert store.append_or_replace(
        0,
        0,
        [original[0], original[1], replacement],
    )

    assert store.entries_from(1) == [
        original[0],
        original[1],
        replacement,
    ]


def test_lg15_reject_committed_entry_replacement(
    db, store
):
    original = [
        make_entry(1, 1),
        make_entry(2, 1),
    ]

    assert store.append_or_replace(0, 0, original)

    with db:
        db.execute(
            """
            UPDATE raft_metadata
            SET commit_index = 2
            WHERE singleton = 1
            """
        )

    assert not store.append_or_replace(
        1,
        1,
        [make_entry(2, 2)],
    )

    assert store.entries_from(1) == original
    assert store.load().commit_index == 2


def test_lg16_empty_append_preserves_suffix(store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, entries)

    assert store.append_or_replace(1, 1, [])

    assert store.entries_from(1) == entries


def test_lg17_shorter_matching_append_preserves_suffix(
    store,
):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, entries)

    assert store.append_or_replace(
        0, 0, entries[:2]
    )

    assert store.entries_from(1) == entries


def test_lg18_reject_same_index_term_different_command(
    store,
):
    original = make_entry(1, 1)

    assert store.append_or_replace(
        0, 0, [original]
    )

    changed = LogEntry(
        index=1,
        term=1,
        command=Command(
            type=CommandType.NOOP,
            payload={"different": True},
        ),
    )

    with pytest.raises(StorageError):
        store.append_or_replace(
            0, 0, [changed]
        )

    assert store.entries_from(1) == [original]


def test_lg19_suffix_replacement_failure_rolls_back(
    db, store
):
    original = [
        make_entry(1, 1),
        make_entry(2, 2),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, original)

    with db:
        db.execute(
            """
            CREATE TRIGGER fail_log_insert
            BEFORE INSERT ON raft_log
            WHEN NEW.log_index = 3
            BEGIN
                SELECT RAISE(ABORT, 'Simulated failure');
            END
            """
        )

    replacement = [
        make_entry(2, 3),
        make_entry(3, 3),
    ]

    with pytest.raises(StorageError):
        store.append_or_replace(
            1, 1, replacement
        )

    assert store.entries_from(1) == original
    assert not db.in_transaction


def test_lg20_log_survives_database_reopening(
    tmp_path,
):
    path = tmp_path / "restart.db"

    entries = [
        make_entry(1, 1),
        make_entry(2, 2),
    ]

    connection = sqlite3.connect(path)

    try:
        initialize(connection)
        store = SQLiteStore(connection)

        store.persist_term_vote(2, None)

        assert store.append_or_replace(
            0, 0, entries
        )

    finally:
        connection.close()

    connection = sqlite3.connect(path)

    try:
        initialize(connection)
        restored = SQLiteStore(connection)

        assert restored.entries_from(1) == entries
        assert restored.term_at(2) == 2
        assert restored.load().last_log_index == 2
        assert restored.load().last_log_term == 2

    finally:
        connection.close()


def test_lg21_advance_commit_index(store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
        make_entry(3, 2),
    ]

    assert store.append_or_replace(0, 0, entries)

    store.persist_commit(2)

    snapshot = store.load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 0
    assert snapshot.last_log_index == 3


def test_lg22_repeat_commit_index(db, store):
    assert store.append_or_replace(
        0, 0, [make_entry(1, 1)]
    )

    store.persist_commit(1)

    changes_before = db.total_changes

    store.persist_commit(1)

    assert store.load().commit_index == 1
    assert db.total_changes == changes_before


def test_lg23_reject_commit_index_regression(store):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
    ]

    assert store.append_or_replace(0, 0, entries)

    store.persist_commit(2)

    with pytest.raises(ValueError):
        store.persist_commit(1)

    assert store.load().commit_index == 2


def test_lg24_reject_commit_beyond_last_log_index(store):
    assert store.append_or_replace(
        0, 0, [make_entry(1, 1)]
    )

    with pytest.raises(ValueError):
        store.persist_commit(2)

    assert store.load().commit_index == 0


def test_lg25_commit_survives_database_reopening(
    tmp_path,
):
    path = tmp_path / "commit_restart.db"

    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
    ]

    connection = sqlite3.connect(path)

    try:
        initialize(connection)

        store = SQLiteStore(connection)
        store.persist_term_vote(1, None)

        assert store.append_or_replace(
            0, 0, entries
        )

        store.persist_commit(2)

    finally:
        connection.close()

    connection = sqlite3.connect(path)

    try:
        initialize(connection)

        restored = SQLiteStore(connection)

        assert restored.load().commit_index == 2
        assert restored.entries_from(1) == entries

        restored.persist_term_vote(2, None)

        assert not restored.append_or_replace(
            1,
            1,
            [make_entry(2, 2)],
        )

        assert restored.entries_from(1) == entries
        assert restored.load().commit_index == 2

    finally:
        connection.close()


@pytest.mark.parametrize(
    "index",
    [-1, True, 1.5, "1", None, 2**63],
)
def test_lg26_reject_invalid_commit_index(store, index):
    with pytest.raises(ValueError):
        store.persist_commit(index)

    assert store.load().commit_index == 0


@pytest.mark.parametrize(
    "prev_index, prev_term",
    [
        (-1, 0),
        (True, 0),
        (0, -1),
        (0, True),
    ],
)
def test_lg26_reject_invalid_prefix_metadata(
    store, prev_index, prev_term
):
    with pytest.raises(ValueError):
        store.append_or_replace(
            prev_index, prev_term, []
        )

    assert store.entries_from(1) == []


@pytest.mark.parametrize(
    "index, term",
    [
        (0, 1),
        (1, 0),
    ],
)
def test_lg26_reject_invalid_entry_metadata(
    store, index, term
):
    entry = LogEntry.model_construct(
        index=index,
        term=term,
        command=Command(
            type=CommandType.NOOP,
            payload={},
        ),
    )

    with pytest.raises(ValueError):
        store.append_or_replace(0, 0, [entry])

    assert store.entries_from(1) == []


def test_lg27_independent_node_log_storage(tmp_path):
    first_db = sqlite3.connect(
        tmp_path / "node1.db"
    )

    second_db = sqlite3.connect(
        tmp_path / "node2.db"
    )

    try:
        initialize(first_db)
        initialize(second_db)

        first = SQLiteStore(first_db)
        second = SQLiteStore(second_db)

        first.persist_term_vote(1, None)

        entry = make_entry(1, 1)

        assert first.append_or_replace(
            0, 0, [entry]
        )

        first.persist_commit(1)

        assert first.entries_from(1) == [entry]
        assert first.load().commit_index == 1

        assert second.entries_from(1) == []
        assert second.load().commit_index == 0
        assert second.load().last_log_index == 0

    finally:
        first_db.close()
        second_db.close()


def test_commit_persistence_failure_rolls_back(
    db, store
):
    entries = [
        make_entry(1, 1),
        make_entry(2, 1),
    ]

    assert store.append_or_replace(0, 0, entries)

    store.persist_commit(1)

    with db:
        db.execute(
            """
            CREATE TRIGGER fail_commit_update
            BEFORE UPDATE OF commit_index
            ON raft_metadata
            BEGIN
                SELECT RAISE(ABORT, 'Simulated failure');
            END
            """
        )

    with pytest.raises(StorageError):
        store.persist_commit(2)

    assert store.load().commit_index == 1
    assert store.entries_from(1) == entries
    assert not db.in_transaction


@pytest.mark.parametrize(
    "operation",
    ["append", "commit"],
)
def test_log_writes_preserve_external_transaction(
    db, store, operation
):
    db.execute("BEGIN IMMEDIATE")

    try:
        with pytest.raises(StorageError):
            if operation == "append":
                store.append_or_replace(
                    0, 0, [make_entry(1, 1)]
                )
            else:
                store.persist_commit(0)

        assert db.in_transaction

    finally:
        db.execute("ROLLBACK")

    assert store.entries_from(1) == []
    assert store.load().commit_index == 0


def test_reject_commit_with_missing_log_entries(
    db, store
):
    seed_log(
        db,
        [
            make_entry(1, 1),
            make_entry(3, 1),
        ],
    )

    with pytest.raises(StorageError):
        store.persist_commit(3)

    assert store.load().commit_index == 0
    assert not db.in_transaction
