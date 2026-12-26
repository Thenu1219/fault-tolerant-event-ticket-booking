"""Tests for local Raft state management."""

import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import NodeRole
from src.consensus.state import RaftState
from src.replication.schema import initialize
from src.replication.storage import (
    SQLiteStore,
    StorageError,
    StorageSnapshot,
)

class FakeStorage:
    """Test-only implementation of the storage interface."""

    def __init__(self) -> None:
        self.snapshot = StorageSnapshot(
            current_term=0,
            voted_for=None,
            commit_index=0,
            last_applied=0,
            last_log_index=0,
            last_log_term=0,
        )

        self.load_calls = 0
        self.persist_calls = []

    def load(self) -> StorageSnapshot:
        self.load_calls += 1
        return self.snapshot

    def persist_term_vote(
        self,
        term: int,
        voted_for: str | None,
    ) -> None:
        self.persist_calls.append((term, voted_for))


@pytest.fixture
def storage():
    return FakeStorage()


@pytest.fixture
def state(storage):
    return RaftState("node1", storage)


def test_initial_state(state):
    assert state.node_id == "node1"
    assert state.current_term == 0
    assert state.voted_for is None
    assert state.commit_index == 0
    assert state.last_applied == 0
    assert state.last_log_index == 0
    assert state.last_log_term == 0
    assert state.role is NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is False


def test_constructor_does_not_access_storage(storage):
    RaftState("node1", storage)

    assert storage.load_calls == 0
    assert storage.persist_calls == []


@pytest.mark.parametrize(
    "node_id",
    ["", "   ", None, 123],
)
def test_invalid_node_identifier(storage, node_id):
    with pytest.raises(ValueError):
        RaftState(node_id, storage)


def test_rs01_restore_fresh_snapshot(state, storage):
    state.restore(storage.snapshot)

    assert state.current_term == 0
    assert state.voted_for is None
    assert state.role is NodeRole.FOLLOWER
    assert state.available is True
    assert storage.load_calls == 0
    assert storage.persist_calls == []


def test_rs02_restore_persisted_term_and_vote(state):
    snapshot = StorageSnapshot(
        current_term=5,
        voted_for="node2",
        commit_index=0,
        last_applied=0,
        last_log_index=0,
        last_log_term=0,
    )

    state.restore(snapshot)

    assert state.current_term == 5
    assert state.voted_for == "node2"
    assert state.available is True


def test_rs03_restore_log_metadata(state):
    snapshot = StorageSnapshot(
        current_term=5,
        voted_for="node2",
        commit_index=8,
        last_applied=6,
        last_log_index=10,
        last_log_term=4,
    )

    state.restore(snapshot)

    assert state.commit_index == 8
    assert state.last_applied == 6
    assert state.last_log_index == 10
    assert state.last_log_term == 4


def test_rs04_restore_after_simulated_restart(state):
    snapshot = StorageSnapshot(
        current_term=5,
        voted_for="node1",
        commit_index=0,
        last_applied=0,
        last_log_index=0,
        last_log_term=0,
    )

    state.restore(snapshot)

    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    state.restore(snapshot)

    assert state.role is NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.available is True


@pytest.mark.parametrize(
    ("commit_index", "last_applied", "last_log_index"),
    [
        (11, 5, 10),
        (5, 6, 10),
        (-1, 0, 10),
    ],
)
def test_rs05_reject_invalid_watermarks(
    state,
    storage,
    commit_index,
    last_applied,
    last_log_index,
):
    state.restore(storage.snapshot)

    snapshot = StorageSnapshot(
        current_term=5,
        voted_for="node2",
        commit_index=commit_index,
        last_applied=last_applied,
        last_log_index=last_log_index,
        last_log_term=4,
    )

    with pytest.raises(ValueError):
        state.restore(snapshot)

    assert state.available is False
    assert state.current_term == 0
    assert state.voted_for is None
    assert storage.persist_calls == []


def test_rs06_higher_term_transition(state, storage):
    state.restore(StorageSnapshot(5, None, 0, 0, 0, 0))
    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    state.step_down(7)

    assert state.current_term == 7
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is True
    assert storage.persist_calls == [(7, None)]


def test_rs07_higher_term_clears_previous_vote(state, storage):
    state.restore(StorageSnapshot(5, "node2", 0, 0, 0, 0))

    state.step_down(6)

    assert state.current_term == 6
    assert state.voted_for is None
    assert storage.persist_calls == [(6, None)]


def test_rs08_equal_term_preserves_vote(state, storage):
    state.restore(StorageSnapshot(5, "node1", 0, 0, 0, 0))
    state.role = NodeRole.CANDIDATE
    state.leader_id = "node2"

    state.step_down(5)

    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is True
    assert storage.persist_calls == []


def test_rs09_lower_term_is_ignored(state, storage):
    state.restore(StorageSnapshot(5, "node1", 0, 0, 0, 0))
    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    state.step_down(3)

    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.role == NodeRole.LEADER
    assert state.leader_id == "node1"
    assert state.available is True
    assert storage.persist_calls == []


@pytest.mark.parametrize(
    "invalid_term",
    [-1, True, False, 1.5, "5", None, 2**63],
)
def test_rs10_reject_invalid_term(state, storage, invalid_term):
    state.restore(StorageSnapshot(5, "node1", 0, 0, 0, 0))

    with pytest.raises(ValueError):
        state.step_down(invalid_term)

    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.available is True
    assert storage.persist_calls == []


def test_rs11_persistence_precedes_memory_update(
    state,
    storage,
    monkeypatch,
):
    state.restore(StorageSnapshot(5, "node1", 0, 0, 0, 0))
    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    original_persist = storage.persist_term_vote

    def verify_persistence_order(term, voted_for):
        assert state.current_term == 5
        assert state.voted_for == "node1"
        assert state.role == NodeRole.LEADER
        assert state.leader_id == "node1"

        assert term == 7
        assert voted_for is None

        original_persist(term, voted_for)

    monkeypatch.setattr(
        storage,
        "persist_term_vote",
        verify_persistence_order,
    )

    state.step_down(7)

    assert storage.persist_calls == [(7, None)]
    assert state.current_term == 7
    assert state.voted_for is None
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is True


def test_rs12_persistence_failure_marks_state_unavailable(
    state,
    storage,
    monkeypatch,
):

    state.restore(StorageSnapshot(5, "node1", 0, 0, 0, 0))
    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    failure = StorageError("Simulated storage failure")
    attempted_writes = []

    def failed_persist(term, voted_for):
        attempted_writes.append((term, voted_for))
        raise failure

    monkeypatch.setattr(
        storage,
        "persist_term_vote",
        failed_persist,
    )

    with pytest.raises(StorageError) as exc_info:
        state.step_down(7)

    assert exc_info.value is failure
    assert attempted_writes == [(7, None)]
    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is False
    assert storage.persist_calls == []


def test_rs13_independent_node_state_instances():
    storage_a = FakeStorage()
    storage_b = FakeStorage()

    state_a = RaftState("node1", storage_a)
    state_b = RaftState("node2", storage_b)

    state_a.restore(storage_a.snapshot)
    state_b.restore(storage_b.snapshot)

    state_a.step_down(5)

    assert state_a.current_term == 5
    assert state_a.voted_for is None

    assert state_b.current_term == 0
    assert state_b.voted_for is None
    assert state_b.leader_id is None
    assert state_b.role == NodeRole.FOLLOWER
    assert state_b.available is True

    assert storage_a.persist_calls == [(5, None)]
    assert storage_b.persist_calls == []


def test_rs14_restore_clears_previous_leader_hint(state, storage):
    snapshot = StorageSnapshot(5, "node2", 0, 0, 0, 0)

    state.restore(snapshot)
    state.leader_id = "node3"

    state.restore(snapshot)

    assert state.current_term == 5
    assert state.voted_for == "node2"
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is True
    assert storage.persist_calls == []


def test_rs15_uninitialized_state_rejects_transition(state, storage):
    assert state.available is False

    with pytest.raises(RuntimeError):
        state.step_down(5)

    assert state.current_term == 0
    assert state.voted_for is None
    assert state.available is False
    assert storage.persist_calls == []


def test_rs15_failed_state_requires_restoration(
    state,
    storage,
    monkeypatch,
):

    snapshot = StorageSnapshot(5, "node1", 0, 0, 0, 0)
    storage.snapshot = snapshot
    state.restore(storage.snapshot)

    def failed_persist(term, voted_for):
        raise StorageError("Simulated storage failure")

    with monkeypatch.context() as patch:
        patch.setattr(
            storage,
            "persist_term_vote",
            failed_persist,
        )

        with pytest.raises(StorageError):
            state.step_down(6)

    assert state.available is False

    with pytest.raises(RuntimeError):
        state.step_down(7)

    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert storage.persist_calls == []

    state.restore(storage.load())

    assert state.available is True
    assert state.current_term == 5
    assert state.role == NodeRole.FOLLOWER

    state.step_down(7)

    assert state.current_term == 7
    assert state.voted_for is None
    assert storage.persist_calls == [(7, None)]


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        StorageSnapshot(-1, None, 0, 0, 0, 0),
        StorageSnapshot(True, None, 0, 0, 0, 0),
        StorageSnapshot(5, None, 0.0, 0, 0, 0),
        StorageSnapshot(2**63, None, 0, 0, 0, 0),
        StorageSnapshot(5, 123, 0, 0, 0, 0),
        StorageSnapshot(5, "   ", 0, 0, 0, 0),
        StorageSnapshot(5, None, 0, 0, 0, 1),
        StorageSnapshot(5, None, 0, 0, 1, 0),
        StorageSnapshot(5, None, 0, 0, 1, 6),
    ],
    ids=[
        "missing-snapshot",
        "negative-term",
        "boolean-term",
        "floating-point-index",
        "integer-overflow",
        "invalid-vote-type",
        "blank-vote",
        "empty-log-with-nonzero-term",
        "nonempty-log-with-zero-term",
        "log-term-exceeds-current-term",
    ],
)
def test_invalid_snapshot_preserves_previous_metadata(
    state,
    storage,
    snapshot,
):
    state.restore(StorageSnapshot(5, "node1", 2, 1, 3, 4))
    state.role = NodeRole.LEADER
    state.leader_id = "node1"

    with pytest.raises(ValueError):
        state.restore(snapshot)

    assert state.current_term == 5
    assert state.voted_for == "node1"
    assert state.commit_index == 2
    assert state.last_applied == 1
    assert state.last_log_index == 3
    assert state.last_log_term == 4

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert storage.persist_calls == []


def test_maximum_supported_term(state, storage):
    maximum_term = 2**63 - 1

    state.restore(storage.snapshot)
    state.step_down(maximum_term)

    assert state.current_term == maximum_term
    assert state.voted_for is None
    assert state.role == NodeRole.FOLLOWER
    assert state.available is True
    assert storage.persist_calls == [(maximum_term, None)]


# Durable transition and restart
def test_rsi01_sqlite_transition_survives_restart(tmp_path):
    database_path = tmp_path / "node1.db"

    with closing(sqlite3.connect(database_path)) as db:
        initialize(db)
        storage = SQLiteStore(db)

        storage.persist_term_vote(5, "node1")

        db.execute(
            """
            INSERT INTO raft_log (log_index, term, command_json)
            VALUES (1, 4, '{}')
            """
        )

        db.execute(
            """
            UPDATE raft_metadata
            SET commit_index = 1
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

        db.commit()

        state = RaftState("node1", storage)
        state.restore(storage.load())

        assert state.current_term == 5
        assert state.voted_for == "node1"
        assert state.commit_index == 1
        assert state.last_applied == 1
        assert state.last_log_index == 1
        assert state.last_log_term == 4

        state.role = NodeRole.LEADER
        state.leader_id = "node1"

        state.step_down(7)

        assert state.current_term == 7
        assert state.voted_for is None
        assert state.role == NodeRole.FOLLOWER

        durable_snapshot = storage.load()

        assert durable_snapshot.current_term == 7
        assert durable_snapshot.voted_for is None

    with closing(sqlite3.connect(database_path)) as db:
        initialize(db)
        storage = SQLiteStore(db)

        restarted_state = RaftState("node1", storage)
        restarted_state.restore(storage.load())

        assert restarted_state.current_term == 7
        assert restarted_state.voted_for is None
        assert restarted_state.commit_index == 1
        assert restarted_state.last_applied == 1
        assert restarted_state.last_log_index == 1
        assert restarted_state.last_log_term == 4
        assert restarted_state.role == NodeRole.FOLLOWER
        assert restarted_state.leader_id is None
        assert restarted_state.available is True


# Preserve durable vote
def test_rsi02_sqlite_equal_and_stale_terms_preserve_vote(tmp_path):
    database_path = tmp_path / "node2.db"

    with closing(sqlite3.connect(database_path)) as db:
        initialize(db)
        storage = SQLiteStore(db)

        storage.persist_term_vote(5, "node2")

        state = RaftState("node2", storage)
        state.restore(storage.load())
        state.role = NodeRole.CANDIDATE

        state.step_down(5)

        assert state.current_term == 5
        assert state.voted_for == "node2"
        assert state.role == NodeRole.FOLLOWER

        state.role = NodeRole.CANDIDATE
        state.step_down(3)

        assert state.current_term == 5
        assert state.voted_for == "node2"
        assert state.role == NodeRole.CANDIDATE

        durable_snapshot = storage.load()

        assert durable_snapshot.current_term == 5
        assert durable_snapshot.voted_for == "node2"
        assert state.available is True


# Actual database write failure and recovery
def test_rsi03_sqlite_write_failure_and_recovery(tmp_path):
    database_path = tmp_path / "node3.db"

    with closing(sqlite3.connect(database_path)) as db:
        initialize(db)
        storage = SQLiteStore(db)

        storage.persist_term_vote(5, "node3")

        state = RaftState("node3", storage)
        state.restore(storage.load())
        state.role = NodeRole.LEADER
        state.leader_id = "node3"

        db.execute(
            """
            CREATE TRIGGER fail_term_update
            BEFORE UPDATE ON raft_metadata
            BEGIN
                SELECT RAISE(ABORT, 'Simulated write failure');
            END
            """
        )
        db.commit()

        with pytest.raises(StorageError):
            state.step_down(7)

        assert state.current_term == 5
        assert state.voted_for == "node3"
        assert state.available is False
        assert state.role == NodeRole.FOLLOWER
        assert state.leader_id is None
        assert db.in_transaction is False

        durable_snapshot = storage.load()

        assert durable_snapshot.current_term == 5
        assert durable_snapshot.voted_for == "node3"

        db.execute("DROP TRIGGER fail_term_update")
        db.commit()

        state.restore(storage.load())

        assert state.available is True
        assert state.current_term == 5

        state.step_down(7)

        assert state.current_term == 7
        assert state.voted_for is None
        assert state.available is True

        recovered_snapshot = storage.load()

        assert recovered_snapshot.current_term == 7
        assert recovered_snapshot.voted_for is None
