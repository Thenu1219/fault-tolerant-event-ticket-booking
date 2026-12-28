"""Tests for leader-side majority commit selection."""

import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import (
    Command,
    CommandType,
    LogEntry,
)
from src.config import NodeConfig
from src.consensus.commit import (
    MAX_RAFT_INTEGER,
    select_commit_index,
)
from src.replication.schema import initialize
from src.replication.storage import (
    SQLiteStore,
    StorageError,
)


@pytest.fixture
def commit_node(tmp_path):
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db)

        store = SQLiteStore(db)

        store.persist_term_vote(
            4,
            "node-1",
        )

        assert store.append_or_replace(
            0,
            0,
            [
                LogEntry(
                    index=index,
                    term=term,
                    command=Command(
                        type=CommandType.NOOP,
                        payload={},
                    ),
                )
                for index, term in enumerate(
                    [2, 3, 4, 4, 4],
                    1,
                )
            ],
        )

        def config_for(cluster_size):
            return NodeConfig(
                node_id="node-1",
                cluster_members={
                    f"node-{i}": f"http://localhost:{8000 + i}"
                    for i in range(1, cluster_size + 1)
                },
                db_path=tmp_path / "node.db",
            )

        yield store, config_for


# Three-node and five-node majority tests
@pytest.mark.parametrize(
    "cluster_size,matches,expected",
    [
        (3, {"node-2": 3}, 3),
        (3, {"node-2": 4, "node-3": 5}, 5),
        (3, {}, 0),
        (3, {"node-2": 2, "node-3": 2}, 0),
        (5, {"node-2": 5}, 0),
        (5, {"node-2": 5, "node-3": 3}, 3),
        (
            5,
            {"node-2": 5, "node-3": 2, "node-4": 4},
            4,
        ),
        (
            5,
            {"node-2": 2, "node-3": 2, "node-4": 2},
            0,
        ),
    ],
)
def test_selection_fixed_majority_and_current_term(
    commit_node,
    cluster_size,
    matches,
    expected,
):
    store, config_for = commit_node

    config = config_for(cluster_size)

    before = store.load()
    before_log = store.entries_from(1)

    result = select_commit_index(
        config,
        store,
        matches,
        current_term=4,
    )

    assert result == expected

    assert store.load() == before
    assert store.entries_from(1) == before_log


# Monotonicity and duplicate acknowledgement protection
def test_selection_does_not_regress_commit(
    commit_node,
):
    store, config_for = commit_node

    store.persist_commit(4)

    before = store.load()

    result = select_commit_index(
        config_for(3),
        store,
        {"node-2": 1},
        current_term=4,
    )

    assert result == 4
    assert store.load() == before


def test_selection_repeated_peer_does_not_create_majority(
    commit_node,
):
    store, config_for = commit_node

    matches = {}

    for _ in range(3):
        matches["node-2"] = 5

    result = select_commit_index(
        config_for(5),
        store,
        matches,
        current_term=4,
    )

    assert result == 0


# Invalid replication progress protection
@pytest.mark.parametrize(
    "matches",
    [
        {"node-1": 5},
        {"unknown": 5},
        {"node-2": -1},
        {"node-2": 6},
        {"node-2": True},
        {"node-2": "5"},
        {"node-2": None},
    ],
)
def test_selection_rejects_invalid_progress(
    commit_node,
    matches,
):
    store, config_for = commit_node

    before = store.load()

    with pytest.raises(StorageError):
        select_commit_index(
            config_for(3),
            store,
            matches,
            current_term=4,
        )

    assert store.load() == before


# Durable term and leadership validation
@pytest.mark.parametrize(
    "term",
    [
        0,
        3,
        True,
        MAX_RAFT_INTEGER + 1,
    ],
)
def test_selection_rejects_invalid_or_stale_term(
    commit_node,
    term,
):
    store, config_for = commit_node

    with pytest.raises(StorageError):
        select_commit_index(
            config_for(3),
            store,
            {"node-2": 5},
            current_term=term,
        )


def test_selection_requires_durable_self_vote(
    commit_node,
):
    store, config_for = commit_node

    store.persist_term_vote(5, "node-2")

    with pytest.raises(StorageError):
        select_commit_index(
            config_for(3),
            store,
            {"node-2": 5},
            current_term=5,
        )


# Invalid durable candidate term handling
@pytest.mark.parametrize(
    "invalid_term",
    [None, 0, 5],
)
def test_selection_rejects_invalid_candidate_term(
    commit_node,
    monkeypatch,
    invalid_term,
):
    store, config_for = commit_node

    monkeypatch.setattr(
        store,
        "term_at",
        lambda index: invalid_term,
    )

    with pytest.raises(StorageError):
        select_commit_index(
            config_for(3),
            store,
            {"node-2": 4},
            current_term=4,
        )



def test_audit_selection_requires_idle_connection(commit_node):
    store, config_for = commit_node
    before = store.load()
    store._db.execute("BEGIN")

    try:
        with pytest.raises(StorageError, match="active transaction"):
            select_commit_index(
                config_for(3),
                store,
                {"node-2": 5},
                current_term=4,
            )

        assert store._db.in_transaction
        assert store.load() == before
    finally:
        store._db.rollback()
