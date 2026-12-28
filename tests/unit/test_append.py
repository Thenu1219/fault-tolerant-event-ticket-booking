"""Tests for Raft AppendEntries handling."""

import asyncio
import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import (
    AppendEntries,
    Command,
    CommandType,
    LogEntry,
    NodeRole,
    RpcEnvelope,
    VoteResponse,
    RequestVote,
    AppendResponse,
)
from src.config import NodeConfig
from src.consensus.append import (
    AppendController,
    MAX_RAFT_INTEGER,
    _validate_append_request,
)
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.replication.recovery import restore_and_replay
from src.replication.schema import initialize
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import SQLiteStore, StorageError
from src.fault_tolerance.transport import (
    TransportTimeoutError,
    TransportConnectionError,
    TransportHTTPError,
    InvalidResponseError,
)


def make_entry(index=1, term=1, command=None):
    return LogEntry(
        index=index,
        term=term,
        command=command if command is not None else Command(
            type=CommandType.NOOP,
            payload={},
        ),
    )


def make_request(**changes):
    fields = {
        "term": 2,
        "leader_id": "node-2",
        "prev_log_index": 0,
        "prev_log_term": 0,
        "entries": [],
        "leader_commit": 0,
    }

    fields.update(changes)

    return AppendEntries.model_construct(**fields)


def test_append_validation_copies_valid_request():
    request = make_request(
        entries=[
            make_entry(),
            make_entry(2, 2),
        ],
        leader_commit=10,
    )

    validated = _validate_append_request(request)

    assert validated == request
    assert validated is not request
    assert validated.entries[0] is not request.entries[0]


@pytest.mark.parametrize(
    "changes",
    [
        {"term": 0},
        {"term": True},
        {"term": MAX_RAFT_INTEGER + 1},
        {"leader_id": " "},
        {
            "prev_log_index": 1,
            "prev_log_term": 0,
        },
        {
            "prev_log_index": 0,
            "prev_log_term": 1,
        },
        {
            "prev_log_index": 1,
            "prev_log_term": 3,
        },
        {"leader_commit": -1},
        {"leader_commit": MAX_RAFT_INTEGER + 1},
        {"entries": ()},
        {"entries": [make_entry(index=2)]},
        {"entries": [make_entry(term=3)]},
        {
            "entries": [
                make_entry(term=2),
                make_entry(2, 1),
            ],
        },
        {
            "prev_log_index": 1,
            "prev_log_term": 2,
            "entries": [make_entry(2, 1)],
        },
        {
            "entries": [
                LogEntry.model_construct(
                    index=1,
                    term=0,
                    command=make_entry().command,
                ),
            ],
        },
    ],
)
def test_append_validation_rejects_invalid_request(changes):
    with pytest.raises(ValueError):
        _validate_append_request(make_request(**changes))


@pytest.mark.parametrize(
    "command_type,payload",
    [
        (CommandType.BOOK, {}),
        (CommandType.READ_SEATS, {}),
        (CommandType.READ_REQUEST, {}),
        (CommandType.NOOP, {"unexpected": True}),
    ],
)
def test_append_validation_rejects_invalid_commands(
    command_type,
    payload,
):
    entry = make_entry(
        command=Command(
            type=command_type,
            payload=payload,
        ),
    )

    with pytest.raises(ValueError):
        _validate_append_request(
            make_request(entries=[entry])
        )


class RecordingTimers:

    def __init__(self):
        self.events = []

    def reset_election(self, token):
        self.events.append(("reset_election", token))

    def cancel_election(self):
        self.events.append(("cancel_election", None))

    def schedule_heartbeat(self, token):
        self.events.append(("schedule_heartbeat", token))

    def cancel_heartbeat(self):
        self.events.append(("cancel_heartbeat", None))


class GrantVoteTransport:

    async def call(self, peer_id, rpc, request):
        assert rpc == "vote"

        return RpcEnvelope[VoteResponse](
            message_id="vote-reply",
            sender_id=peer_id,
            lamport=1,
            payload=VoteResponse(
                term=request.term,
                vote_granted=True,
            ),
        )


@pytest.fixture
def append_node(tmp_path):
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db)

        store = SQLiteStore(db)

        state = RaftState("node-1", store)
        state.restore(restore_and_replay(db))

        config = NodeConfig(
            node_id="node-1",
            cluster_members={
                "node-1": "http://localhost:8001",
                "node-2": "http://localhost:8002",
                "node-3": "http://localhost:8003",
            },
            db_path=tmp_path / "node.db",
        )

        lock = asyncio.Lock()
        timers = RecordingTimers()
        transport = GrantVoteTransport()

        election = ElectionController(
            config,
            state,
            store,
            transport,
            timers,
            protocol_lock=lock,
        )

        controller = AppendController(
            config,
            state,
            store,
            transport,
            election,
            BookingStateMachine(db),
            protocol_lock=lock,
        )

        yield controller, state, store, election, timers


async def establish(controller, request):
    validated = _validate_append_request(request)

    async with controller._lock:
        return controller._establish_leader_locked(validated)


@pytest.mark.parametrize(
    "changes",
    [
        {"term": 1},
        {"leader_id": "unknown"},
        {"leader_id": "node-1"},
    ],
)
def test_authority_rejects_without_mutation(
    append_node,
    changes,
):
    controller, state, store, election, timers = append_node

    state.step_down(2)

    before = store.load()

    accepted = asyncio.run(
        establish(controller, make_request(**changes))
    )

    assert not accepted
    assert store.load() == before
    assert state.leader_id is None
    assert timers.events == []


def test_authority_higher_term_clears_durable_vote(
    append_node,
):
    controller, state, store, election, timers = append_node

    state.start_election()

    assert asyncio.run(
        establish(controller, make_request())
    )

    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id == "node-2"

    assert store.load().current_term == 2

    assert state.voted_for is None
    assert store.load().voted_for is None

    assert timers.events[-1][0] == "reset_election"


def test_authority_same_term_candidate_preserves_vote(
    append_node,
):
    controller, state, store, election, timers = append_node

    state.start_election()

    assert asyncio.run(
        establish(controller, make_request(term=1))
    )

    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id == "node-2"

    assert state.voted_for == "node-1"
    assert store.load().voted_for == "node-1"

    assert election._campaign is None

    assert timers.events[-1][0] == "reset_election"


def test_authority_higher_term_cancels_leader_heartbeat(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        token = await election.arm_election()

        await election.on_timeout(token)

        assert state.role == NodeRole.LEADER
        assert election.heartbeat_token is not None

        assert await establish(
            controller,
            make_request(term=2),
        )

    asyncio.run(scenario())

    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id == "node-2"

    assert election.heartbeat_token is None
    assert store.load().current_term == 2

    assert timers.events[-2][0] == "cancel_heartbeat"
    assert timers.events[-1][0] == "reset_election"


def test_authority_conflicting_same_term_leader_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    assert asyncio.run(
        establish(controller, make_request())
    )

    before = store.load()

    with pytest.raises(
        StorageError,
        match="Conflicting leaders",
    ):
        asyncio.run(
            establish(
                controller,
                make_request(leader_id="node-3"),
            )
        )

    assert not state.available
    assert state.leader_id is None
    assert store.load() == before


@pytest.mark.parametrize(
    "operation",
    ["persist", "timer"],
)
def test_authority_failure_fails_closed(
    append_node,
    monkeypatch,
    operation,
):
    controller, state, store, election, timers = append_node

    def fail(*args):
        raise StorageError("Injected failure")

    if operation == "persist":
        monkeypatch.setattr(
            store,
            "persist_term_vote",
            fail,
        )
    else:
        monkeypatch.setattr(
            timers,
            "reset_election",
            fail,
        )

    with pytest.raises(
        StorageError,
        match="Injected failure",
    ):
        asyncio.run(
            establish(controller, make_request())
        )

    assert not state.available
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert election.heartbeat_token is None

    expected_term = 0 if operation == "persist" else 2

    assert store.load().current_term == expected_term


def test_authority_requires_shared_lock(append_node):
    controller, state, store, election, timers = append_node

    with pytest.raises(
        ValueError,
        match="dependencies must match",
    ):
        AppendController(
            controller._config,
            state,
            store,
            controller._transport,
            election,
            controller._machine,
            protocol_lock=asyncio.Lock(),
        )

# Test helpers
def seed_log(state, store, terms, commit=0):
    store.persist_term_vote(2, None)

    assert store.append_or_replace(
        0,
        0,
        [
            make_entry(i, term)
            for i, term in enumerate(terms, 1)
        ],
    )

    if commit:
        store.persist_commit(commit)

    state.restore(store.load())


async def reconcile(controller, request):
    validated = _validate_append_request(request)

    async with controller._lock:
        if not controller._establish_leader_locked(validated):
            raise AssertionError(
                "Test requires recognized leader authority"
            )

        return controller._reconcile_log_locked(validated)


# Heartbeat and prefix mismatch tests
@pytest.mark.parametrize(
    "prefix",
    [(0, 0), (1, 1), (3, 2)],
)
def test_reconcile_ar04_ar08_heartbeat_preserves_suffix(
    append_node,
    prefix,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    before = store.load()
    entries = store.entries_from(1)

    response = asyncio.run(
        reconcile(
            controller,
            make_request(
                prev_log_index=prefix[0],
                prev_log_term=prefix[1],
                leader_commit=3,
            ),
        )
    )

    assert response.success
    assert response.term == 2
    assert response.match_index == prefix[0]
    assert response.conflict_index is None

    assert store.load() == before
    assert store.entries_from(1) == entries

    assert timers.events[-1][0] == "reset_election"


@pytest.mark.parametrize(
    "prev,term,hint",
    [(6, 2, 4), (2, 1, 2)],
)
def test_reconcile_ar05_prefix_mismatch(
    append_node,
    prev,
    term,
    hint,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=1)

    entries = store.entries_from(1)

    response = asyncio.run(
        reconcile(
            controller,
            make_request(
                term=3,
                prev_log_index=prev,
                prev_log_term=term,
                entries=[make_entry(prev + 1, 3)],
                leader_commit=3,
            ),
        )
    )

    assert not response.success
    assert response.term == store.load().current_term == 3
    assert response.match_index == 0
    assert response.conflict_index == hint

    assert store.entries_from(1) == entries
    assert store.load().commit_index == 1

    assert state.available
    assert state.leader_id == "node-2"

    assert timers.events[-1][0] == "reset_election"


# Durable suffix replacement and duplicate delivery
def test_reconcile_ar06_replaces_uncommitted_suffix(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=1)

    response = asyncio.run(
        reconcile(
            controller,
            make_request(
                term=3,
                prev_log_index=1,
                prev_log_term=1,
                entries=[make_entry(2, 3)],
            ),
        )
    )

    assert response.success
    assert response.match_index == 2

    assert store.entries_from(1) == [
        make_entry(1, 1),
        make_entry(2, 3),
    ]

    snapshot = store.load()

    assert state.last_log_index == snapshot.last_log_index == 2
    assert state.last_log_term == snapshot.last_log_term == 3

    assert snapshot.commit_index == state.commit_index == 1
    assert snapshot.last_applied == state.last_applied == 0


def test_reconcile_ar02_durable_term_before_append(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    state.start_election()

    original = store.append_or_replace

    def checked(*args):
        snapshot = store.load()

        assert snapshot.current_term == 2
        assert snapshot.voted_for is None

        return original(*args)

    monkeypatch.setattr(
        store,
        "append_or_replace",
        checked,
    )

    response = asyncio.run(
        reconcile(
            controller,
            make_request(
                entries=[make_entry(1, 2)],
            ),
        )
    )

    assert response.success
    assert response.match_index == 1

    assert store.entries_from(1) == [
        make_entry(1, 2),
    ]


def test_reconcile_duplicate_batch_preserves_later_suffix(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    before = store.load()
    entries = store.entries_from(1)

    request = make_request(
        prev_log_index=1,
        prev_log_term=1,
        entries=[make_entry(2, 2)],
    )

    for _ in range(2):
        response = asyncio.run(
            reconcile(controller, request)
        )

        assert response.success
        assert response.match_index == 2

    assert store.entries_from(1) == entries
    assert store.load() == before


# Committed log protection
def test_reconcile_ar07_committed_conflict_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=2)

    entries = store.entries_from(1)

    with pytest.raises(
        StorageError,
        match="reconciliation rejected",
    ):
        asyncio.run(
            reconcile(
                controller,
                make_request(
                    term=3,
                    prev_log_index=1,
                    prev_log_term=1,
                    entries=[make_entry(2, 3)],
                ),
            )
        )

    assert not state.available

    assert store.load().commit_index == 2
    assert store.entries_from(1) == entries


def test_reconcile_same_term_different_command_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    entries = store.entries_from(1)

    command = Command(
        type=CommandType.READ_SEATS,
        payload={
            "request_id": "req-1",
            "event_id": "event-1",
        },
    )

    with pytest.raises(
        StorageError,
        match="Different commands",
    ):
        asyncio.run(
            reconcile(
                controller,
                make_request(
                    prev_log_index=1,
                    prev_log_term=1,
                    entries=[make_entry(2, 2, command)],
                ),
            )
        )

    assert not state.available
    assert store.entries_from(1) == entries


# Storage failure and cache safety
def test_reconcile_ar19_sqlite_failure_rolls_back_suffix(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=1)

    entries = store.entries_from(1)

    with store._db:
        store._db.execute(
            """
            CREATE TRIGGER reject_append
            BEFORE INSERT ON raft_log
            WHEN NEW.log_index = 3
            BEGIN
                SELECT RAISE(ABORT, 'injected failure');
            END
            """
        )

    with pytest.raises(
        StorageError,
        match="Failed to reconcile",
    ):
        asyncio.run(
            reconcile(
                controller,
                make_request(
                    term=3,
                    prev_log_index=1,
                    prev_log_term=1,
                    entries=[
                        make_entry(2, 3),
                        make_entry(3, 3),
                    ],
                ),
            )
        )

    assert not state.available

    assert store.entries_from(1) == entries
    assert store.load().current_term == 3
    assert store.load().commit_index == 1


def test_reconcile_ar19_reload_failure(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    original_append = store.append_or_replace

    def fail_load():
        raise StorageError("Injected reload failure")

    def append_then_fail(*args):
        result = original_append(*args)

        monkeypatch.setattr(
            store,
            "load",
            fail_load,
        )

        return result

    monkeypatch.setattr(
        store,
        "append_or_replace",
        append_then_fail,
    )

    with pytest.raises(
        StorageError,
        match="Injected reload failure",
    ):
        asyncio.run(
            reconcile(
                controller,
                make_request(
                    entries=[make_entry(1, 2)],
                ),
            )
        )

    assert not state.available

    assert store.entries_from(1) == [
        make_entry(1, 2),
    ]


def test_reconcile_stale_cache_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2])

    state.last_log_index = 1

    with pytest.raises(
        StorageError,
        match="does not match Raft cache",
    ):
        asyncio.run(
            reconcile(
                controller,
                make_request(),
            )
        )

    assert not state.available

    assert store.entries_from(1) == [
        make_entry(1, 1),
        make_entry(2, 2),
    ]


# Booking test helper
def booking_entry(index, seat_id):
    return make_entry(
        index,
        2,
        Command(
            type=CommandType.BOOK,
            payload={
                "request_id": f"req-{index}",
                "client_id": "client-1",
                "event_id": "event-1",
                "seat_id": seat_id,
            },
        ),
    )


# Public handler validation and rejection
@pytest.mark.parametrize(
    "changes",
    [
        {"term": 1},
        {"leader_id": "unknown"},
        {"leader_id": "node-1"},
    ],
)
def test_follower_ar01_rejection(
    append_node,
    changes,
):
    controller, state, store, election, timers = append_node

    state.step_down(2)

    before = store.load()

    result = asyncio.run(
        controller.on_append(
            make_request(**changes)
        )
    )

    assert not result.success
    assert result.term == 2
    assert result.match_index == 0

    assert store.load() == before
    assert timers.events == []


def test_follower_malformed_request_no_mutation(
    append_node,
):
    controller, state, store, election, timers = append_node

    before = store.load()

    with pytest.raises(ValueError):
        asyncio.run(
            controller.on_append(
                make_request(term=0)
            )
        )

    assert store.load() == before
    assert timers.events == []


def test_follower_unavailable_rejects_append(
    append_node,
):
    controller, state, store, election, timers = append_node

    state.available = False

    before = store.load()

    with pytest.raises(
        RuntimeError,
        match="unavailable",
    ):
        asyncio.run(
            controller.on_append(make_request())
        )

    assert store.load() == before
    assert timers.events == []


# Commit boundary and monotonicity tests
@pytest.mark.parametrize(
    "prev,term,entries,expected",
    [
        (0, 0, [], 0),
        (1, 1, [], 1),
        (1, 1, [make_entry(2, 2)], 2),
    ],
)
def test_follower_ar09_commit_bound(
    append_node,
    prev,
    term,
    entries,
    expected,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    result = asyncio.run(
        controller.on_append(
            make_request(
                prev_log_index=prev,
                prev_log_term=term,
                entries=entries,
                leader_commit=100,
            )
        )
    )

    assert result.success
    assert result.match_index == expected

    snapshot = store.load()

    assert snapshot.commit_index == state.commit_index == expected
    assert snapshot.last_applied == state.last_applied == expected
    assert snapshot.last_log_index == 3


def test_follower_ar09_commit_never_regresses(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=2)

    result = asyncio.run(
        controller.on_append(
            make_request(
                prev_log_index=1,
                prev_log_term=1,
                leader_commit=0,
            )
        )
    )

    assert result.success
    assert result.match_index == 1

    assert store.load().commit_index == state.commit_index == 2
    assert store.load().last_applied == state.last_applied == 2


def test_follower_ar05_mismatch_never_commits(
    append_node,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2])

    result = asyncio.run(
        controller.on_append(
            make_request(
                prev_log_index=3,
                prev_log_term=2,
                leader_commit=100,
            )
        )
    )

    assert not result.success
    assert result.match_index == 0
    assert result.conflict_index == 3

    assert state.available

    assert store.load().commit_index == state.commit_index == 0
    assert store.load().last_applied == 0

    assert timers.events[-1][0] == "reset_election"


# Actual booking application and duplicate delivery
def test_follower_booking_applied_once_after_commit(
    append_node,
):
    controller, state, store, election, timers = append_node

    request = make_request(
        entries=[booking_entry(1, "A01")],
        leader_commit=1,
    )

    for _ in range(2):
        result = asyncio.run(
            controller.on_append(request)
        )

        assert result.success
        assert result.match_index == 1

    assert store.load().commit_index == state.commit_index == 1
    assert store.load().last_applied == state.last_applied == 1

    booking_count = store._db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    result_count = store._db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert booking_count == 1
    assert result_count == 1


# Commit persistence failure
def test_follower_ar19_commit_failure(
    append_node,
):
    controller, state, store, election, timers = append_node

    with store._db:
        store._db.execute(
            """
            CREATE TRIGGER reject_commit
            BEFORE UPDATE OF commit_index ON raft_metadata
            BEGIN
                SELECT RAISE(ABORT, 'injected commit failure');
            END
            """
        )

    with pytest.raises(
        StorageError,
        match="Failed to persist commit",
    ):
        asyncio.run(
            controller.on_append(
                make_request(
                    entries=[booking_entry(1, "A01")],
                    leader_commit=1,
                )
            )
        )

    assert not state.available

    snapshot = store.load()

    assert snapshot.last_log_index == 1
    assert snapshot.commit_index == 0
    assert snapshot.last_applied == 0

    booking_count = store._db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    assert booking_count == 0


# Partial application failure and recovery
def test_follower_ar19_partial_apply_recovery(
    append_node,
):
    controller, state, store, election, timers = append_node

    with store._db:
        store._db.execute(
            """
            CREATE TRIGGER reject_apply
            BEFORE UPDATE OF last_applied ON state_metadata
            WHEN NEW.last_applied = 2
            BEGIN
                SELECT RAISE(ABORT, 'injected application failure');
            END
            """
        )

    request = make_request(
        entries=[
            booking_entry(1, "A01"),
            booking_entry(2, "A02"),
        ],
        leader_commit=2,
    )

    with pytest.raises(StorageError):
        asyncio.run(
            controller.on_append(request)
        )

    assert not state.available

    snapshot = store.load()

    assert snapshot.commit_index == 2
    assert snapshot.last_applied == 1

    booking_count = store._db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    assert booking_count == 1

    with store._db:
        store._db.execute(
            "DROP TRIGGER reject_apply"
        )

    recovered = RaftState("node-1", store)

    recovered.restore(
        restore_and_replay(store._db)
    )

    assert recovered.available
    assert recovered.role == NodeRole.FOLLOWER

    assert recovered.commit_index == 2
    assert recovered.last_applied == 2

    booking_count = store._db.execute(
        "SELECT COUNT(*) FROM bookings"
    ).fetchone()[0]

    result_count = store._db.execute(
        "SELECT COUNT(*) FROM request_results"
    ).fetchone()[0]

    assert booking_count == 2
    assert result_count == 2


# Concurrent vote and append integration
def test_follower_ar20_vote_and_append_share_lock(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        async with controller._lock:
            append_task = asyncio.create_task(
                controller.on_append(
                    make_request(
                        entries=[make_entry(1, 2)],
                        leader_commit=1,
                    )
                )
            )

            vote_task = asyncio.create_task(
                election.on_vote(
                    RequestVote(
                        term=3,
                        candidate_id="node-3",
                        last_log_index=1,
                        last_log_term=2,
                    )
                )
            )

            await asyncio.sleep(0)

            assert not append_task.done()
            assert not vote_task.done()

        return await asyncio.wait_for(
            asyncio.gather(
                append_task,
                vote_task,
            ),
            timeout=2,
        )

    append_result, vote_result = asyncio.run(
        scenario()
    )

    assert append_result.success
    assert vote_result.vote_granted

    assert state.current_term == store.load().current_term == 3

    assert state.voted_for == store.load().voted_for == "node-3"

    assert state.commit_index == state.last_applied == 1

    assert state.role == NodeRole.FOLLOWER
    assert state.available


# Test helpers
async def elect_leader(election, state):
    token = await election.arm_election()

    await election.on_timeout(token)

    assert state.role == NodeRole.LEADER


async def sync_progress(controller):
    async with controller._lock:
        return controller._sync_leader_progress_locked()


# Fixed membership initialization tests
@pytest.mark.parametrize(
    "cluster_size",
    [3, 5],
)
def test_progress_fixed_membership(
    tmp_path,
    cluster_size,
):
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db)

        store = SQLiteStore(db)

        state = RaftState("node-1", store)
        state.restore(restore_and_replay(db))

        seed_log(state, store, [1, 2, 2])

        config = NodeConfig(
            node_id="node-1",
            cluster_members={
                f"node-{i}": f"http://localhost:{8000 + i}"
                for i in range(1, cluster_size + 1)
            },
            db_path=tmp_path / "leader.db",
        )

        lock = asyncio.Lock()
        timers = RecordingTimers()
        transport = GrantVoteTransport()

        election = ElectionController(
            config,
            state,
            store,
            transport,
            timers,
            protocol_lock=lock,
        )

        controller = AppendController(
            config,
            state,
            store,
            transport,
            election,
            BookingStateMachine(db),
            protocol_lock=lock,
        )

        async def scenario():
            await elect_leader(election, state)

            before = store.load()

            generation = await sync_progress(controller)

            assert store.load() == before

            return generation

        generation = asyncio.run(scenario())

        assert generation == (
            state.current_term,
            election.heartbeat_token,
        )

        assert election.leader_start.noop_index == 4
        assert store.load().last_log_index == 4

        expected_peers = {
            f"node-{i}"
            for i in range(2, cluster_size + 1)
        }

        assert controller._next_index == dict.fromkeys(
            expected_peers,
            5,
        )

        assert controller._match_index == dict.fromkeys(
            expected_peers,
            0,
        )

        assert store.entries_from(4) == [
            make_entry(4, 3),
        ]


# Follower and same-generation behaviour
def test_progress_follower_has_no_progress(
    append_node,
):
    controller, state, store, election, timers = append_node

    before = store.load()

    assert asyncio.run(
        sync_progress(controller)
    ) is None

    assert controller._next_index == {}
    assert controller._match_index == {}

    assert store.load() == before


def test_progress_preserved_within_generation(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        generation = await sync_progress(controller)

        async with controller._lock:
            controller._match_index["node-2"] = 1
            controller._next_index["node-2"] = 2
            controller._next_index["node-3"] = 1

        assert await sync_progress(controller) == generation

        assert controller._match_index == {
            "node-2": 1,
            "node-3": 0,
        }

        assert controller._next_index == {
            "node-2": 2,
            "node-3": 1,
        }

    asyncio.run(scenario())

    assert store.load().last_log_index == 1


# Leadership loss and new election
def test_progress_cleared_on_external_step_down(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            controller._match_index["node-2"] = 1

        await election.on_vote(
            RequestVote(
                term=2,
                candidate_id="node-2",
                last_log_index=1,
                last_log_term=1,
            )
        )

        assert state.role == NodeRole.FOLLOWER

        assert await sync_progress(controller) is None

    asyncio.run(scenario())

    assert controller._leader_generation is None
    assert controller._match_index == {}
    assert controller._next_index == {}


def test_progress_new_term_does_not_reuse_acknowledgements(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        old = await sync_progress(controller)

        async with controller._lock:
            controller._match_index["node-2"] = 1

        await election.on_vote(
            RequestVote(
                term=2,
                candidate_id="node-2",
                last_log_index=1,
                last_log_term=1,
            )
        )

        await elect_leader(election, state)

        new = await sync_progress(controller)

        assert new != old

    asyncio.run(scenario())

    assert state.current_term == 3

    assert controller._next_index == {
        "node-2": 3,
        "node-3": 3,
    }

    assert controller._match_index == {
        "node-2": 0,
        "node-3": 0,
    }

    assert store.load().last_log_index == 2


# Leadership and storage failure protection
def test_progress_unavailable_clears_progress(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            state.available = False

        assert await sync_progress(controller) is None

    asyncio.run(scenario())

    assert controller._leader_generation is None
    assert controller._next_index == {}
    assert controller._match_index == {}


def test_progress_missing_token_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            election._heartbeat_token = None

        with pytest.raises(
            StorageError,
            match="Missing active leader generation",
        ):
            await sync_progress(controller)

    asyncio.run(scenario())

    assert not state.available
    assert controller._leader_generation is None
    assert controller._match_index == {}


def test_progress_stale_cache_fails_closed(
    append_node,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            state.last_log_index = 0

        with pytest.raises(
            StorageError,
            match="Durable leader state",
        ):
            await sync_progress(controller)

    asyncio.run(scenario())

    assert not state.available
    assert controller._next_index == {}

    assert store.load().last_log_index == 1


def test_progress_load_failure_fails_closed(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    def fail_load():
        raise StorageError("Injected load failure")

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        monkeypatch.setattr(
            store,
            "load",
            fail_load,
        )

        with pytest.raises(
            StorageError,
            match="Injected load failure",
        ):
            await sync_progress(controller)

    asyncio.run(scenario())

    assert not state.available
    assert controller._leader_generation is None
    assert controller._match_index == {}


# Response helper
def append_reply(peer_id, request):
    return RpcEnvelope[AppendResponse](
        message_id="append-reply",
        sender_id=peer_id,
        lamport=1,
        payload=AppendResponse(
            term=request.term,
            success=True,
            match_index=(
                request.prev_log_index
                + len(request.entries)
            ),
        ),
    )


# Request construction tests
@pytest.mark.parametrize(
    "next_index",
    [1, 3, 5],
)
def test_outbound_request_snapshot(
    append_node,
    monkeypatch,
    next_index,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2], commit=1)

    sent = []

    async def send(peer_id, rpc, request):
        assert rpc == "append"

        assert not controller._lock.locked()
        assert not store._db.in_transaction

        sent.append(request)

        return append_reply(peer_id, request)

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            controller._next_index["node-2"] = next_index

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        return await controller._send_append_once("node-2")

    attempt, envelope = asyncio.run(scenario())

    request = sent[0]

    assert attempt.generation == (
        state.current_term,
        election.heartbeat_token,
    )

    assert attempt.next_index == next_index
    assert attempt.matched_index == 4

    assert request.term == 3
    assert request.leader_id == "node-1"
    assert request.leader_commit == 1

    assert request.prev_log_index == next_index - 1

    assert request.prev_log_term == store.term_at(
        next_index - 1
    )

    expected_entries = (
        store.entries_from(next_index)
        if next_index <= 4
        else []
    )

    assert request.entries == expected_entries
    assert envelope.payload.success

    assert controller._match_index["node-2"] == 4
    assert controller._next_index["node-2"] == 5
    assert controller._inflight == {}


# Peer membership and follower protection
@pytest.mark.parametrize(
    "peer_id",
    ["node-1", "unknown"],
)
def test_outbound_invalid_peer(
    append_node,
    peer_id,
):
    controller, state, store, election, timers = append_node

    with pytest.raises(
        ValueError,
        match="Invalid replication peer",
    ):
        asyncio.run(
            controller._send_append_once(peer_id)
        )

    assert state.available
    assert controller._inflight == {}


def test_outbound_follower_no_send(
    append_node,
):
    controller, state, store, election, timers = append_node

    assert asyncio.run(
        controller._send_append_once("node-2")
    ) is None

    assert controller._inflight == {}


# Independent peer communication
def test_outbound_per_peer_guard_and_independence(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        entered = asyncio.Event()
        release = asyncio.Event()

        calls = []

        async def send(peer_id, rpc, request):
            calls.append(peer_id)

            if peer_id == "node-2":
                entered.set()
                await release.wait()

            return append_reply(peer_id, request)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        slow = asyncio.create_task(
            controller._send_append_once("node-2")
        )

        try:
            await asyncio.wait_for(
                entered.wait(),
                timeout=2,
            )

            duplicate = await controller._send_append_once(
                "node-2"
            )

            assert duplicate is None

            healthy = await asyncio.wait_for(
                controller._send_append_once("node-3"),
                timeout=2,
            )

            assert healthy is not None
            assert not slow.done()

            assert calls == ["node-2", "node-3"]

        finally:
            release.set()

            await asyncio.wait_for(
                slow,
                timeout=2,
            )

    asyncio.run(scenario())

    assert controller._inflight == {}


# Expected network errors
@pytest.mark.parametrize(
    "error_type",
    [
        TransportTimeoutError,
        TransportConnectionError,
        TransportHTTPError,
        InvalidResponseError,
    ],
)
def test_outbound_peer_error_no_progress(
    append_node,
    monkeypatch,
    error_type,
):
    controller, state, store, election, timers = append_node

    async def fail(*args):
        raise error_type("Injected peer failure")

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            fail,
        )

        result = await controller._send_append_once(
            "node-2"
        )

        assert result is None

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.LEADER

    assert controller._match_index["node-2"] == 0
    assert controller._inflight == {}

    assert store.load().commit_index == 0


# Local failure and cancellation
def test_outbound_local_failure_fails_closed(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def fail(*args):
        raise StorageError("Injected local clock failure")

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            fail,
        )

        with pytest.raises(
            StorageError,
            match="Injected local clock failure",
        ):
            await controller._send_append_once("node-2")

    asyncio.run(scenario())

    assert not state.available
    assert controller._inflight == {}
    assert election.heartbeat_token is None


def test_outbound_cancellation_releases_peer(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        entered = asyncio.Event()

        async def send(*args):
            entered.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        task = asyncio.create_task(
            controller._send_append_once("node-2")
        )

        await asyncio.wait_for(
            entered.wait(),
            timeout=2,
        )

        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())

    assert state.available
    assert controller._inflight == {}


def test_outbound_missing_suffix_fails_closed(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            controller._next_index["node-2"] = 1

        monkeypatch.setattr(
            store,
            "entries_from",
            lambda index: [],
        )

        with pytest.raises(
            StorageError,
            match="Unexpected leader log suffix length",
        ):
            await controller._send_append_once("node-2")

    asyncio.run(scenario())

    assert not state.available
    assert controller._inflight == {}


# Obsolete replication attempt protection
def test_outbound_old_cleanup_preserves_new_attempt(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    original_call = controller._transport.call

    async def scenario():
        await elect_leader(election, state)

        first_entered = asyncio.Event()
        second_entered = asyncio.Event()

        first_release = asyncio.Event()
        second_release = asyncio.Event()

        async def send(peer_id, rpc, request):
            if rpc == "vote":
                return await original_call(
                    peer_id,
                    rpc,
                    request,
                )

            if request.term == 1:
                first_entered.set()
                await first_release.wait()
            else:
                second_entered.set()
                await second_release.wait()

            return append_reply(peer_id, request)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        old = asyncio.create_task(
            controller._send_append_once("node-2")
        )

        new = None

        try:
            await asyncio.wait_for(
                first_entered.wait(),
                timeout=2,
            )

            await election.on_vote(
                RequestVote(
                    term=2,
                    candidate_id="node-2",
                    last_log_index=1,
                    last_log_term=1,
                )
            )

            await elect_leader(election, state)

            new = asyncio.create_task(
                controller._send_append_once("node-2")
            )

            await asyncio.wait_for(
                second_entered.wait(),
                timeout=2,
            )

            reservation = controller._inflight["node-2"]

            first_release.set()

            await asyncio.wait_for(
                old,
                timeout=2,
            )

            assert (
                controller._inflight["node-2"]
                is reservation
            )

            assert await controller._send_append_once(
                "node-2"
            ) is None

        finally:
            first_release.set()
            second_release.set()

            await asyncio.wait_for(
                old,
                timeout=2,
            )

            if new is not None:
                await asyncio.wait_for(
                    new,
                    timeout=2,
                )

    asyncio.run(scenario())

    assert controller._inflight == {}
    assert state.current_term == 3


# Response test helper
def response_envelope(
    peer_id,
    request,
    *,
    sender=None,
    **changes,
):
    fields = {
        "term": request.term,
        "success": True,
        "match_index": (
            request.prev_log_index
            + len(request.entries)
        ),
        "conflict_index": None,
    }

    fields.update(changes)

    return RpcEnvelope[AppendResponse](
        message_id="append-reply",
        sender_id=peer_id if sender is None else sender,
        lamport=1,
        payload=AppendResponse.model_construct(**fields),
    )


# Valid and invalid response tests
def test_reply_valid_acknowledgement_is_monotonic(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(peer_id, request)

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")
        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert controller._match_index == {
        "node-2": 1,
        "node-3": 0,
    }

    assert controller._next_index["node-2"] == 2
    assert store.load().commit_index == state.commit_index == 1

    assert store.load().last_applied == state.last_applied == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"sender": "node-3", "term": 9},
        {"term": 0},
        {"match_index": 2},
        {"match_index": 0},
        {"conflict_index": 1},
        {"term": True},
        {"match_index": True},
        {"success": False, "match_index": 1},
        {"term": MAX_RAFT_INTEGER + 1},
    ],
)
def test_reply_invalid_acknowledgement_ignored(
    append_node,
    monkeypatch,
    changes,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
            **changes,
        )

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.LEADER
    assert state.current_term == 1

    assert controller._match_index["node-2"] == 0
    assert controller._next_index["node-2"] == 2


# Conflict backtracking tests
@pytest.mark.parametrize(
    "hint,expected",
    [
        (None, 4),
        (1, 1),
        (2, 2),
        (9, 4),
        (4, 4),
    ],
)
def test_reply_conflict_hint_backtracks_once(
    append_node,
    monkeypatch,
    hint,
    expected,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    calls = []

    async def send(peer_id, rpc, request):
        calls.append(request)

        return response_envelope(
            peer_id,
            request,
            success=False,
            match_index=0,
            conflict_index=hint,
        )

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert len(calls) == 1

    assert controller._next_index["node-2"] == expected
    assert controller._match_index["node-2"] == 0

    assert state.available


@pytest.mark.parametrize(
    "known_match",
    [0, 1],
)
def test_reply_backtracking_preserves_floor(
    append_node,
    monkeypatch,
    known_match,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
            success=False,
            match_index=0,
            conflict_index=1,
        )

    async def scenario():
        await elect_leader(election, state)

        await sync_progress(controller)

        async with controller._lock:
            controller._match_index["node-2"] = known_match

            controller._next_index["node-2"] = (
                known_match + 1
            )

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert controller._next_index["node-2"] == (
        known_match + 1
    )

    assert controller._match_index["node-2"] == known_match


# Higher-term step-down
def test_reply_higher_term_steps_down(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
            term=2,
            success=False,
            match_index=0,
        )

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.FOLLOWER

    assert state.current_term == store.load().current_term == 2
    assert store.load().voted_for is None

    assert election.heartbeat_token is None
    assert controller._match_index == {}

    assert [
        event[0]
        for event in timers.events[-2:]
    ] == [
        "cancel_heartbeat",
        "reset_election",
    ]


# Obsolete response handling
@pytest.mark.parametrize(
    "higher",
    [False, True],
)
def test_reply_obsolete_generation(
    append_node,
    monkeypatch,
    higher,
):
    controller, state, store, election, timers = append_node

    original_call = controller._transport.call

    async def scenario():
        await elect_leader(election, state)

        entered = asyncio.Event()
        release = asyncio.Event()

        async def send(peer_id, rpc, request):
            if rpc == "vote":
                return await original_call(
                    peer_id,
                    rpc,
                    request,
                )

            entered.set()

            await release.wait()

            if higher:
                return response_envelope(
                    peer_id,
                    request,
                    term=4,
                    success=False,
                    match_index=0,
                )

            return response_envelope(
                peer_id,
                request,
            )

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        old = asyncio.create_task(
            controller.replicate("node-2")
        )

        try:
            await asyncio.wait_for(
                entered.wait(),
                timeout=2,
            )

            await election.on_vote(
                RequestVote(
                    term=2,
                    candidate_id="node-2",
                    last_log_index=1,
                    last_log_term=1,
                )
            )

            await elect_leader(election, state)

            await sync_progress(controller)

        finally:
            release.set()

            await asyncio.wait_for(
                old,
                timeout=2,
            )

    asyncio.run(scenario())

    if higher:
        assert state.role == NodeRole.FOLLOWER
        assert store.load().current_term == 4

        assert controller._match_index == {}
        assert election.heartbeat_token is None

    else:
        assert state.role == NodeRole.LEADER
        assert store.load().current_term == 3

        assert controller._match_index == {
            "node-2": 0,
            "node-3": 0,
        }


# Higher-term persistence failure
def test_reply_higher_term_persistence_failure(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
            term=2,
            success=False,
            match_index=0,
        )

    def fail(*args):
        raise StorageError(
            "Injected term persistence failure"
        )

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        monkeypatch.setattr(
            store,
            "persist_term_vote",
            fail,
        )

        with pytest.raises(
            StorageError,
            match="Injected term persistence failure",
        ):
            await controller.replicate("node-2")

    asyncio.run(scenario())

    assert not state.available
    assert election.heartbeat_token is None

    assert controller._inflight == {}

    assert store.load().current_term == 1


# SQLite catch-up integration test
def test_reply_ar18_three_node_sqlite_catchup(
    append_node,
    monkeypatch,
    tmp_path,
):
    controller, state, store, election, timers = append_node

    seed_log(state, store, [1, 2, 2])

    with (
        closing(sqlite3.connect(":memory:")) as db2,
        closing(sqlite3.connect(":memory:")) as db3,
    ):
        followers = {}
        follower_stores = {}

        for peer_id, db, terms in [
            ("node-2", db2, [1]),
            ("node-3", db3, [1, 2, 2]),
        ]:
            initialize(db)

            peer_store = SQLiteStore(db)

            peer_state = RaftState(
                peer_id,
                peer_store,
            )

            peer_state.restore(
                restore_and_replay(db)
            )

            seed_log(
                peer_state,
                peer_store,
                terms,
            )

            config = NodeConfig(
                node_id=peer_id,
                cluster_members=dict(
                    controller._config.cluster_members
                ),
                db_path=tmp_path / f"{peer_id}.db",
            )

            lock = asyncio.Lock()

            peer_transport = GrantVoteTransport()

            peer_election = ElectionController(
                config,
                peer_state,
                peer_store,
                peer_transport,
                RecordingTimers(),
                protocol_lock=lock,
            )

            followers[peer_id] = AppendController(
                config,
                peer_state,
                peer_store,
                peer_transport,
                peer_election,
                BookingStateMachine(db),
                protocol_lock=lock,
            )

            follower_stores[peer_id] = peer_store

        async def send(peer_id, rpc, request):
            assert rpc == "append"
            assert not controller._lock.locked()

            result = await followers[peer_id].on_append(
                request
            )

            return RpcEnvelope[AppendResponse](
                message_id="append-reply",
                sender_id=peer_id,
                lamport=1,
                payload=result,
            )

        async def scenario():
            await elect_leader(election, state)

            monkeypatch.setattr(
                controller._transport,
                "call",
                send,
            )

            await controller.replicate("node-2")

            assert controller._next_index["node-2"] == 2
            assert controller._match_index["node-2"] == 0

            await controller.replicate("node-2")

            await controller.replicate("node-3")
            await controller.replicate("node-3")
            await controller.replicate("node-2")

        asyncio.run(scenario())

        leader_log = store.entries_from(1)

        assert controller._match_index == {
            "node-2": 4,
            "node-3": 4,
        }

        assert controller._next_index == {
            "node-2": 5,
            "node-3": 5,
        }

        for peer_store in follower_stores.values():
            assert peer_store.entries_from(1) == leader_log

            snapshot = peer_store.load()

            assert snapshot.current_term == 3
            assert snapshot.last_log_index == 4
            assert snapshot.commit_index == 4
            assert snapshot.last_applied == 4

        assert store.load().commit_index == state.commit_index == 4

        assert store.load().last_applied == state.last_applied == 4


# Actual SQLite majority fixture
@pytest.fixture(params=[3, 5])
def majority_node(tmp_path, request):
    cluster_size = request.param

    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db)

        store = SQLiteStore(db)

        state = RaftState("node-1", store)

        store.persist_term_vote(2, None)

        assert store.append_or_replace(
            0,
            0,
            [
                booking_entry(1, "A01"),
                booking_entry(2, "A02"),
            ],
        )

        state.restore(
            restore_and_replay(db)
        )

        config = NodeConfig(
            node_id="node-1",
            cluster_members={
                f"node-{i}": f"http://localhost:{8000 + i}"
                for i in range(1, cluster_size + 1)
            },
            db_path=tmp_path / "majority.db",
        )

        lock = asyncio.Lock()
        timers = RecordingTimers()
        transport = GrantVoteTransport()

        election = ElectionController(
            config,
            state,
            store,
            transport,
            timers,
            protocol_lock=lock,
        )

        controller = AppendController(
            config,
            state,
            store,
            transport,
            election,
            BookingStateMachine(db),
            protocol_lock=lock,
        )

        yield controller, state, store, election, timers


def count_majority_rows(store, table):
    assert table in {"bookings", "request_results"}

    return store._db.execute(
        f"SELECT COUNT(*) FROM {table}"
    ).fetchone()[0]


# Three-node and five-node majority commitment
def test_majority_ar10_ar11_ar13_ar15_durable_noop(
    majority_node,
    monkeypatch,
):
    controller, state, store, election, timers = majority_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
        )

    async def scenario():
        await elect_leader(election, state)

        assert election.leader_start.noop_index == 3
        assert store.load().commit_index == 0

        monkeypatch.setattr(
            controller._transport,
            "call",
            send,
        )

        await controller.replicate("node-2")
        await controller.replicate("node-2")

        if controller._config.cluster_size == 5:
            assert store.load().commit_index == 0
            assert state.last_applied == 0

            assert count_majority_rows(
                store,
                "bookings",
            ) == 0

            await controller.replicate("node-3")

        assert state.role == NodeRole.LEADER

        assert store.load().commit_index == state.commit_index == 3

        assert store.load().last_applied == state.last_applied == 3

        # Duplicate success must not duplicate application.
        await controller.replicate("node-2")

    asyncio.run(scenario())

    assert store.load().last_log_index == 3

    assert count_majority_rows(
        store,
        "bookings",
    ) == 2

    assert count_majority_rows(
        store,
        "request_results",
    ) == 2


# Isolated leader and minority protection
def test_majority_ar12_isolated_leader_never_commits(
    majority_node,
    monkeypatch,
):
    controller, state, store, election, timers = majority_node

    async def timeout(*args):
        raise TransportTimeoutError(
            "Injected peer timeout"
        )

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            timeout,
        )

        await asyncio.gather(
            *(
                controller.replicate(peer_id)
                for peer_id in controller._config.peers
            )
        )

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.LEADER

    assert store.load().last_log_index == 3

    assert store.load().commit_index == state.commit_index == 0

    assert store.load().last_applied == state.last_applied == 0

    assert count_majority_rows(
        store,
        "bookings",
    ) == 0


# Prior-term commitment protection
def test_majority_ar14_prior_term_progress_cannot_commit(
    majority_node,
):
    controller, state, store, election, timers = majority_node

    async def scenario():
        await elect_leader(election, state)

        async with controller._lock:
            controller._sync_leader_progress_locked()

            # Inject verified prior-term progress only.
            # The current-term NOOP remains unverified.
            for peer_id in controller._config.peers:
                controller._match_index[peer_id] = 2
                controller._next_index[peer_id] = 3

            controller._advance_leader_commit_locked()

    asyncio.run(scenario())

    assert store.load().current_term == 3

    assert store.term_at(2) == 2

    assert store.load().commit_index == state.commit_index == 0

    assert store.load().last_applied == state.last_applied == 0

    assert count_majority_rows(
        store,
        "bookings",
    ) == 0


# Majority driving helper
async def drive_majority(
    controller,
    state,
    election,
    monkeypatch,
):
    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
        )

    await elect_leader(election, state)

    monkeypatch.setattr(
        controller._transport,
        "call",
        send,
    )

    required_followers = (
        controller._config.quorum_size - 1
    )

    peers = list(controller._config.peers)

    for peer_id in peers[:required_followers]:
        await controller.replicate(peer_id)


# Leader commit persistence failure
def test_majority_ar19_commit_failure(
    majority_node,
    monkeypatch,
):
    controller, state, store, election, timers = majority_node

    with store._db:
        store._db.execute(
            """
            CREATE TRIGGER reject_leader_commit
            BEFORE UPDATE OF commit_index ON raft_metadata
            BEGIN
                SELECT RAISE(ABORT, 'injected commit failure');
            END
            """
        )

    with pytest.raises(
        StorageError,
        match="Failed to persist commit",
    ):
        asyncio.run(
            drive_majority(
                controller,
                state,
                election,
                monkeypatch,
            )
        )

    assert not state.available

    assert election.heartbeat_token is None

    assert controller._match_index == {}

    assert store.load().last_log_index == 3

    assert store.load().commit_index == 0
    assert store.load().last_applied == 0

    assert count_majority_rows(
        store,
        "bookings",
    ) == 0


# Leader application failure and recovery
def test_majority_ar19_application_failure_recovery(
    majority_node,
    monkeypatch,
):
    controller, state, store, election, timers = majority_node

    with store._db:
        store._db.execute(
            """
            CREATE TRIGGER reject_leader_apply
            BEFORE UPDATE OF last_applied ON state_metadata
            WHEN NEW.last_applied = 2
            BEGIN
                SELECT RAISE(
                    ABORT,
                    'injected application failure'
                );
            END
            """
        )

    with pytest.raises(StorageError):
        asyncio.run(
            drive_majority(
                controller,
                state,
                election,
                monkeypatch,
            )
        )

    assert not state.available

    assert election.heartbeat_token is None

    assert controller._match_index == {}

    snapshot = store.load()

    assert snapshot.commit_index == 3
    assert snapshot.last_applied == 1

    assert count_majority_rows(
        store,
        "bookings",
    ) == 1

    with store._db:
        store._db.execute(
            "DROP TRIGGER reject_leader_apply"
        )

    recovered = RaftState(
        "node-1",
        store,
    )

    recovered.restore(
        restore_and_replay(store._db)
    )

    assert recovered.available

    assert recovered.role == NodeRole.FOLLOWER

    assert recovered.commit_index == 3
    assert recovered.last_applied == 3

    assert count_majority_rows(
        store,
        "bookings",
    ) == 2

    assert count_majority_rows(
        store,
        "request_results",
    ) == 2


# Heartbeat tests
def test_heartbeat_active_generation_propagates_commit(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node
    sent = []

    async def send(peer_id, rpc, request):
        assert not controller._lock.locked()
        sent.append((peer_id, request))
        return response_envelope(peer_id, request)

    async def scenario():
        await elect_leader(election, state)
        token = election.heartbeat_token

        monkeypatch.setattr(controller._transport, "call", send)

        await controller.on_heartbeat(token)

        assert state.commit_index == state.last_applied == 1

        sent.clear()
        await controller.on_heartbeat(token)

    asyncio.run(scenario())

    assert {peer for peer, _ in sent} == {"node-2", "node-3"}
    assert all(request.leader_commit == 1 for _, request in sent)
    assert all(request.entries == [] for _, request in sent)
    assert store.load().last_log_index == 1
    assert controller._heartbeat_round is None


@pytest.mark.parametrize(
    "bad_token",
    [None, True, 0, -1, 999],
)
def test_heartbeat_stale_or_invalid_token_ignored(
    append_node,
    monkeypatch,
    bad_token,
):
    controller, state, store, election, timers = append_node

    async def unexpected(*args):
        pytest.fail("Stale heartbeat sent an RPC")

    async def scenario():
        await elect_leader(election, state)
        before = store.load()

        monkeypatch.setattr(
            controller._transport,
            "call",
            unexpected,
        )

        await controller.on_heartbeat(bad_token)

        assert store.load() == before

    asyncio.run(scenario())

    assert controller._heartbeat_round is None
    assert controller._match_index == {}


def test_heartbeat_follower_no_send(append_node):
    controller, state, store, election, timers = append_node

    asyncio.run(controller.on_heartbeat(1))

    assert controller._heartbeat_round is None
    assert controller._match_index == {}


def test_heartbeat_independent_peer_and_duplicate_round(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)
        token = election.heartbeat_token

        slow_entered = asyncio.Event()
        healthy_sent = asyncio.Event()
        release = asyncio.Event()
        calls = []

        async def send(peer_id, rpc, request):
            calls.append(peer_id)

            if peer_id == "node-2":
                slow_entered.set()
                await release.wait()
                raise TransportTimeoutError("Injected timeout")

            healthy_sent.set()
            return response_envelope(peer_id, request)

        monkeypatch.setattr(controller._transport, "call", send)

        task = asyncio.create_task(
            controller.on_heartbeat(token)
        )

        try:
            await asyncio.wait_for(slow_entered.wait(), 2)
            await asyncio.wait_for(healthy_sent.wait(), 2)

            assert state.commit_index == 1
            assert not task.done()

            await controller.on_heartbeat(token)

            assert sorted(calls) == ["node-2", "node-3"]

        finally:
            release.set()
            await asyncio.wait_for(task, 2)

    asyncio.run(scenario())

    assert controller._match_index == {
        "node-2": 0,
        "node-3": 1,
    }
    assert state.available
    assert controller._heartbeat_round is None


def test_heartbeat_old_generation_cannot_send_new_rpc(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def unexpected(*args):
        pytest.fail("Obsolete generation sent an RPC")

    async def scenario():
        await elect_leader(election, state)

        old_token = election.heartbeat_token
        old_generation = (state.current_term, old_token)

        await election.on_vote(
            RequestVote(
                term=2,
                candidate_id="node-2",
                last_log_index=1,
                last_log_term=1,
            )
        )

        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            unexpected,
        )

        await controller.on_heartbeat(old_token)

        assert await controller._send_append_once(
            "node-2",
            expected_generation=old_generation,
        ) is None

    asyncio.run(scenario())

    assert state.current_term == 3
    assert store.load().commit_index == 0


def test_heartbeat_higher_term_invalidates_token(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(
            peer_id,
            request,
            term=2,
            success=False,
            match_index=0,
        )

    async def scenario():
        await elect_leader(election, state)
        old_token = election.heartbeat_token

        monkeypatch.setattr(controller._transport, "call", send)

        await controller.on_heartbeat(old_token)
        await controller.on_heartbeat(old_token)

    asyncio.run(scenario())

    assert state.role == NodeRole.FOLLOWER
    assert store.load().current_term == 2
    assert election.heartbeat_token is None
    assert controller._heartbeat_round is None
    assert controller._inflight == {}


def test_heartbeat_cancelled_round_drains_children(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)

        entered = asyncio.Event()
        peers = set()

        async def send(peer_id, rpc, request):
            peers.add(peer_id)

            if len(peers) == 2:
                entered.set()

            await asyncio.Event().wait()

        monkeypatch.setattr(controller._transport, "call", send)

        task = asyncio.create_task(
            controller.on_heartbeat(election.heartbeat_token)
        )

        await asyncio.wait_for(entered.wait(), 2)

        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(scenario())

    assert controller._heartbeat_round is None
    assert controller._inflight == {}
    assert state.available


def test_heartbeat_unexpected_child_cancellation_fails_closed(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    async def cancel(*args):
        raise asyncio.CancelledError()

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(
            controller._transport,
            "call",
            cancel,
        )

        with pytest.raises(
            RuntimeError,
            match="cancelled unexpectedly",
        ):
            await controller.on_heartbeat(
                election.heartbeat_token
            )

    asyncio.run(scenario())

    assert not state.available
    assert election.heartbeat_token is None
    assert controller._inflight == {}


def test_heartbeat_storage_failure_fails_closed(
    append_node,
    monkeypatch,
):
    controller, state, store, election, timers = append_node

    def fail():
        raise StorageError("Injected heartbeat storage failure")

    async def scenario():
        await elect_leader(election, state)

        monkeypatch.setattr(store, "load", fail)

        with pytest.raises(
            StorageError,
            match="Injected heartbeat storage failure",
        ):
            await controller.on_heartbeat(
                election.heartbeat_token
            )

    asyncio.run(scenario())

    assert not state.available
    assert election.heartbeat_token is None
    assert controller._heartbeat_round is None


@pytest.mark.parametrize(
    "recovering_has_suffix",
    [False, True],
)
def test_integration_ar22_real_transport_and_restart(
    tmp_path,
    recovering_has_suffix,
):
    """Verify real three-node replication and durable restart recovery."""
    import asyncio
    import sqlite3
    from contextlib import closing
    from types import SimpleNamespace

    import httpx

    from src.common.schemas import (
        AppendEntries,
        Command,
        CommandType,
        LogEntry,
        NodeRole,
        RequestVote,
        RpcEnvelope,
    )
    from src.config import NodeConfig
    from src.consensus.append import AppendController
    from src.consensus.election import ElectionController
    from src.consensus.state import RaftState
    from src.fault_tolerance.timers import RaftTimers
    from src.fault_tolerance.transport import PeerTransport
    from src.ordering.hooks import RpcOrderingHooks
    from src.ordering.persistent_clock import PersistentLamportClock
    from src.replication.recovery import (
        restore_and_replay,
        state_digest,
    )
    from src.replication.schema import initialize
    from src.replication.state_machine import BookingStateMachine
    from src.replication.storage import SQLiteStore

    members = {
        node_id: f"http://{node_id}:8000"
        for node_id in ("node-1", "node-2", "node-3")
    }

    paths = {
        node_id: tmp_path / f"{node_id}.db"
        for node_id in members
    }

    def booking(index, term, request_id, seat):
        return LogEntry(
            index=index,
            term=term,
            command=Command(
                type=CommandType.BOOK,
                payload={
                    "request_id": request_id,
                    "client_id": "client-1",
                    "event_id": "event-1",
                    "seat_id": seat,
                },
            ),
        )

    prefix = booking(1, 1, "req-prefix", "A01")
    intended = booking(2, 2, "req-intended", "A02")
    conflicting = booking(2, 1, "req-conflict", "A03")

    def requests(db):
        return {
            row[0]
            for row in db.execute(
                "SELECT request_id FROM bookings"
            )
        }

    # Create independent durable histories.
    for node_id, path in paths.items():
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
            store = SQLiteStore(db)

            store.persist_term_vote(2, None)

            entries = [prefix]

            if node_id == "node-1":
                entries.append(intended)
            elif node_id == "node-2":
                entries.append(conflicting)
            elif recovering_has_suffix:
                entries.append(intended)

            assert store.append_or_replace(0, 0, entries)

            store.persist_commit(1)

            if node_id != "node-3":
                BookingStateMachine(db).apply_through(1)
            else:
                # Simulate committed but unapplied durable state.
                assert store.load().last_applied == 0

    async def scenario():
        nodes = {}
        blocked = set()
        history = []

        async def route(http_request):
            """Dispatch real RPC envelopes inside the test harness."""
            target = http_request.url.host
            path = http_request.url.path

            if target in blocked:
                raise httpx.ReadTimeout(
                    "Injected unavailable peer",
                    request=http_request,
                )

            node = nodes[target]

            if path == "/internal/v1/vote":
                envelope = (
                    RpcEnvelope[RequestVote].model_validate_json(
                        http_request.content
                    )
                )

                assert (
                    envelope.sender_id
                    == envelope.payload.candidate_id
                )

                handler = node.election.on_vote

            else:
                assert path == "/internal/v1/append"

                envelope = (
                    RpcEnvelope[AppendEntries].model_validate_json(
                        http_request.content
                    )
                )

                assert (
                    envelope.sender_id
                    == envelope.payload.leader_id
                )

                handler = node.append.on_append

            assert envelope.sender_id in members
            assert envelope.sender_id != target
            assert envelope.correlation_id is None

            node.hooks.observe(envelope)

            assert node.clock.value > envelope.lamport

            response = await handler(envelope.payload)

            reply = node.hooks.stamp(
                response,
                correlation_id=envelope.message_id,
            )

            assert reply.lamport > envelope.lamport

            history.append(
                (target, envelope.payload, response)
            )

            return httpx.Response(
                200,
                json=reply.model_dump(mode="json"),
            )

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(route)
        ) as client:

            def start_node(node_id):
                """Restore one node and construct its real mechanisms."""
                db = sqlite3.connect(paths[node_id])

                try:
                    db.execute("PRAGMA foreign_keys = ON")

                    store = SQLiteStore(db)

                    state = RaftState(node_id, store)
                    state.restore(restore_and_replay(db))

                    clock = PersistentLamportClock(store)
                    hooks = RpcOrderingHooks(node_id, clock)

                    config = NodeConfig(
                        node_id=node_id,
                        cluster_members=members,
                        db_path=paths[node_id],
                    )

                    lock = asyncio.Lock()

                    transport = PeerTransport(
                        config,
                        client,
                        hooks.stamp,
                        hooks.observe,
                    )

                    election_waits = asyncio.Queue()
                    heartbeat_waits = asyncio.Queue()
                    election_done = asyncio.Queue()
                    heartbeat_done = asyncio.Queue()

                    async def controlled_sleep(delay):
                        """Release timers deterministically."""
                        gate = asyncio.Event()

                        queue = (
                            heartbeat_waits
                            if delay
                            == config.heartbeat_interval_ms / 1000
                            else election_waits
                        )

                        queue.put_nowait(gate)

                        await gate.wait()

                    async def on_timeout(token):
                        await election.on_timeout(token)
                        election_done.put_nowait(token)

                    async def on_heartbeat(token):
                        await append.on_heartbeat(token)
                        heartbeat_done.put_nowait(token)

                    timers = RaftTimers(
                        config,
                        on_timeout,
                        on_heartbeat,
                        sleep=controlled_sleep,
                    )

                    election = ElectionController(
                        config,
                        state,
                        store,
                        transport,
                        timers,
                        protocol_lock=lock,
                    )

                    append = AppendController(
                        config,
                        state,
                        store,
                        transport,
                        election,
                        BookingStateMachine(db),
                        protocol_lock=lock,
                    )

                    return SimpleNamespace(
                        db=db,
                        store=store,
                        state=state,
                        clock=clock,
                        hooks=hooks,
                        election=election,
                        append=append,
                        timers=timers,
                        election_waits=election_waits,
                        heartbeat_waits=heartbeat_waits,
                        election_done=election_done,
                        heartbeat_done=heartbeat_done,
                    )

                except BaseException:
                    db.close()
                    raise

            async def pulse(node):
                """Release one real scheduled heartbeat."""
                token = node.election.heartbeat_token

                gate = await asyncio.wait_for(
                    node.heartbeat_waits.get(),
                    5,
                )

                gate.set()

                assert await asyncio.wait_for(
                    node.heartbeat_done.get(),
                    5,
                ) == token

                assert node.timers.failure is None

            try:
                for node_id in members:
                    nodes[node_id] = start_node(node_id)

                leader = nodes["node-1"]
                follower = nodes["node-2"]
                recovering = nodes["node-3"]

                # Startup recovery applies only the committed prefix.
                assert recovering.state.last_applied == 1

                for node in nodes.values():
                    assert requests(node.db) == {"req-prefix"}

                # Trigger an election through the real scheduler.
                election_token = (
                    await leader.election.arm_election()
                )

                gate = await asyncio.wait_for(
                    leader.election_waits.get(),
                    5,
                )

                gate.set()

                assert await asyncio.wait_for(
                    leader.election_done.get(),
                    5,
                ) == election_token

                assert leader.state.role == NodeRole.LEADER
                assert leader.state.current_term == 3

                assert leader.store.load().last_log_index == 3
                assert leader.store.load().commit_index == 1

                assert (
                    leader.store.entries_from(3)[0].command.type
                    == CommandType.NOOP
                )

                # Isolate the leader from both followers.
                blocked.update(("node-2", "node-3"))

                await pulse(leader)

                assert leader.store.load().commit_index == 1

                assert requests(leader.db) == {"req-prefix"}

                # Restore majority availability through node-2.
                blocked.remove("node-2")

                for _ in range(6):
                    await pulse(leader)

                    if leader.store.load().commit_index == 3:
                        break

                assert leader.store.load().commit_index == 3
                assert leader.store.load().last_applied == 3

                # Propagate the updated commit watermark.
                await pulse(leader)

                assert follower.store.load().last_applied == 3

                assert (
                    follower.store.entries_from(1)
                    == leader.store.entries_from(1)
                )

                assert requests(follower.db) == {
                    "req-prefix",
                    "req-intended",
                }

                # Capture the isolated node's durable state.
                before = recovering.store.load()
                before_log = recovering.store.entries_from(1)
                before_clock = recovering.store.load_clock()

                assert (
                    before.commit_index
                    == before.last_applied
                    == 1
                )

                assert before_clock > 0

                # Restart the isolated node using its existing database.
                await recovering.timers.stop()
                recovering.db.close()

                del nodes["node-3"]

                recovering = start_node("node-3")
                nodes["node-3"] = recovering

                assert recovering.state.role == NodeRole.FOLLOWER

                assert recovering.store.load() == before

                assert (
                    recovering.store.entries_from(1)
                    == before_log
                )

                assert recovering.clock.value == before_clock

                assert requests(recovering.db) == {"req-prefix"}

                # Recover communication and catch up normally.
                blocked.remove("node-3")

                for _ in range(6):
                    await pulse(leader)

                    if recovering.store.load().last_applied == 3:
                        break

                assert recovering.store.load().last_applied == 3

                assert (
                    recovering.store.load_clock()
                    > before_clock
                )

                await pulse(leader)

                expected_log = leader.store.entries_from(1)

                expected_digest = state_digest(leader.db)

                # Verify no duplicate leader-start NOOP.
                assert len(expected_log) == 3
                assert expected_log[:2] == [prefix, intended]

                assert sum(
                    entry.command.type == CommandType.NOOP
                    for entry in expected_log
                ) == 1

                # Verify complete durable convergence.
                for node_id, node in nodes.items():
                    snapshot = node.store.load()

                    assert snapshot.current_term == 3

                    assert (
                        snapshot.commit_index
                        == snapshot.last_applied
                        == 3
                    )

                    assert snapshot.last_log_index == 3

                    assert (
                        node.store.entries_from(1)
                        == expected_log
                    )

                    assert (
                        state_digest(node.db)
                        == expected_digest
                    )

                    assert requests(node.db) == {
                        "req-prefix",
                        "req-intended",
                    }

                    assert (
                        node.store.load_clock()
                        == node.clock.value
                    )

                    assert node.state.available
                    assert node.timers.failure is None

                    assert node.state.role == (
                        NodeRole.LEADER
                        if node_id == "node-1"
                        else NodeRole.FOLLOWER
                    )

                # Confirm ordinary prefix rejection occurred.
                assert any(
                    target == "node-2"
                    and isinstance(request, AppendEntries)
                    and not response.success
                    for target, request, response in history
                )

            finally:
                try:
                    await asyncio.gather(
                        *(
                            node.timers.stop()
                            for node in nodes.values()
                        )
                    )
                finally:
                    for node in nodes.values():
                        node.db.close()

    asyncio.run(scenario())


# Final audit: malformed typed models and acknowledgement semantics.
@pytest.mark.parametrize("location", ["request", "entry", "command", "ordering_key"])
def test_audit_rejects_injected_request_fields(append_node, location):
    from src.common.schemas import OrderingKey

    controller, state, store, election, timers = append_node

    command = Command(
        type=CommandType.NOOP,
        payload={},
        ordering_key=OrderingKey(
            logical_timestamp=1,
            node_id="node-2",
            request_id="audit-request",
        ),
    )
    entry = make_entry(command=command)
    request = make_request(entries=[entry])
    model = {
        "request": request,
        "entry": entry,
        "command": command,
        "ordering_key": command.ordering_key,
    }[location]
    object.__setattr__(model, "unexpected_field", True)

    before = store.load()

    with pytest.raises(ValueError, match="Invalid AppendEntries request"):
        asyncio.run(controller.on_append(request))

    assert store.load() == before
    assert state.current_term == before.current_term
    assert state.available
    assert timers.events == []


@pytest.mark.parametrize("location", ["envelope", "payload"])
@pytest.mark.parametrize("higher", [False, True])
def test_audit_rejects_injected_reply_fields(
    append_node, monkeypatch, location, higher
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        changes = (
            {"term": 2, "success": False, "match_index": 0}
            if higher else {}
        )
        envelope = response_envelope(peer_id, request, **changes)
        model = envelope if location == "envelope" else envelope.payload
        object.__setattr__(model, "unexpected_field", True)
        return envelope

    async def scenario():
        await elect_leader(election, state)
        before = store.load()
        before_events = list(timers.events)
        monkeypatch.setattr(controller._transport, "call", send)

        await controller.replicate("node-2")

        assert store.load() == before
        assert timers.events == before_events

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.LEADER
    assert controller._match_index["node-2"] == 0


@pytest.mark.parametrize(
    "changes",
    [
        {"success": False, "match_index": 1},
        {"success": True, "match_index": 1},
        {"success": True, "match_index": 1, "conflict_index": 1},
    ],
)
def test_audit_inconsistent_higher_term_reply_ignored(
    append_node, monkeypatch, changes
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        return response_envelope(peer_id, request, term=2, **changes)

    async def scenario():
        await elect_leader(election, state)
        before = store.load()
        monkeypatch.setattr(controller._transport, "call", send)

        await controller.replicate("node-2")

        assert store.load() == before

    asyncio.run(scenario())

    assert state.available
    assert state.role == NodeRole.LEADER
    assert state.current_term == 1
    assert controller._match_index["node-2"] == 0


@pytest.mark.parametrize("previous_index", [1, 2])
def test_audit_follower_rejects_active_transaction(
    append_node, previous_index
):
    controller, state, store, election, timers = append_node

    async def scenario():
        assert (await controller.on_append(
            make_request(entries=[make_entry()])
        )).success

        before = store.load()
        store._db.execute("BEGIN")

        try:
            with pytest.raises(StorageError, match="active transaction"):
                await controller.on_append(make_request(
                    prev_log_index=previous_index,
                    prev_log_term=1,
                ))

            assert store._db.in_transaction
            assert not state.available
            assert store.load() == before
        finally:
            store._db.rollback()

    asyncio.run(scenario())


def test_audit_leader_rejects_active_transaction_on_reply(
    append_node, monkeypatch
):
    controller, state, store, election, timers = append_node

    async def send(peer_id, rpc, request):
        store._db.execute("BEGIN")
        return response_envelope(peer_id, request)

    async def scenario():
        await elect_leader(election, state)
        before = store.load()
        monkeypatch.setattr(controller._transport, "call", send)

        try:
            with pytest.raises(StorageError, match="active transaction"):
                await controller.replicate("node-2")

            assert store._db.in_transaction
            assert store.load() == before
            assert not state.available
        finally:
            store._db.rollback()

    asyncio.run(scenario())


@pytest.mark.parametrize("reservation", ["peer", "heartbeat"])
def test_audit_repeated_cancellation_releases_reservations(
    append_node, monkeypatch, reservation
):
    controller, state, store, election, timers = append_node

    async def scenario():
        await elect_leader(election, state)
        entered = asyncio.Event()
        entered_count = 0

        async def hang(*args, **kwargs):
            nonlocal entered_count
            entered_count += 1
            if entered_count == (1 if reservation == "peer" else 2):
                entered.set()
            await asyncio.Event().wait()

        if reservation == "peer":
            monkeypatch.setattr(controller._transport, "call", hang)
            task = asyncio.create_task(controller.replicate("node-2"))
        else:
            monkeypatch.setattr(controller, "_send_append_once", hang)
            task = asyncio.create_task(
                controller.on_heartbeat(election.heartbeat_token)
            )

        await asyncio.wait_for(entered.wait(), 2)

        async with controller._lock:
            task.cancel()

            # Let cancellation reach the finally block waiting on the lock.
            for _ in range(5):
                await asyncio.sleep(0)

            task.cancel()
            await asyncio.sleep(0)

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)

        assert controller._inflight == {}
        assert controller._heartbeat_round is None
        assert state.available

    asyncio.run(scenario())
