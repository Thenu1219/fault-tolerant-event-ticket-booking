import sqlite3
from contextlib import ExitStack, closing

import pytest
import asyncio
import httpx

from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.common.schemas import (
    Command,
    CommandType,
    LogEntry,
    NodeRole,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.consensus.state import RaftState
from src.replication.schema import initialize
from src.replication.storage import SQLiteStore, StorageError
from src.fault_tolerance.transport import (
    PeerTransport,
    TransportConnectionError,
)


@pytest.fixture
def election_state():
    with closing(sqlite3.connect(":memory:")) as db:
        initialize(db)

        store = SQLiteStore(db)
        state = RaftState("node-1", store)
        state.restore(store.load())

        yield state, store


def test_candidate_persists_self_vote(election_state):
    state, store = election_state

    term = state.start_election()
    snapshot = store.load()

    assert term == 1
    assert state.current_term == 1
    assert state.voted_for == "node-1"
    assert state.role == NodeRole.CANDIDATE
    assert state.leader_id is None
    assert state.available is True

    assert snapshot.current_term == 1
    assert snapshot.voted_for == "node-1"


def test_candidate_starts_new_term(election_state):
    state, store = election_state

    assert state.start_election() == 1
    assert state.start_election() == 2

    assert state.current_term == 2
    assert state.role == NodeRole.CANDIDATE
    assert store.load().current_term == 2
    assert store.load().voted_for == "node-1"


def test_leader_cannot_start_election(election_state):
    state, store = election_state

    state.start_election()
    state.role = NodeRole.LEADER
    state.leader_id = state.node_id

    with pytest.raises(
        RuntimeError,
        match="Leader cannot start an election",
    ):
        state.start_election()

    assert state.current_term == 1
    assert state.role == NodeRole.LEADER
    assert store.load().current_term == 1


def test_unavailable_state_cannot_start_election(
    election_state,
):
    state, store = election_state

    state.available = False

    with pytest.raises(
        RuntimeError,
        match="Raft state is unavailable",
    ):
        state.start_election()

    assert state.current_term == 0
    assert store.load().current_term == 0


def test_candidate_persistence_failure(
    election_state,
    monkeypatch,
):
    state, store = election_state

    def fail_persistence(term, voted_for):
        raise StorageError("Simulated persistence failure")

    monkeypatch.setattr(
        store,
        "persist_term_vote",
        fail_persistence,
    )

    with pytest.raises(StorageError):
        state.start_election()

    assert state.current_term == 0
    assert state.voted_for is None
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.available is False

    assert store.load().current_term == 0
    assert store.load().voted_for is None


def test_record_vote_preserves_one_vote_per_term(
    election_state,
):
    state, store = election_state

    state.step_down(1)

    assert state.record_vote("node-2") is True
    assert state.record_vote("node-2") is True
    assert state.record_vote("node-3") is False

    assert state.current_term == 1
    assert state.voted_for == "node-2"
    assert store.load().voted_for == "node-2"


def test_vote_persistence_failure(
    election_state,
    monkeypatch,
):
    state, store = election_state

    state.step_down(1)

    def fail_persistence(term, voted_for):
        raise StorageError("Simulated vote persistence failure")

    monkeypatch.setattr(
        store,
        "persist_term_vote",
        fail_persistence,
    )

    with pytest.raises(StorageError):
        state.record_vote("node-2")

    assert state.current_term == 1
    assert state.voted_for is None
    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert store.load().current_term == 1
    assert store.load().voted_for is None


class FakeElectionTimers:
    """Record timer operations without scheduling real timers."""

    def __init__(self):
        self.election_tokens = []
        self.heartbeat_tokens = []
        self.election_cancellations = 0
        self.heartbeat_cancellations = 0

    def reset_election(self, token):
        self.election_tokens.append(token)

    def cancel_election(self):
        self.election_cancellations += 1

    def schedule_heartbeat(self, token):
        self.heartbeat_tokens.append(token)

    def cancel_heartbeat(self):
        self.heartbeat_cancellations += 1


class FakeElectionTransport:
    """Reject unexpected network calls during foundation tests."""

    async def call(self, peer_id, rpc, payload):
        raise AssertionError("Unexpected outbound RPC")


def make_election_config(tmp_path, member_count=3):
    return NodeConfig(
        node_id="node-1",
        cluster_members={
            f"node-{number}": f"http://localhost:{8000 + number}"
            for number in range(1, member_count + 1)
        },
        db_path=tmp_path / "node-1.db",
        rpc_timeout_ms=300,
    )


@pytest.fixture
def election_controller(election_state, tmp_path):
    state, store = election_state

    timers = FakeElectionTimers()
    transport = FakeElectionTransport()

    controller = ElectionController(
        config=make_election_config(tmp_path),
        state=state,
        storage=store,
        transport=transport,
        timers=timers,
    )

    return controller, state, store, timers


@pytest.mark.parametrize(
    ("member_count", "expected_quorum"),
    [
        (3, 2),
        (5, 3),
    ],
)
def test_controller_fixed_quorum(
    election_state,
    tmp_path,
    member_count,
    expected_quorum,
):
    state, store = election_state

    controller = ElectionController(
        config=make_election_config(tmp_path, member_count),
        state=state,
        storage=store,
        transport=FakeElectionTransport(),
        timers=FakeElectionTimers(),
    )

    assert controller.quorum_size == expected_quorum


def test_controller_rejects_mismatched_node_id(
    election_state,
    tmp_path,
):
    _, store = election_state

    state = RaftState("different-node", store)

    with pytest.raises(
        ValueError,
        match="node IDs must match",
    ):
        ElectionController(
            config=make_election_config(tmp_path),
            state=state,
            storage=store,
            transport=FakeElectionTransport(),
            timers=FakeElectionTimers(),
        )


def test_controller_arms_fresh_election(
    election_controller,
):
    controller, state, store, timers = election_controller

    token = asyncio.run(controller.arm_election())

    assert token == 1
    assert timers.election_tokens == [1]
    assert state.role == NodeRole.FOLLOWER
    assert state.current_term == 0
    assert store.load().current_term == 0


def test_controller_reset_changes_timer_token(
    election_controller,
):
    controller, state, store, timers = election_controller

    async def reset_twice():
        first = await controller.arm_election()
        second = await controller.arm_election()
        return first, second

    first, second = asyncio.run(reset_twice())

    assert first == 1
    assert second == 2
    assert timers.election_tokens == [1, 2]
    assert state.current_term == 0
    assert store.load().current_term == 0


def test_controller_unavailable_node_cannot_arm(
    election_controller,
):
    controller, state, _, timers = election_controller

    state.available = False

    with pytest.raises(
        RuntimeError,
        match="Raft state is unavailable",
    ):
        asyncio.run(controller.arm_election())

    assert timers.election_tokens == []


def test_controller_leader_cannot_arm(
    election_controller,
):
    controller, state, _, timers = election_controller

    state.start_election()
    state.role = NodeRole.LEADER
    state.leader_id = state.node_id

    with pytest.raises(
        RuntimeError,
        match="Leader cannot arm an election timeout",
    ):
        asyncio.run(controller.arm_election())

    assert timers.election_tokens == []
    assert state.role == NodeRole.LEADER


def test_controller_failed_timer_reset_invalidates_token(
    election_controller,
    monkeypatch,
):
    controller, state, store, timers = election_controller

    def fail_reset(token):
        raise RuntimeError("Simulated timer failure")

    monkeypatch.setattr(
        timers,
        "reset_election",
        fail_reset,
    )

    async def fail_and_recover():
        with pytest.raises(
            RuntimeError,
            match="Simulated timer failure",
        ):
            await controller.arm_election()

        assert controller._election_token is None

        monkeypatch.undo()

        return await controller.arm_election()

    token = asyncio.run(fail_and_recover())

    assert token == 2
    assert timers.election_tokens == [2]
    assert state.current_term == 0
    assert store.load().current_term == 0


def make_vote_request(
    term=1,
    candidate_id="node-2",
    last_log_index=0,
    last_log_term=0,
):
    return RequestVote(
        term=term,
        candidate_id=candidate_id,
        last_log_index=last_log_index,
        last_log_term=last_log_term,
    )


def seed_vote_log(state, store):
    state.step_down(3)

    entries = [
        LogEntry(
            index=1,
            term=2,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
        LogEntry(
            index=2,
            term=3,
            command=Command(
                type=CommandType.NOOP,
                payload={},
            ),
        ),
    ]

    assert store.append_or_replace(0, 0, entries) is True

    state.restore(store.load())


def test_incoming_vote_stale_term(
    election_controller,
):
    controller, state, store, timers = election_controller

    state.step_down(3)

    asyncio.run(controller.arm_election())

    response = asyncio.run(
        controller.on_vote(make_vote_request(term=2))
    )

    assert response.term == 3
    assert response.vote_granted is False
    assert state.voted_for is None
    assert store.load().current_term == 3
    assert timers.election_tokens == [1]


def test_incoming_vote_higher_term(
    election_controller,
):
    controller, state, store, timers = election_controller

    state.step_down(1)
    state.record_vote("node-3")

    asyncio.run(controller.arm_election())

    response = asyncio.run(
        controller.on_vote(make_vote_request(term=2))
    )

    assert response.term == 2
    assert response.vote_granted is True

    assert state.current_term == 2
    assert state.voted_for == "node-2"
    assert state.role == NodeRole.FOLLOWER

    snapshot = store.load()

    assert snapshot.current_term == 2
    assert snapshot.voted_for == "node-2"
    assert timers.election_tokens == [1, 2]


@pytest.mark.parametrize(
    ("last_log_term", "last_log_index", "expected"),
    [
        (3, 2, True),
        (3, 3, True),
        (4, 1, True),
        (2, 10, False),
        (3, 1, False),
    ],
)
def test_incoming_vote_log_freshness(
    election_controller,
    last_log_term,
    last_log_index,
    expected,
):
    controller, state, store, timers = election_controller

    seed_vote_log(state, store)

    asyncio.run(controller.arm_election())

    request = make_vote_request(
        term=5,
        last_log_index=last_log_index,
        last_log_term=last_log_term,
    )

    response = asyncio.run(controller.on_vote(request))

    assert response.term == 5
    assert response.vote_granted is expected

    assert state.current_term == 5
    assert store.load().current_term == 5

    if expected:
        assert store.load().voted_for == "node-2"
        assert timers.election_tokens == [1, 2]
    else:
        assert store.load().voted_for is None
        assert timers.election_tokens == [1]


def test_incoming_vote_repeated_and_conflicting_candidates(
    election_controller,
):
    controller, state, store, timers = election_controller

    async def execute_votes():
        first = await controller.on_vote(
            make_vote_request(candidate_id="node-2")
        )

        repeated = await controller.on_vote(
            make_vote_request(candidate_id="node-2")
        )

        conflicting = await controller.on_vote(
            make_vote_request(candidate_id="node-3")
        )

        return first, repeated, conflicting

    first, repeated, conflicting = asyncio.run(
        execute_votes()
    )

    assert first.vote_granted is True
    assert repeated.vote_granted is True
    assert conflicting.vote_granted is False

    assert state.voted_for == "node-2"
    assert store.load().voted_for == "node-2"
    assert timers.election_tokens == [1, 2]


@pytest.mark.parametrize(
    "candidate_id",
    [
        "unknown-node",
        "node-1",
    ],
)
def test_incoming_vote_invalid_candidate(
    election_controller,
    candidate_id,
):
    controller, state, store, timers = election_controller

    request = make_vote_request(
        term=10,
        candidate_id=candidate_id,
    )

    response = asyncio.run(controller.on_vote(request))

    assert response.vote_granted is False
    assert response.term == 0

    assert state.current_term == 0
    assert state.voted_for is None
    assert store.load().current_term == 0
    assert timers.election_tokens == []


@pytest.mark.parametrize("request_term", [1, 2])
def test_incoming_vote_persistence_failure(
    election_controller,
    monkeypatch,
    request_term,
):
    controller, state, store, timers = election_controller

    state.step_down(1)

    asyncio.run(controller.arm_election())

    def fail_persistence(term, voted_for):
        raise StorageError("Simulated vote persistence failure")

    monkeypatch.setattr(
        store,
        "persist_term_vote",
        fail_persistence,
    )

    with pytest.raises(StorageError):
        asyncio.run(
            controller.on_vote(
                make_vote_request(term=request_term)
            )
        )

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.current_term == 1
    assert state.voted_for is None

    assert store.load().current_term == 1
    assert store.load().voted_for is None

    assert timers.election_tokens == [1]
    assert timers.election_cancellations == 1
    assert controller._election_token is None


def test_incoming_vote_higher_term_steps_down_leader(
    election_controller,
):
    controller, state, store, timers = election_controller

    seed_vote_log(state, store)

    state.start_election()
    state.role = NodeRole.LEADER
    state.leader_id = state.node_id

    request = make_vote_request(term=5)

    response = asyncio.run(controller.on_vote(request))

    assert response.term == 5
    assert response.vote_granted is False

    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.current_term == 5
    assert state.voted_for is None

    assert store.load().current_term == 5
    assert timers.heartbeat_cancellations == 1
    assert timers.election_tokens == [1]


def test_incoming_vote_unavailable_node(
    election_controller,
):
    controller, state, store, timers = election_controller

    state.available = False

    with pytest.raises(
        RuntimeError,
        match="Raft state is unavailable",
    ):
        asyncio.run(
            controller.on_vote(make_vote_request())
        )

    assert store.load().current_term == 0
    assert timers.election_tokens == []


@pytest.mark.parametrize(
    "changes",
    [
        {"term": True},
        {"term": 2**63},
        {"last_log_term": 2},
        {"last_log_index": 1},
        {"candidate_id": "   "},
    ],
)
def test_incoming_vote_invalid_metadata(
    election_controller,
    changes,
):
    controller, state, store, timers = election_controller

    fields = make_vote_request().model_dump()
    fields.update(changes)

    request = RequestVote.model_construct(**fields)

    with pytest.raises(ValueError):
        asyncio.run(controller.on_vote(request))

    assert state.current_term == 0
    assert state.voted_for is None
    assert store.load().current_term == 0
    assert timers.election_tokens == []


def test_incoming_vote_rejects_zero_term(
    election_controller,
):
    controller, state, store, timers = election_controller

    response = asyncio.run(
        controller.on_vote(make_vote_request(term=0))
    )

    assert response.term == 0
    assert response.vote_granted is False
    assert state.voted_for is None
    assert store.load().voted_for is None
    assert timers.election_tokens == []

class RecordingVoteTransport:
    """Record election RPCs and provide controlled responses."""

    def __init__(self, responses=None, before_send=None):
        self.calls = []
        self.responses = responses or {}
        self.before_send = before_send

    async def call(self, peer_id, rpc, payload):
        self.calls.append((peer_id, rpc, payload))

        if self.before_send is not None:
            self.before_send()

        response = self.responses.get(
            peer_id,
            VoteResponse(
                term=payload.term,
                vote_granted=False,
            ),
        )

        if isinstance(response, Exception):
            raise response

        return RpcEnvelope[VoteResponse](
            message_id=f"response-{peer_id}",
            sender_id=peer_id,
            lamport=0,
            correlation_id="test-request",
            payload=response,
        )


def test_outgoing_election_valid_timeout(
    election_controller,
):
    controller, state, store, timers = election_controller

    def verify_durable_state():
        snapshot = store.load()

        assert snapshot.current_term == 1
        assert snapshot.voted_for == "node-1"
        assert state.role == NodeRole.CANDIDATE
        assert not controller._lock.locked()

    transport = RecordingVoteTransport(
        before_send=verify_durable_state,
    )

    controller._transport = transport

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.current_term == 1
    assert state.voted_for == "node-1"
    assert state.role == NodeRole.CANDIDATE

    assert timers.election_tokens == [1, 2]
    assert len(transport.calls) == 2

    assert {
        peer_id
        for peer_id, _, _ in transport.calls
    } == {"node-2", "node-3"}

    for _, rpc, request in transport.calls:
        assert rpc == "vote"
        assert request.term == 1
        assert request.candidate_id == "node-1"
        assert request.last_log_index == 0
        assert request.last_log_term == 0


@pytest.mark.parametrize(
    "invalid_token",
    [0, True, None, 2],
)
def test_outgoing_election_invalid_timeout_token(
    election_controller,
    invalid_token,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    async def execute():
        await controller.arm_election()
        await controller.on_timeout(invalid_token)

    asyncio.run(execute())

    assert state.current_term == 0
    assert state.role == NodeRole.FOLLOWER
    assert store.load().current_term == 0

    assert transport.calls == []
    assert timers.election_tokens == [1]


def test_outgoing_election_leader_ignores_timeout(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    async def execute():
        token = await controller.arm_election()

        state.start_election()
        state.role = NodeRole.LEADER
        state.leader_id = state.node_id

        await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.current_term == 1
    assert state.role == NodeRole.LEADER
    assert state.leader_id == "node-1"
    assert store.load().current_term == 1
    assert transport.calls == []
    assert timers.election_tokens == [1]


def test_outgoing_election_unavailable_node(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    async def execute():
        token = await controller.arm_election()

        state.available = False

        await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.current_term == 0
    assert store.load().current_term == 0
    assert transport.calls == []
    assert timers.election_tokens == [1]


def test_outgoing_election_unreachable_peer(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport(
        responses={
            "node-2": TransportConnectionError(
                "Simulated unreachable peer"
            ),
        },
    )

    controller._transport = transport

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert len(transport.calls) == 2
    assert controller.quorum_size == 2

    assert state.role == NodeRole.CANDIDATE
    assert state.current_term == 1
    assert store.load().voted_for == "node-1"
    assert timers.election_tokens == [1, 2]


def test_outgoing_election_higher_term_response(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=5,
                vote_granted=False,
            ),
        },
    )

    controller._transport = transport

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.current_term == 5
    assert state.role == NodeRole.FOLLOWER
    assert state.voted_for is None
    assert state.leader_id is None

    snapshot = store.load()

    assert snapshot.current_term == 5
    assert snapshot.voted_for is None

    assert timers.election_tokens == [1, 2, 3]


def test_outgoing_election_concurrent_network_calls(
    election_controller,
):
    controller, state, store, timers = election_controller

    async def execute():
        both_started = asyncio.Event()
        started_peers = set()

        class ConcurrentTransport:

            async def call(self, peer_id, rpc, payload):
                assert not controller._lock.locked()

                started_peers.add(peer_id)

                if len(started_peers) == 2:
                    both_started.set()

                await both_started.wait()

                return RpcEnvelope[VoteResponse](
                    message_id=f"response-{peer_id}",
                    sender_id=peer_id,
                    lamport=0,
                    correlation_id="test-request",
                    payload=VoteResponse(
                        term=payload.term,
                        vote_granted=False,
                    ),
                )

        controller._transport = ConcurrentTransport()

        token = await controller.arm_election()

        await asyncio.wait_for(
            controller.on_timeout(token),
            timeout=2,
        )

        assert started_peers == {"node-2", "node-3"}

    asyncio.run(execute())

    assert state.role == NodeRole.CANDIDATE
    assert state.current_term == 1
    assert store.load().current_term == 1
    assert timers.election_tokens == [1, 2]


def test_outgoing_election_self_vote_failure(
    election_controller,
    monkeypatch,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    def fail_persistence(term, voted_for):
        raise StorageError("Simulated self-vote failure")

    monkeypatch.setattr(
        store,
        "persist_term_vote",
        fail_persistence,
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(StorageError):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.current_term == 0
    assert state.voted_for is None

    assert store.load().current_term == 0
    assert store.load().voted_for is None

    assert transport.calls == []
    assert timers.election_tokens == [1]
    assert timers.election_cancellations == 1
    assert controller._election_token is None


def make_vote_response_envelope(
    peer_id,
    term,
    granted=True,
):
    return RpcEnvelope[VoteResponse](
        message_id=f"response-{peer_id}",
        sender_id=peer_id,
        lamport=0,
        correlation_id="test-request",
        payload=VoteResponse(
            term=term,
            vote_granted=granted,
        ),
    )


def build_majority_controller(
    election_state,
    tmp_path,
    member_count,
):
    state, store = election_state

    timers = FakeElectionTimers()

    controller = ElectionController(
        config=make_election_config(
            tmp_path,
            member_count,
        ),
        state=state,
        storage=store,
        transport=FakeElectionTransport(),
        timers=timers,
    )

    return controller, state, store, timers


@pytest.mark.parametrize(
    ("member_count", "granting_peers", "quorum"),
    [
        (3, {"node-2"}, 2),
        (5, {"node-2", "node-3"}, 3),
    ],
)
def test_majority_distinct_votes(
    election_state,
    tmp_path,
    member_count,
    granting_peers,
    quorum,
):
    controller, state, _, _ = build_majority_controller(
        election_state,
        tmp_path,
        member_count,
    )

    captured = []

    def capture_campaign():
        if not captured:
            captured.append(controller._campaign)

    transport = RecordingVoteTransport(
        responses={
            peer: VoteResponse(
                term=1,
                vote_granted=True,
            )
            for peer in granting_peers
        },
        before_send=capture_campaign,
    )

    controller._transport = transport

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    campaign = captured[0]

    assert campaign.term == 1
    assert campaign.votes == {"node-1"} | granting_peers
    assert controller.quorum_size == quorum
    assert campaign.has_quorum(quorum) is True
    assert state.current_term == 1


def test_majority_insufficient_votes(
    election_state,
    tmp_path,
):
    controller, state, _, _ = build_majority_controller(
        election_state,
        tmp_path,
        5,
    )

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
        },
    )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    campaign = controller._campaign

    assert campaign.votes == {"node-1", "node-2"}
    assert campaign.has_quorum(3) is False
    assert state.role == NodeRole.CANDIDATE


def test_majority_duplicate_vote_counted_once(
    election_state,
    tmp_path,
):
    controller, state, _, _ = build_majority_controller(
        election_state,
        tmp_path,
        5,
    )

    controller._transport = RecordingVoteTransport()

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

        campaign = controller._campaign

        response = make_vote_response_envelope(
            "node-2",
            term=1,
        )

        await controller._process_vote_response(
            "node-2",
            campaign,
            response,
        )

        await controller._process_vote_response(
            "node-2",
            campaign,
            response,
        )

        assert campaign.votes == {"node-1", "node-2"}
        assert campaign.has_quorum(3) is False

    asyncio.run(execute())

    assert state.role == NodeRole.CANDIDATE


def test_majority_lower_term_vote_ignored(
    election_controller,
):
    controller, state, _, _ = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=0,
                vote_granted=True,
            ),
        },
    )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert controller._campaign.votes == {"node-1"}
    assert state.current_term == 1
    assert state.role == NodeRole.CANDIDATE


@pytest.mark.parametrize("response_term", [1, 7])
def test_majority_delayed_previous_campaign_response(
    election_controller,
    response_term,
):
    controller, state, store, _ = election_controller

    async def execute():
        old_started = asyncio.Event()
        release_old = asyncio.Event()
        started = set()

        class DelayedTransport:

            async def call(self, peer_id, rpc, payload):
                if payload.term == 1:
                    started.add(peer_id)

                    if len(started) == 2:
                        old_started.set()

                    await release_old.wait()

                    return make_vote_response_envelope(
                        peer_id,
                        term=response_term,
                    )

                return make_vote_response_envelope(
                    peer_id,
                    term=payload.term,
                    granted=False,
                )

        controller._transport = DelayedTransport()

        first_token = await controller.arm_election()

        old_task = asyncio.create_task(
            controller.on_timeout(first_token)
        )

        try:
            await asyncio.wait_for(
                old_started.wait(),
                timeout=2,
            )

            old_campaign = controller._campaign

            await controller.on_timeout(
                controller._election_token
            )

            new_campaign = controller._campaign

            assert old_campaign.term == 1
            assert new_campaign.term == 2
            assert new_campaign.votes == {"node-1"}

        finally:
            release_old.set()

            await asyncio.wait_for(
                old_task,
                timeout=2,
            )

        assert old_campaign.votes == {"node-1"}
        assert new_campaign.votes == {"node-1"}

        if response_term == 1:
            assert state.current_term == 2
            assert state.role == NodeRole.CANDIDATE
            assert controller._campaign is new_campaign
            assert store.load().current_term == 2

        else:
            assert state.current_term == 7
            assert state.role == NodeRole.FOLLOWER
            assert state.voted_for is None
            assert controller._campaign is None
            assert store.load().current_term == 7

    asyncio.run(execute())


def test_majority_same_term_timer_reset_invalidates_campaign(
    election_controller,
):
    controller, state, _, _ = election_controller

    controller._transport = RecordingVoteTransport()

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

        old_campaign = controller._campaign

        new_token = await controller.arm_election()

        assert new_token != old_campaign.token
        assert controller._campaign is None

        response = make_vote_response_envelope(
            "node-2",
            term=1,
        )

        await controller._process_vote_response(
            "node-2",
            old_campaign,
            response,
        )

        assert old_campaign.votes == {"node-1"}

    asyncio.run(execute())

    assert state.current_term == 1
    assert state.role == NodeRole.CANDIDATE


def test_majority_mismatched_response_sender(
    election_controller,
):
    controller, state, _, _ = election_controller

    controller._transport = RecordingVoteTransport()

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

        campaign = controller._campaign

        response = make_vote_response_envelope(
            "node-3",
            term=10,
        )

        await controller._process_vote_response(
            "node-2",
            campaign,
            response,
        )

        assert campaign.votes == {"node-1"}

    asyncio.run(execute())

    assert state.current_term == 1
    assert state.role == NodeRole.CANDIDATE


@pytest.mark.parametrize("existing_log", [False, True])
def test_leader_promotion_durable_noop(
    election_controller,
    existing_log,
):
    controller, state, store, timers = election_controller

    if existing_log:
        seed_vote_log(state, store)

    before = store.load()
    election_term = before.current_term + 1

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=election_term,
                vote_granted=True,
            ),
        },
    )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    after = store.load()

    assert state.available is True
    assert state.role == NodeRole.LEADER
    assert state.leader_id == "node-1"
    assert state.current_term == election_term

    assert after.last_log_index == before.last_log_index + 1
    assert after.last_log_term == election_term

    assert state.last_log_index == after.last_log_index
    assert state.last_log_term == after.last_log_term

    assert after.commit_index == before.commit_index
    assert after.last_applied == before.last_applied

    row = store._db.execute(
        """
        SELECT log_index, term, command_json
        FROM raft_log
        WHERE log_index = ?
        """,
        (after.last_log_index,),
    ).fetchone()

    assert row is not None
    assert row[0] == after.last_log_index
    assert row[1] == election_term

    command = Command.model_validate_json(row[2])

    assert command.type == CommandType.NOOP
    assert command.payload == {}

    info = controller.leader_start

    assert info is not None
    assert info.term == election_term
    assert info.previous_log_index == before.last_log_index
    assert info.previous_log_term == before.last_log_term
    assert info.noop_index == after.last_log_index

    assert timers.election_cancellations == 1
    assert timers.heartbeat_tokens == [1]
    assert controller.heartbeat_token == 1
    assert controller._campaign is None
    assert controller._election_token is None


def test_leader_promotion_occurs_only_once(
    election_state,
    tmp_path,
):
    controller, state, store, timers = (
        build_majority_controller(
            election_state,
            tmp_path,
            5,
        )
    )

    controller._transport = RecordingVoteTransport(
        responses={
            f"node-{number}": VoteResponse(
                term=1,
                vote_granted=True,
            )
            for number in range(2, 6)
        },
    )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.role == NodeRole.LEADER
    assert store.load().last_log_index == 1

    assert timers.election_cancellations == 1
    assert timers.heartbeat_tokens == [1]


@pytest.mark.parametrize(
    "failure_mode",
    ["exception", "rejected"],
)
def test_leader_promotion_noop_failure(
    election_controller,
    monkeypatch,
    failure_mode,
):
    controller, state, store, timers = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
        },
    )

    def fail_append(prev_index, prev_term, entries):
        assert state.role == NodeRole.CANDIDATE

        if failure_mode == "exception":
            raise StorageError("Simulated append failure")

        return False

    monkeypatch.setattr(
        store,
        "append_or_replace",
        fail_append,
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(StorageError):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert store.load().last_log_index == 0
    assert store.load().current_term == 1
    assert store.load().voted_for == "node-1"

    assert controller.leader_start is None
    assert controller.heartbeat_token is None
    assert controller._campaign is None
    assert timers.heartbeat_tokens == []


def test_leader_promotion_durable_append_reload_failure(
    election_controller,
    monkeypatch,
):
    controller, state, store, timers = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
        },
    )

    original_load = store.load
    original_append = store.append_or_replace

    appended = False

    def append_then_fail_reload(prev_index, prev_term, entries):
        nonlocal appended

        result = original_append(
            prev_index,
            prev_term,
            entries,
        )

        appended = result

        return result

    def fail_reload():
        if appended:
            raise StorageError("Simulated reload failure")

        return original_load()

    monkeypatch.setattr(
        store,
        "append_or_replace",
        append_then_fail_reload,
    )

    monkeypatch.setattr(
        store,
        "load",
        fail_reload,
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(StorageError):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.role == NodeRole.FOLLOWER
    assert state.available is False
    assert state.leader_id is None

    snapshot = original_load()

    assert snapshot.last_log_index == 1
    assert snapshot.commit_index == 0
    assert snapshot.last_applied == 0

    assert controller.leader_start is None
    assert timers.heartbeat_tokens == []


@pytest.mark.parametrize(
    "timer_operation",
    ["cancel_election", "schedule_heartbeat"],
)
def test_leader_promotion_timer_failure(
    election_controller,
    monkeypatch,
    timer_operation,
):
    controller, state, store, timers = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
        },
    )

    def fail_timer(*args):
        raise RuntimeError("Simulated timer failure")

    monkeypatch.setattr(
        timers,
        timer_operation,
        fail_timer,
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(
            RuntimeError,
            match="Simulated timer failure",
        ):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert store.load().last_log_index == 1
    assert store.load().commit_index == 0

    assert controller.leader_start is None
    assert controller.heartbeat_token is None
    assert controller._campaign is None


def test_leader_promotion_higher_term_response_steps_down(
    election_controller,
):
    controller, state, store, timers = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
            "node-3": VoteResponse(
                term=5,
                vote_granted=False,
            ),
        },
    )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

    asyncio.run(execute())

    assert timers.heartbeat_tokens == [1]
    assert timers.heartbeat_cancellations == 1

    assert state.current_term == 5
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None
    assert state.voted_for is None

    assert controller.leader_start is None
    assert controller.heartbeat_token is None

    snapshot = store.load()

    assert snapshot.current_term == 5
    assert snapshot.last_log_index == 1
    assert snapshot.last_log_term == 1
    assert snapshot.commit_index == 0


def test_leader_promotion_rejects_stale_log_cache(
    election_controller,
):
    controller, state, store, timers = election_controller

    state.step_down(3)

    entry = LogEntry(
        index=1,
        term=3,
        command=Command(
            type=CommandType.NOOP,
            payload={},
        ),
    )

    assert store.append_or_replace(0, 0, [entry]) is True

    # Intentionally leave the cached log position stale.
    assert state.last_log_index == 0
    assert store.load().last_log_index == 1

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=4,
                vote_granted=True,
            ),
        },
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(
            StorageError,
            match="Durable state does not match election state",
        ):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert store.load().last_log_index == 1
    assert store.load().last_log_term == 3

    assert timers.heartbeat_tokens == []


# Unexpected local failures
@pytest.mark.parametrize(
    ("failing_peer", "expected_log_index"),
    [
        ("node-2", 0),
        ("node-3", 1),
    ],
)
def test_final_unexpected_local_rpc_failure(
    election_controller,
    failing_peer,
    expected_log_index,
):
    controller, state, store, timers = election_controller

    responses = {
        "node-2": VoteResponse(
            term=1,
            vote_granted=True,
        ),
        "node-3": VoteResponse(
            term=1,
            vote_granted=True,
        ),
    }

    responses[failing_peer] = StorageError(
        "Simulated local RPC hook failure"
    )

    controller._transport = RecordingVoteTransport(
        responses=responses,
    )

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(StorageError):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert controller.leader_start is None
    assert controller.heartbeat_token is None
    assert controller._campaign is None

    snapshot = store.load()

    assert snapshot.last_log_index == expected_log_index
    assert snapshot.commit_index == 0
    assert snapshot.last_applied == 0


def test_final_vote_survives_restart(tmp_path):
    config = make_election_config(tmp_path)

    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        state = RaftState(config.node_id, store)

        state.restore(store.load())
        state.step_down(4)

        assert state.record_vote("node-2") is True

    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        state = RaftState(config.node_id, store)

        state.restore(store.load())

        controller = ElectionController(
            config=config,
            state=state,
            storage=store,
            transport=FakeElectionTransport(),
            timers=FakeElectionTimers(),
        )

        assert state.current_term == 4
        assert state.voted_for == "node-2"
        assert state.role == NodeRole.FOLLOWER

        async def execute():
            conflicting = await controller.on_vote(
                make_vote_request(
                    term=4,
                    candidate_id="node-3",
                )
            )

            repeated = await controller.on_vote(
                make_vote_request(
                    term=4,
                    candidate_id="node-2",
                )
            )

            higher = await controller.on_vote(
                make_vote_request(
                    term=5,
                    candidate_id="node-3",
                )
            )

            return conflicting, repeated, higher

        conflicting, repeated, higher = asyncio.run(
            execute()
        )

        assert conflicting.vote_granted is False
        assert repeated.vote_granted is True
        assert higher.vote_granted is True

        assert store.load().current_term == 5
        assert store.load().voted_for == "node-3"


def test_final_leader_restart_restores_follower(tmp_path):
    config = make_election_config(tmp_path)

    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        state = RaftState(config.node_id, store)

        state.restore(store.load())

        controller = ElectionController(
            config=config,
            state=state,
            storage=store,
            transport=RecordingVoteTransport(
                responses={
                    "node-2": VoteResponse(
                        term=1,
                        vote_granted=True,
                    ),
                },
            ),
            timers=FakeElectionTimers(),
        )

        async def elect():
            token = await controller.arm_election()
            await controller.on_timeout(token)

        asyncio.run(elect())

        assert state.role == NodeRole.LEADER
        assert store.load().last_log_index == 1
        assert store.load().commit_index == 0

    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db)

        store = SQLiteStore(db)
        state = RaftState(config.node_id, store)

        state.restore(store.load())

        controller = ElectionController(
            config=config,
            state=state,
            storage=store,
            transport=RecordingVoteTransport(),
            timers=FakeElectionTimers(),
        )

        assert state.available is True
        assert state.role == NodeRole.FOLLOWER
        assert state.leader_id is None
        assert state.current_term == 1
        assert state.voted_for == "node-1"

        assert state.last_log_index == 1
        assert state.last_log_term == 1
        assert state.commit_index == 0
        assert state.last_applied == 0

        assert controller.leader_start is None
        assert controller.heartbeat_token is None

        async def elect_again():
            token = await controller.arm_election()
            await controller.on_timeout(token)

        asyncio.run(elect_again())

        assert state.current_term == 2
        assert state.role == NodeRole.CANDIDATE
        assert store.load().current_term == 2
        assert store.load().last_log_index == 1


# Restart recovery



# Term overflow
def test_final_election_term_overflow(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    maximum_term = 2**63 - 1

    state.step_down(maximum_term)

    async def execute():
        token = await controller.arm_election()

        with pytest.raises(
            OverflowError,
            match="Raft term overflow",
        ):
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.current_term == maximum_term
    assert state.voted_for is None
    assert state.role == NodeRole.FOLLOWER

    assert store.load().current_term == maximum_term
    assert store.load().voted_for is None

    assert controller._campaign is None
    assert transport.calls == []
    assert timers.heartbeat_tokens == []


# Concurrent requests
def test_final_concurrent_vote_requests(
    election_controller,
):
    controller, state, store, timers = election_controller

    candidates = ["node-2", "node-3"]

    async def execute():
        return await asyncio.gather(
            *(
                controller.on_vote(
                    make_vote_request(
                        term=1,
                        candidate_id=candidate,
                    )
                )
                for candidate in candidates
            )
        )

    responses = asyncio.run(execute())

    granted_candidates = [
        candidate
        for candidate, response in zip(
            candidates,
            responses,
        )
        if response.vote_granted
    ]

    assert len(granted_candidates) == 1
    assert state.voted_for == granted_candidates[0]
    assert store.load().voted_for == granted_candidates[0]
    assert timers.election_tokens == [1]


def test_final_duplicate_concurrent_timeout(
    election_controller,
):
    controller, state, store, timers = election_controller

    transport = RecordingVoteTransport()
    controller._transport = transport

    async def execute():
        token = await controller.arm_election()

        await asyncio.gather(
            controller.on_timeout(token),
            controller.on_timeout(token),
        )

    asyncio.run(execute())

    assert state.current_term == 1
    assert state.role == NodeRole.CANDIDATE
    assert store.load().current_term == 1

    assert len(transport.calls) == 2
    assert timers.election_tokens == [1, 2]


# Cluster test helper
async def run_election_cluster(
    tmp_path,
    member_count,
    network_groups,
    scenario,
):
    members = {
        f"node-{number}": f"http://localhost:{8000 + number}"
        for number in range(1, member_count + 1)
    }

    controllers = {}
    states = {}
    stores = {}
    timers = {}
    message_numbers = {}

    def make_stamp(node_id):
        def stamp(payload):
            message_numbers[node_id] += 1

            return RpcEnvelope[type(payload)](
                message_id=(
                    f"{node_id}-{message_numbers[node_id]}"
                ),
                sender_id=node_id,
                lamport=0,
                payload=payload,
            )

        return stamp

    async def handle_rpc(request):
        envelope = RpcEnvelope[RequestVote].model_validate_json(
            request.content,
            strict=True,
            extra="forbid",
        )

        sender = envelope.sender_id
        target = f"node-{request.url.port - 8000}"

        assert request.url.path == "/internal/v1/vote"
        assert sender == envelope.payload.candidate_id

        connected = any(
            sender in group and target in group
            for group in network_groups
        )

        if not connected:
            raise httpx.ConnectError(
                "Simulated network partition",
                request=request,
            )

        response = await controllers[target].on_vote(
            envelope.payload
        )

        response_envelope = RpcEnvelope[VoteResponse](
            message_id=(
                f"{target}-response-{envelope.message_id}"
            ),
            sender_id=target,
            lamport=0,
            correlation_id=envelope.message_id,
            payload=response,
        )

        return httpx.Response(
            200,
            json=response_envelope.model_dump(mode="json"),
        )

    with ExitStack() as resources:
        mock_network = httpx.MockTransport(handle_rpc)

        async with httpx.AsyncClient(
            transport=mock_network,
        ) as client:

            for node_id in members:
                config = NodeConfig(
                    node_id=node_id,
                    cluster_members=members,
                    db_path=tmp_path / f"{node_id}.db",
                    rpc_timeout_ms=300,
                )

                db = resources.enter_context(
                    closing(sqlite3.connect(config.db_path))
                )

                initialize(db)

                store = SQLiteStore(db)
                state = RaftState(node_id, store)

                state.restore(store.load())

                node_timers = FakeElectionTimers()

                message_numbers[node_id] = 0

                transport = PeerTransport(
                    config=config,
                    client=client,
                    stamp=make_stamp(node_id),
                    observe=lambda envelope: None,
                )

                controller = ElectionController(
                    config=config,
                    state=state,
                    storage=store,
                    transport=transport,
                    timers=node_timers,
                )

                controllers[node_id] = controller
                states[node_id] = state
                stores[node_id] = store
                timers[node_id] = node_timers

            await scenario(
                controllers,
                states,
                stores,
                timers,
            )


# Three-node election test
def test_final_cluster_three_node_election(tmp_path):
    groups = [
        {"node-1", "node-2", "node-3"},
    ]

    async def scenario(controllers, states, stores, timers):
        controller = controllers["node-1"]

        token = await controller.arm_election()
        await controller.on_timeout(token)

        leaders = [
            node_id
            for node_id, state in states.items()
            if state.role == NodeRole.LEADER
        ]

        assert leaders == ["node-1"]

        for node_id in states:
            snapshot = stores[node_id].load()

            assert snapshot.current_term == 1
            assert snapshot.voted_for == "node-1"

        assert stores["node-1"].load().last_log_index == 1
        assert stores["node-1"].load().commit_index == 0

        for node_id in ("node-2", "node-3"):
            assert states[node_id].role == NodeRole.FOLLOWER
            assert stores[node_id].load().last_log_index == 0

        assert timers["node-1"].heartbeat_tokens == [1]

    asyncio.run(
        run_election_cluster(
            tmp_path,
            3,
            groups,
            scenario,
        )
    )


# Split vote and subsequent election
def test_final_cluster_split_vote_recovery(tmp_path):
    groups = [
        {"node-1", "node-2"},
        {"node-3"},
    ]

    async def scenario(controllers, states, stores, timers):
        first = controllers["node-1"]
        second = controllers["node-2"]

        first_token = await first.arm_election()
        second_token = await second.arm_election()

        await asyncio.gather(
            first.on_timeout(first_token),
            second.on_timeout(second_token),
        )

        assert states["node-1"].role == NodeRole.CANDIDATE
        assert states["node-2"].role == NodeRole.CANDIDATE

        assert stores["node-1"].load().voted_for == "node-1"
        assert stores["node-2"].load().voted_for == "node-2"

        assert not any(
            state.role == NodeRole.LEADER
            for state in states.values()
        )

        # Restore network connectivity.
        groups[:] = [
            {"node-1", "node-2", "node-3"},
        ]

        # Simulate the next election timeout.
        await first.on_timeout(first._election_token)

        leaders = [
            node_id
            for node_id, state in states.items()
            if state.role == NodeRole.LEADER
        ]

        assert leaders == ["node-1"]

        for node_id in states:
            assert stores[node_id].load().current_term == 2
            assert stores[node_id].load().voted_for == "node-1"

        assert stores["node-1"].load().last_log_index == 1
        assert stores["node-1"].load().last_log_term == 2

    asyncio.run(
        run_election_cluster(
            tmp_path,
            3,
            groups,
            scenario,
        )
    )


# Five-node network partition
def test_final_cluster_five_node_partition(tmp_path):
    groups = [
        {"node-1", "node-2", "node-3"},
        {"node-4", "node-5"},
    ]

    async def scenario(controllers, states, stores, timers):
        majority = controllers["node-1"]
        minority = controllers["node-4"]

        majority_token = await majority.arm_election()
        minority_token = await minority.arm_election()

        await asyncio.gather(
            majority.on_timeout(majority_token),
            minority.on_timeout(minority_token),
        )

        leaders = [
            node_id
            for node_id, state in states.items()
            if state.role == NodeRole.LEADER
        ]

        assert leaders == ["node-1"]

        assert states["node-4"].role == NodeRole.CANDIDATE

        assert minority._campaign.votes == {
            "node-4",
            "node-5",
        }

        assert majority.quorum_size == 3
        assert minority.quorum_size == 3

        assert minority._campaign.has_quorum(3) is False

        assert stores["node-1"].load().last_log_index == 1
        assert stores["node-1"].load().commit_index == 0

        assert stores["node-4"].load().last_log_index == 0
        assert timers["node-4"].heartbeat_tokens == []

    asyncio.run(
        run_election_cluster(
            tmp_path,
            5,
            groups,
            scenario,
        )
    )


@pytest.mark.parametrize(
    "operation",
    ["incoming", "campaign", "higher_response"],
)
def test_audit_timer_reset_failure(
    election_controller,
    monkeypatch,
    operation,
):
    controller, state, store, timers = election_controller

    original_reset = timers.reset_election

    fail_token = {
        "incoming": 1,
        "campaign": 2,
        "higher_response": 3,
    }[operation]

    def fail_reset(token):
        if token == fail_token:
            raise RuntimeError(
                "Simulated protocol timer failure"
            )

        original_reset(token)

    monkeypatch.setattr(
        timers,
        "reset_election",
        fail_reset,
    )

    responses = {}

    if operation == "higher_response":
        responses["node-2"] = VoteResponse(
            term=5,
            vote_granted=False,
        )

    transport = RecordingVoteTransport(
        responses=responses,
    )

    controller._transport = transport

    async def execute():
        with pytest.raises(
            RuntimeError,
            match="Simulated protocol timer failure",
        ):
            if operation == "incoming":
                await controller.on_vote(
                    make_vote_request(term=1)
                )
            else:
                token = await controller.arm_election()
                await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER
    assert state.leader_id is None

    assert controller._campaign is None
    assert controller._election_token is None

    expected_term = (
        5 if operation == "higher_response" else 1
    )

    assert store.load().current_term == expected_term

    if operation == "incoming":
        assert store.load().voted_for == "node-2"

    elif operation == "campaign":
        assert store.load().voted_for == "node-1"
        assert transport.calls == []

    else:
        assert store.load().voted_for is None


def test_audit_step_down_heartbeat_cancel_failure(
    election_controller,
    monkeypatch,
):
    controller, state, store, timers = election_controller

    controller._transport = RecordingVoteTransport(
        responses={
            "node-2": VoteResponse(
                term=1,
                vote_granted=True,
            ),
        },
    )

    def fail_cancel():
        raise RuntimeError(
            "Simulated heartbeat cancellation failure"
        )

    async def execute():
        token = await controller.arm_election()
        await controller.on_timeout(token)

        assert state.role == NodeRole.LEADER

        monkeypatch.setattr(
            timers,
            "cancel_heartbeat",
            fail_cancel,
        )

        with pytest.raises(
            RuntimeError,
            match="Simulated heartbeat cancellation failure",
        ):
            await controller.on_vote(
                make_vote_request(term=2)
            )

    asyncio.run(execute())

    assert state.available is False
    assert state.role == NodeRole.FOLLOWER

    assert controller.leader_start is None
    assert controller.heartbeat_token is None

    assert store.load().current_term == 2
    assert store.load().voted_for is None
