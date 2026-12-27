"""Tests for persistent Lamport RPC ordering hooks."""

import asyncio
import sqlite3
import httpx
import pytest

from contextlib import closing

from src.common.schemas import (
    AppendEntries,
    AppendResponse,
    BookingRequest,
    Command,
    CommandType,
    LogEntry,
    NodeRole,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.ordering.hooks import RpcOrderingHooks, InvalidIncomingRpcError
from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.wall_clock import WallClock
from src.replication.schema import initialize
from src.replication.storage import SQLiteStore, StorageError
from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.fault_tolerance.transport import (
    InvalidResponseError,
    PeerTransport,
    TransportHTTPError,
)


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


@pytest.fixture
def hooks(clock):
    return RpcOrderingHooks(
        node_id="node1",
        clock=clock,
    )


def make_vote_request():
    return RequestVote(
        term=1,
        candidate_id="node1",
        last_log_index=0,
        last_log_term=0,
    )


# OH01 and OH02: Typed envelopes and sender identity.


@pytest.mark.parametrize(
    "payload",
    [
        RequestVote(
            term=1,
            candidate_id="node1",
            last_log_index=0,
            last_log_term=0,
        ),
        VoteResponse(
            term=1,
            vote_granted=True,
        ),
        AppendEntries(
            term=1,
            leader_id="node1",
            prev_log_index=0,
            prev_log_term=0,
            entries=[
                LogEntry(
                    index=1,
                    term=1,
                    command=Command(
                        type=CommandType.NOOP,
                        payload={},
                    ),
                ),
            ],
            leader_commit=0,
        ),
        AppendResponse(
            term=1,
            success=True,
            match_index=1,
        ),
    ],
)
def test_oh01_oh02_stamp_typed_envelope(
    hooks, clock, store, payload
):
    envelope = hooks.stamp(payload)

    assert isinstance(
        envelope,
        RpcEnvelope[type(payload)],
    )

    assert envelope.sender_id == "node1"
    assert envelope.payload == payload
    assert envelope.message_id
    assert envelope.correlation_id is None
    assert envelope.lamport == 1

    assert clock.value == 1
    assert store.load_clock() == 1


# OH03 and OH04: Monotonic timestamps and unique message IDs.


def test_oh03_oh04_successive_messages(
    hooks, clock, store
):
    envelopes = [
        hooks.stamp(make_vote_request())
        for _ in range(3)
    ]

    assert [
        envelope.lamport
        for envelope in envelopes
    ] == [1, 2, 3]

    assert len({
        envelope.message_id
        for envelope in envelopes
    }) == 3

    assert clock.value == 3
    assert store.load_clock() == 3


# OH05: Reply correlation.


@pytest.mark.parametrize(
    "payload",
    [
        VoteResponse(
            term=1,
            vote_granted=True,
        ),
        AppendResponse(
            term=1,
            success=True,
            match_index=1,
        ),
    ],
)
def test_oh05_stamp_reply(
    hooks, clock, store, payload
):
    envelope = hooks.stamp(
        payload,
        correlation_id="request-node2-1",
    )

    assert envelope.correlation_id == "request-node2-1"
    assert envelope.message_id != "request-node2-1"
    assert envelope.sender_id == "node1"
    assert envelope.payload == payload
    assert envelope.lamport == 1

    assert clock.value == 1
    assert store.load_clock() == 1


def test_custom_message_id_factory(clock, store):
    message_ids = iter(["message-1", "message-2"])

    hooks = RpcOrderingHooks(
        node_id="node1",
        clock=clock,
        message_id_factory=lambda: next(message_ids),
    )

    first = hooks.stamp(make_vote_request())
    second = hooks.stamp(make_vote_request())

    assert first.message_id == "message-1"
    assert second.message_id == "message-2"

    assert first.lamport == 1
    assert second.lamport == 2
    assert store.load_clock() == 2


# Constructor validation.


@pytest.mark.parametrize(
    "node_id",
    ["", "   ", None],
)
def test_invalid_node_identifier(
    clock, store, node_id
):
    with pytest.raises(ValueError):
        RpcOrderingHooks(
            node_id=node_id,
            clock=clock,
        )

    assert clock.value == 0
    assert store.load_clock() == 0


def test_invalid_message_id_factory(clock, store):
    with pytest.raises(ValueError):
        RpcOrderingHooks(
            node_id="node1",
            clock=clock,
            message_id_factory=123,
        )

    assert clock.value == 0
    assert store.load_clock() == 0


# Invalid outgoing inputs must not mutate the clock.


@pytest.mark.parametrize(
    "correlation_id",
    ["", "   ", 123],
)
def test_invalid_correlation_id(
    hooks, clock, store, correlation_id
):
    with pytest.raises(ValueError):
        hooks.stamp(
            make_vote_request(),
            correlation_id=correlation_id,
        )

    assert clock.value == 0
    assert store.load_clock() == 0


@pytest.mark.parametrize(
    "message_id",
    ["", "   ", None],
)
def test_invalid_generated_message_id(
    clock, store, message_id
):
    hooks = RpcOrderingHooks(
        node_id="node1",
        clock=clock,
        message_id_factory=lambda: message_id,
    )

    with pytest.raises(ValueError):
        hooks.stamp(make_vote_request())

    assert clock.value == 0
    assert store.load_clock() == 0


@pytest.mark.parametrize(
    "payload",
    [
        None,
        BookingRequest(
            request_id="req-1",
            client_id="client-1",
            event_id="event-1",
            seat_id="A01",
        ),
        make_vote_request().model_copy(
            update={"term": True},
        ),
        make_vote_request().model_copy(
            update={"candidate_id": ""},
        ),
    ],
)
def test_invalid_outgoing_payload(
    hooks, clock, store, payload
):
    with pytest.raises(ValueError):
        hooks.stamp(payload)

    assert clock.value == 0
    assert store.load_clock() == 0


def make_incoming_envelope(lamport=5):
    return RpcEnvelope[VoteResponse](
        message_id="response-node2-1",
        sender_id="node2",
        lamport=lamport,
        correlation_id="request-node1-1",
        payload=VoteResponse(
            term=1,
            vote_granted=True,
        ),
    )


# OH06 and OH07: Incoming logical timestamps.


@pytest.mark.parametrize(
    "local, remote, expected",
    [
        (10, 3, 11),
        (10, 10, 11),
        (10, 20, 21),
    ],
)
def test_oh06_oh07_observe_timestamp(
    store, local, remote, expected
):
    store.persist_clock(local)

    clock = PersistentLamportClock(store)

    hooks = RpcOrderingHooks(
        node_id="node1",
        clock=clock,
    )

    envelope = make_incoming_envelope(remote)

    assert hooks.observe(envelope) is None

    assert clock.value == expected
    assert store.load_clock() == expected

    # The received envelope must remain unchanged.
    assert envelope.lamport == remote


# OH08: Invalid incoming envelopes.


@pytest.mark.parametrize(
    "changes",
    [
        {"lamport": -1},
        {"lamport": True},
        {"lamport": "5"},
        {"lamport": 1.5},
        {"lamport": None},
        {"lamport": 2**63 - 1},
        {"lamport": 2**63},
        {"sender_id": ""},
        {"sender_id": "   "},
        {"sender_id": 123},
        {"message_id": ""},
        {"message_id": "   "},
        {"message_id": None},
        {"correlation_id": ""},
        {"correlation_id": "   "},
        {"correlation_id": 123},
        {
            "payload": VoteResponse(
                term=1,
                vote_granted=True,
            ).model_copy(
                update={"term": -1},
            ),
        },
        {
            "payload": RequestVote(
                term=1,
                candidate_id="node2",
                last_log_index=0,
                last_log_term=0,
            ),
        },
    ],
)
def test_oh08_invalid_incoming_envelope(
    hooks, clock, store, changes
):
    clock.tick()

    envelope = make_incoming_envelope().model_copy(
        update=changes,
    )

    with pytest.raises(ValueError):
        hooks.observe(envelope)

    assert clock.value == 1
    assert store.load_clock() == 1


@pytest.mark.parametrize(
    "envelope",
    [
        None,
        {"lamport": 5},
        RpcEnvelope(
            message_id="message-1",
            sender_id="node2",
            lamport=5,
            payload=VoteResponse(
                term=1,
                vote_granted=True,
            ),
        ),
    ],
)
def test_oh08_invalid_envelope_type(
    hooks, clock, store, envelope
):
    with pytest.raises(ValueError):
        hooks.observe(envelope)

    assert clock.value == 0
    assert store.load_clock() == 0


def test_oh08_missing_timestamp(
    hooks, clock, store
):
    envelope = RpcEnvelope[VoteResponse].model_construct(
        message_id="response-1",
        sender_id="node2",
        payload=VoteResponse(
            term=1,
            vote_granted=True,
        ),
    )

    with pytest.raises(ValueError):
        hooks.observe(envelope)

    assert clock.value == 0
    assert store.load_clock() == 0


# OH09: Complete causal request-response exchange.


def test_oh09_causal_request_response(
    tmp_path, hooks, clock, store
):
    peer_db = sqlite3.connect(tmp_path / "node2.db")

    try:
        initialize(peer_db)

        peer_store = SQLiteStore(peer_db)
        peer_clock = PersistentLamportClock(peer_store)

        peer_hooks = RpcOrderingHooks(
            node_id="node2",
            clock=peer_clock,
        )

        # Node A sends a request.
        request = hooks.stamp(make_vote_request())

        assert request.lamport == 1
        assert store.load_clock() == 1

        # Node B receives the request.
        peer_hooks.observe(request)

        peer_receive_timestamp = peer_clock.value

        assert peer_receive_timestamp == 2
        assert peer_store.load_clock() == 2

        # Node B sends a correlated response.
        response = peer_hooks.stamp(
            VoteResponse(
                term=1,
                vote_granted=True,
            ),
            correlation_id=request.message_id,
        )

        assert response.sender_id == "node2"
        assert response.correlation_id == request.message_id
        assert response.message_id != request.message_id
        assert response.lamport == 3
        assert peer_store.load_clock() == 3

        # Node A receives the response.
        hooks.observe(response)

        assert clock.value == 4
        assert store.load_clock() == 4

        # Verify the complete causal ordering.
        assert (
            request.lamport
            < peer_receive_timestamp
            < response.lamport
            < clock.value
        )

    finally:
        peer_db.close()


# OH10: Outgoing timestamp persistence failure.


@pytest.mark.parametrize(
    "commit_before_error",
    [False, True],
)
def test_oh10_send_persistence_failure(
    hooks, clock, store, monkeypatch, commit_before_error
):
    original_persist = store.persist_clock

    def fail_persistence(value):
        if commit_before_error:
            original_persist(value)

        raise StorageError("Simulated send persistence failure")

    monkeypatch.setattr(
        store,
        "persist_clock",
        fail_persistence,
    )

    # A failed persistence operation must not return an envelope.
    with pytest.raises(
        StorageError,
        match="Simulated send persistence failure",
    ):
        hooks.stamp(make_vote_request())

    expected = 1 if commit_before_error else 0

    assert store.load_clock() == expected

    monkeypatch.setattr(
        store,
        "persist_clock",
        original_persist,
    )

    # Restoring storage access must not silently recover the clock.
    with pytest.raises(StorageError):
        _ = clock.value

    with pytest.raises(StorageError):
        hooks.stamp(make_vote_request())

    with pytest.raises(StorageError):
        hooks.observe(make_incoming_envelope())

    assert store.load_clock() == expected

    # Explicit recovery must restore the actual durable value.
    recovered_clock = PersistentLamportClock(store)

    recovered_hooks = RpcOrderingHooks(
        node_id="node1",
        clock=recovered_clock,
    )

    assert recovered_clock.value == expected

    envelope = recovered_hooks.stamp(make_vote_request())

    assert envelope.lamport == expected + 1
    assert store.load_clock() == expected + 1


# OH11: Incoming timestamp persistence failure.


@pytest.mark.parametrize(
    "commit_before_error",
    [False, True],
)
def test_oh11_receive_persistence_failure(
    hooks, clock, store, monkeypatch, commit_before_error
):
    clock.tick()

    original_persist = store.persist_clock

    def fail_persistence(value):
        if commit_before_error:
            original_persist(value)

        raise StorageError("Simulated receive persistence failure")

    monkeypatch.setattr(
        store,
        "persist_clock",
        fail_persistence,
    )

    envelope = make_incoming_envelope(lamport=10)

    with pytest.raises(
        StorageError,
        match="Simulated receive persistence failure",
    ):
        hooks.observe(envelope)

    expected = 11 if commit_before_error else 1

    assert store.load_clock() == expected
    assert envelope.lamport == 10

    monkeypatch.setattr(
        store,
        "persist_clock",
        original_persist,
    )

    # The failed clock must remain unavailable.
    with pytest.raises(StorageError):
        _ = clock.value

    with pytest.raises(StorageError):
        hooks.observe(envelope)

    with pytest.raises(StorageError):
        hooks.stamp(make_vote_request())

    assert store.load_clock() == expected

    # Recovery must use the actual persisted timestamp.
    recovered_clock = PersistentLamportClock(store)

    recovered_hooks = RpcOrderingHooks(
        node_id="node1",
        clock=recovered_clock,
    )

    assert recovered_clock.value == expected

    recovered_envelope = recovered_hooks.stamp(
        make_vote_request()
    )

    assert recovered_envelope.lamport == expected + 1
    assert store.load_clock() == expected + 1


# OH12: Durable logical-clock continuity across restart.


def test_oh12_restart_continuity(tmp_path):
    database_path = tmp_path / "restart-node.db"

    with closing(sqlite3.connect(database_path)) as first_db:
        initialize(first_db)

        first_store = SQLiteStore(first_db)
        first_clock = PersistentLamportClock(first_store)

        first_hooks = RpcOrderingHooks(
            node_id="node1",
            clock=first_clock,
        )

        first_request = first_hooks.stamp(
            make_vote_request()
        )

        assert first_request.lamport == 1

        first_hooks.observe(
            make_incoming_envelope(lamport=10)
        )

        assert first_clock.value == 11
        assert first_store.load_clock() == 11

    # Reopen the same database with new runtime objects.
    with closing(sqlite3.connect(database_path)) as second_db:
        initialize(second_db)

        second_store = SQLiteStore(second_db)
        second_clock = PersistentLamportClock(second_store)

        second_hooks = RpcOrderingHooks(
            node_id="node1",
            clock=second_clock,
        )

        assert second_clock.value == 11

        second_request = second_hooks.stamp(
            make_vote_request()
        )

        assert second_request.sender_id == "node1"
        assert second_request.lamport == 12

        assert (
            second_request.message_id
            != first_request.message_id
        )

        second_hooks.observe(
            make_incoming_envelope(lamport=4)
        )

        assert second_clock.value == 13
        assert second_store.load_clock() == 13


# OH13: RPC hooks do not depend on the application wall clock.


def test_oh13_rpc_hooks_ignore_application_wall_clock(
    hooks, clock, store
):
    wall_clock = WallClock(
        time_source=lambda: 100.0
    )

    wall_clock.set_offset(60000)

    assert wall_clock.now() == 160.0

    first = hooks.stamp(make_vote_request())

    assert first.lamport == 1

    wall_clock.set_offset(-60000)

    assert wall_clock.now() == 40.0

    hooks.observe(
        make_incoming_envelope(lamport=10)
    )

    assert clock.value == 11
    assert store.load_clock() == 11

    wall_clock.set_offset(0)

    assert wall_clock.now() == 100.0

    second = hooks.stamp(make_vote_request())

    assert second.lamport == 12
    assert clock.value == 12
    assert store.load_clock() == 12


# Additional boundary tests.


@pytest.mark.parametrize("operation", ["stamp", "observe"])
def test_timestamp_capacity_exhaustion(store, operation):
    maximum = RpcOrderingHooks.MAX_RPC_TIMESTAMP
    store.persist_clock(maximum - 1)

    clock = PersistentLamportClock(store)
    hooks = RpcOrderingHooks(node_id="node1", clock=clock)

    if operation == "stamp":
        envelope = hooks.stamp(make_vote_request())
        assert envelope.lamport == maximum
        expected = maximum
    else:
        hooks.observe(make_incoming_envelope(lamport=maximum))
        expected = maximum + 1

    assert clock.value == expected
    assert store.load_clock() == expected

    with pytest.raises(OverflowError):
        hooks.stamp(make_vote_request())

    with pytest.raises(OverflowError):
        hooks.observe(make_incoming_envelope(lamport=1))

    assert clock.value == expected
    assert store.load_clock() == expected


def make_peer_config(tmp_path):
    return NodeConfig(
        node_id="node1",
        cluster_members={
            "node1": "http://localhost:8001",
            "node2": "http://localhost:8002",
            "node3": "http://localhost:8003",
        },
        db_path=tmp_path / "node.db",
        rpc_timeout_ms=300,
    )


# OH14: Integration with the existing peer RPC transport.


@pytest.mark.parametrize(
    "rpc, payload, reply",
    [
        (
            "vote",
            RequestVote(
                term=1,
                candidate_id="node1",
                last_log_index=0,
                last_log_term=0,
            ),
            VoteResponse(
                term=1,
                vote_granted=True,
            ),
        ),
        (
            "append",
            AppendEntries(
                term=1,
                leader_id="node1",
                prev_log_index=0,
                prev_log_term=0,
                entries=[
                    LogEntry(
                        index=1,
                        term=1,
                        command=Command(
                            type=CommandType.NOOP,
                            payload={},
                        ),
                    ),
                ],
                leader_commit=0,
            ),
            AppendResponse(
                term=1,
                success=True,
                match_index=1,
            ),
        ),
    ],
)
def test_oh14_real_transport_integration(
    tmp_path, hooks, clock, store, rpc, payload, reply
):
    config = make_peer_config(tmp_path)
    received_requests = []
    sent_responses = []

    with closing(
        sqlite3.connect(tmp_path / "peer.db")
    ) as peer_db:
        initialize(peer_db)

        peer_store = SQLiteStore(peer_db)
        peer_clock = PersistentLamportClock(peer_store)

        peer_hooks = RpcOrderingHooks(
            node_id="node2",
            clock=peer_clock,
        )

        async def handler(request):
            assert request.method == "POST"
            assert request.url.path == f"/internal/v1/{rpc}"

            envelope = RpcEnvelope[
                type(payload)
            ].model_validate_json(
                request.content,
                strict=True,
                extra="forbid",
            )

            received_requests.append(envelope)

            assert envelope.sender_id == "node1"
            assert envelope.payload == payload
            assert envelope.correlation_id is None
            assert envelope.lamport == 1

            # Outgoing persistence must precede the HTTP request.
            assert clock.value == 1
            assert store.load_clock() == 1

            # Simulate the receiving peer's incoming RPC hook.
            peer_hooks.observe(envelope)

            assert peer_clock.value == 2
            assert peer_store.load_clock() == 2

            # Simulate its correlated response.
            response = peer_hooks.stamp(
                reply,
                correlation_id=envelope.message_id,
            )

            sent_responses.append(response)

            assert response.lamport == 3
            assert peer_store.load_clock() == 3

            return httpx.Response(
                200,
                json=response.model_dump(mode="json"),
            )

        async def execute():
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                transport = PeerTransport(
                    config=config,
                    client=client,
                    stamp=hooks.stamp,
                    observe=hooks.observe,
                )

                return await transport.call(
                    "node2",
                    rpc,
                    payload,
                )

        result = asyncio.run(execute())

        assert len(received_requests) == 1
        assert len(sent_responses) == 1

        assert isinstance(
            result,
            RpcEnvelope[type(reply)],
        )

        assert result == sent_responses[0]
        assert result.sender_id == "node2"

        assert (
            result.correlation_id
            == received_requests[0].message_id
        )

        assert result.lamport == 3
        assert clock.value == 4
        assert store.load_clock() == 4
        assert peer_store.load_clock() == 3


# OH15: Invalid transport responses must not be observed.


@pytest.mark.parametrize(
    "invalid_response",
    [
        "sender",
        "correlation",
        "negative_timestamp",
        "string_timestamp",
        "payload",
        "malformed_json",
    ],
)
def test_oh15_invalid_response_not_observed(
    tmp_path,
    hooks,
    clock,
    store,
    monkeypatch,
    invalid_response,
):
    config = make_peer_config(tmp_path)
    receive_calls = []

    original_receive = clock.receive

    def tracked_receive(remote):
        receive_calls.append(remote)
        return original_receive(remote)

    monkeypatch.setattr(
        clock,
        "receive",
        tracked_receive,
    )

    async def handler(request):
        outbound = RpcEnvelope[
            RequestVote
        ].model_validate_json(request.content)

        assert outbound.lamport == 1
        assert store.load_clock() == 1

        body = {
            "message_id": "response-1",
            "sender_id": "node2",
            "lamport": 10,
            "correlation_id": outbound.message_id,
            "payload": {
                "term": 1,
                "vote_granted": True,
            },
        }

        if invalid_response == "sender":
            body["sender_id"] = "node3"

        elif invalid_response == "correlation":
            body["correlation_id"] = "wrong-request"

        elif invalid_response == "negative_timestamp":
            body["lamport"] = -1

        elif invalid_response == "string_timestamp":
            body["lamport"] = "10"

        elif invalid_response == "payload":
            body["payload"]["vote_granted"] = "true"

        elif invalid_response == "malformed_json":
            return httpx.Response(
                200,
                content=b"{invalid-json",
            )

        return httpx.Response(
            200,
            json=body,
        )

    async def execute():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            transport = PeerTransport(
                config=config,
                client=client,
                stamp=hooks.stamp,
                observe=hooks.observe,
            )

            return await transport.call(
                "node2",
                "vote",
                make_vote_request(),
            )

    with pytest.raises(InvalidResponseError):
        asyncio.run(execute())

    # Only the original outgoing send event may be persisted.
    assert receive_calls == []
    assert clock.value == 1
    assert store.load_clock() == 1


def test_oh15_http_failure_not_observed(
    tmp_path, hooks, clock, store
):
    config = make_peer_config(tmp_path)

    async def handler(request):
        assert store.load_clock() == 1

        return httpx.Response(
            503,
            json={"error": "Unavailable"},
        )

    async def execute():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            transport = PeerTransport(
                config=config,
                client=client,
                stamp=hooks.stamp,
                observe=hooks.observe,
            )

            return await transport.call(
                "node2",
                "vote",
                make_vote_request(),
            )

    with pytest.raises(TransportHTTPError):
        asyncio.run(execute())

    assert clock.value == 1
    assert store.load_clock() == 1


# Integration-level clock persistence failure propagation.


@pytest.mark.parametrize(
    "operation",
    ["send", "receive"],
)
def test_transport_clock_persistence_failure(
    tmp_path,
    hooks,
    clock,
    store,
    monkeypatch,
    operation,
):
    config = make_peer_config(tmp_path)
    requests = []

    original_persist = store.persist_clock

    def fail_persistence(value):
        if operation == "send" and value == 1:
            raise StorageError("Simulated transport clock failure")

        if operation == "receive" and value == 6:
            raise StorageError("Simulated transport clock failure")

        original_persist(value)

    monkeypatch.setattr(
        store,
        "persist_clock",
        fail_persistence,
    )

    async def handler(request):
        requests.append(request)

        outbound = RpcEnvelope[
            RequestVote
        ].model_validate_json(request.content)

        assert store.load_clock() == 1

        return httpx.Response(
            200,
            json={
                "message_id": "response-1",
                "sender_id": "node2",
                "lamport": 5,
                "correlation_id": outbound.message_id,
                "payload": {
                    "term": 1,
                    "vote_granted": True,
                },
            },
        )

    async def execute():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            transport = PeerTransport(
                config=config,
                client=client,
                stamp=hooks.stamp,
                observe=hooks.observe,
            )

            return await transport.call(
                "node2",
                "vote",
                make_vote_request(),
            )

    with pytest.raises(
        StorageError,
        match="Simulated transport clock failure",
    ):
        asyncio.run(execute())

    if operation == "send":
        # A failed outgoing persistence must prevent transmission.
        assert requests == []
        assert store.load_clock() == 0

    else:
        # The request was sent, but receiving its response failed.
        assert len(requests) == 1
        assert store.load_clock() == 1

    with pytest.raises(StorageError):
        _ = clock.value


# Final audit: malformed models and message identity protection.


@pytest.mark.parametrize("operation", ["stamp", "observe"])
@pytest.mark.parametrize(
    "malformation",
    [
        "unknown_payload_field",
        "unknown_nested_field",
        "invalid_json_value",
    ],
)
def test_audit_rejects_malformed_model(
    hooks, clock, store, operation, malformation
):
    command = Command(
        type=CommandType.NOOP,
        payload={},
    )

    entry = LogEntry(
        index=1,
        term=1,
        command=command,
    )

    if malformation == "unknown_nested_field":
        entry = entry.model_copy(
            update={"unexpected": True}
        )

    elif malformation == "invalid_json_value":
        command = command.model_copy(
            update={
                "payload": {
                    "invalid": make_vote_request(),
                },
            }
        )

        entry = entry.model_copy(
            update={"command": command}
        )

    payload = AppendEntries(
        term=1,
        leader_id="node2",
        prev_log_index=0,
        prev_log_term=0,
        entries=[entry],
        leader_commit=0,
    )

    if malformation == "unknown_payload_field":
        payload = payload.model_copy(
            update={"unexpected": True}
        )

    with pytest.raises(ValueError):
        if operation == "stamp":
            hooks.stamp(payload)

        else:
            envelope = RpcEnvelope[AppendEntries](
                message_id="incoming-1",
                sender_id="node2",
                lamport=5,
                payload=payload,
            )

            hooks.observe(envelope)

    assert clock.value == 0
    assert store.load_clock() == 0


def test_audit_unknown_envelope_field(
    hooks, clock, store
):
    envelope = make_incoming_envelope().model_copy(
        update={"unexpected": True}
    )

    with pytest.raises(
        ValueError,
        match="Unexpected RPC model fields",
    ):
        hooks.observe(envelope)

    assert clock.value == 0
    assert store.load_clock() == 0


def test_audit_reply_id_collision(clock, store):
    hooks = RpcOrderingHooks(
        node_id="node1",
        clock=clock,
        message_id_factory=lambda: "request-1",
    )

    with pytest.raises(
        ValueError,
        match="must differ from correlation ID",
    ):
        hooks.stamp(
            VoteResponse(
                term=1,
                vote_granted=True,
            ),
            correlation_id="request-1",
        )

    assert clock.value == 0
    assert store.load_clock() == 0


def test_audit_incoming_id_collision(
    hooks, clock, store
):
    envelope = make_incoming_envelope()

    envelope = envelope.model_copy(
        update={
            "correlation_id": envelope.message_id,
        }
    )

    with pytest.raises(
        ValueError,
        match="must differ from correlation ID",
    ):
        hooks.observe(envelope)

    assert clock.value == 0
    assert store.load_clock() == 0



@pytest.mark.parametrize(
    "remote",
    [
        PersistentLamportClock.MAX_TIMESTAMP - 1,
        PersistentLamportClock.MAX_TIMESTAMP,
        RpcOrderingHooks.MAX_RPC_TIMESTAMP,
        RpcOrderingHooks.MAX_RPC_TIMESTAMP + 1,
        RpcOrderingHooks.MAX_REMOTE_LEAD + 1,
    ],
)
def test_review_rejects_excessive_timestamp(
    hooks, clock, store, remote
):
    with pytest.raises(InvalidIncomingRpcError):
        hooks.observe(make_incoming_envelope(lamport=remote))

    assert clock.value == 0
    assert store.load_clock() == 0
    assert hooks.stamp(make_vote_request()).lamport == 1


@pytest.mark.parametrize("delta", [-1, 0, 1])
def test_review_remote_lead_boundary(store, delta):
    local = 10
    store.persist_clock(local)
    clock = PersistentLamportClock(store)
    hooks = RpcOrderingHooks(node_id="node1", clock=clock)
    remote = local + hooks.MAX_REMOTE_LEAD + delta

    if delta > 0:
        with pytest.raises(InvalidIncomingRpcError):
            hooks.observe(make_incoming_envelope(lamport=remote))
        assert clock.value == local
        assert store.load_clock() == local
    else:
        hooks.observe(make_incoming_envelope(lamport=remote))
        assert clock.value == remote + 1
        assert store.load_clock() == remote + 1


def test_review_rejected_transport_response_survives_restart(tmp_path):
    config = make_peer_config(tmp_path)
    path = tmp_path / "node.db"

    async def handler(request):
        outbound = RpcEnvelope[RequestVote].model_validate_json(
            request.content
        )

        remote = (
            PersistentLamportClock.MAX_TIMESTAMP - 1
            if request.url.port == 8002
            else outbound.lamport + 1
        )

        return httpx.Response(
            200,
            json={
                "message_id": f"reply-{outbound.message_id}",
                "sender_id": (
                    "node2" if request.url.port == 8002 else "node3"
                ),
                "correlation_id": outbound.message_id,
                "lamport": remote,
                "payload": {"term": 1, "vote_granted": True},
            },
        )

    async def execute(hooks, peer_id):
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            transport = PeerTransport(
                config=config,
                client=client,
                stamp=hooks.stamp,
                observe=hooks.observe,
            )

            return await transport.call(
                peer_id, "vote", make_vote_request()
            )

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)
        store = SQLiteStore(connection)
        clock = PersistentLamportClock(store)
        hooks = RpcOrderingHooks(node_id="node1", clock=clock)

        with pytest.raises(InvalidResponseError):
            asyncio.run(execute(hooks, "node2"))

        assert clock.value == 1
        assert store.load_clock() == 1

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)
        store = SQLiteStore(connection)
        clock = PersistentLamportClock(store)
        hooks = RpcOrderingHooks(node_id="node1", clock=clock)

        assert clock.value == 1
        result = asyncio.run(execute(hooks, "node3"))

        assert result.lamport == 3
        assert clock.value == 4
        assert store.load_clock() == 4


def test_review_last_emitted_timestamp_is_acceptable(tmp_path, store):
    maximum = RpcOrderingHooks.MAX_RPC_TIMESTAMP
    store.persist_clock(maximum - 1)
    clock = PersistentLamportClock(store)
    hooks = RpcOrderingHooks(node_id="node1", clock=clock)
    outgoing = hooks.stamp(make_vote_request())

    assert outgoing.lamport == maximum

    with closing(sqlite3.connect(tmp_path / "peer.db")) as connection:
        initialize(connection)
        peer_store = SQLiteStore(connection)
        peer_store.persist_clock(maximum - 1)
        peer_clock = PersistentLamportClock(peer_store)
        peer_hooks = RpcOrderingHooks(node_id="node2", clock=peer_clock)
        peer_hooks.observe(outgoing)

        assert peer_clock.value == maximum + 1
        assert peer_store.load_clock() == maximum + 1


def test_review_invalid_peer_does_not_disable_election(
    tmp_path, hooks, clock, store
):
    class Timers:
        def reset_election(self, token):
            pass

        def cancel_election(self):
            pass

        def schedule_heartbeat(self, token):
            pass

        def cancel_heartbeat(self):
            pass

    state = RaftState("node1", store)
    state.restore(store.load())

    async def handler(request):
        outbound = RpcEnvelope[RequestVote].model_validate_json(
            request.content
        )

        bad_peer = request.url.port == 8002

        return httpx.Response(
            200,
            json={
                "message_id": f"reply-{outbound.message_id}",
                "sender_id": "node2" if bad_peer else "node3",
                "correlation_id": outbound.message_id,
                "lamport": (
                    PersistentLamportClock.MAX_TIMESTAMP - 1
                    if bad_peer else outbound.lamport + 1
                ),
                "payload": {
                    "term": outbound.payload.term,
                    "vote_granted": True,
                },
            },
        )

    async def execute():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as client:
            config = make_peer_config(tmp_path)
            transport = PeerTransport(
                config=config,
                client=client,
                stamp=hooks.stamp,
                observe=hooks.observe,
            )
            controller = ElectionController(
                config, state, store, transport, Timers()
            )
            token = await controller.arm_election()
            await controller.on_timeout(token)

    asyncio.run(execute())

    assert state.available is True
    assert state.role == NodeRole.LEADER
    assert state.current_term == 1
    assert clock.value >= 3
    assert store.load_clock() == clock.value
