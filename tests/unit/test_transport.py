"""Tests for asynchronous peer RPC transport."""

import asyncio
import json

import httpx
import pytest

from src.common.schemas import (
    AppendEntries,
    AppendResponse,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.config import NodeConfig

from src.fault_tolerance.transport import (
    InvalidDestinationError,
    InvalidResponseError,
    PeerTransport,
    TransportConnectionError,
    TransportHTTPError,
    TransportTimeoutError,
    UnsupportedRPCError,
)

from src.replication.storage import StorageError


@pytest.fixture
def config(tmp_path):
    return NodeConfig(
        node_id="node1",
        cluster_members={
            "node1": "http://localhost:8001",
            "node2": "http://localhost:8002",
            "node3": "http://localhost:8003",
        },
        db_path=tmp_path / "node1.db",
        rpc_timeout_ms=300,
    )


class FakeClockHooks:
    """Provide deterministic clock hooks for transport tests."""

    def __init__(self):
        self.stamp_calls = []
        self.observe_calls = []

    def stamp(self, payload):
        self.stamp_calls.append(payload)

        return RpcEnvelope[type(payload)](
            message_id=f"msg-{len(self.stamp_calls)}",
            sender_id="node1",
            lamport=5,
            correlation_id=None,
            payload=payload,
        )

    def observe(self, envelope):
        self.observe_calls.append(envelope)


@pytest.fixture
def hooks():
    return FakeClockHooks()



@pytest.fixture
def vote_request():
    return RequestVote(
        term=3,
        candidate_id="node1",
        last_log_index=0,
        last_log_term=0,
    )


@pytest.fixture
def append_request():
    return AppendEntries(
        term=3,
        leader_id="node1",
        prev_log_index=0,
        prev_log_term=0,
        entries=[],
        leader_commit=0,
    )


async def execute_rpc(
    config,
    hooks,
    handler,
    peer_id,
    rpc,
    payload,
):
    transport = httpx.MockTransport(handler)

    async with httpx.AsyncClient(transport=transport) as client:
        peer_transport = PeerTransport(
            config=config,
            client=client,
            stamp=hooks.stamp,
            observe=hooks.observe,
        )

        return await peer_transport.call(peer_id, rpc, payload)


def test_tr01_valid_vote_rpc(config, hooks, vote_request):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "message_id": "response-1",
                "sender_id": "node2",
                "lamport": 7,
                "correlation_id": "msg-1",
                "payload": {
                    "term": 3,
                    "vote_granted": True,
                },
            },
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "vote",
            vote_request,
        )
    )

    assert isinstance(result, RpcEnvelope)
    assert isinstance(result.payload, VoteResponse)
    assert result.sender_id == "node2"
    assert result.correlation_id == "msg-1"
    assert result.lamport == 7
    assert result.payload.term == 3
    assert result.payload.vote_granted is True


def test_tr02_valid_append_rpc(config, hooks, append_request):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "message_id": "response-2",
                "sender_id": "node3",
                "lamport": 8,
                "correlation_id": "msg-1",
                "payload": {
                    "term": 3,
                    "success": True,
                    "match_index": 0,
                    "conflict_index": None,
                },
            },
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node3",
            "append",
            append_request,
        )
    )

    assert isinstance(result, RpcEnvelope)
    assert isinstance(result.payload, AppendResponse)
    assert result.sender_id == "node3"
    assert result.lamport == 8
    assert result.payload.term == 3
    assert result.payload.success is True
    assert result.payload.match_index == 0


@pytest.mark.parametrize(
    ("rpc", "endpoint"),
    [
        ("vote", "/internal/v1/vote"),
        ("append", "/internal/v1/append"),
    ],
)
def test_tr03_correct_endpoint(
    config,
    hooks,
    vote_request,
    append_request,
    rpc,
    endpoint,
):
    payload = vote_request if rpc == "vote" else append_request

    def handler(request):
        assert request.method == "POST"
        assert str(request.url) == f"http://localhost:8002{endpoint}"

        response_payload = (
            {"term": 3, "vote_granted": True}
            if rpc == "vote"
            else {"term": 3, "success": True, "match_index": 0}
        )

        return httpx.Response(
            200,
            json={
                "message_id": "response-3",
                "sender_id": "node2",
                "lamport": 7,
                "correlation_id": "msg-1",
                "payload": response_payload,
            },
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            rpc,
            payload,
        )
    )

    assert result.sender_id == "node2"


def test_tr04_request_serialization(config, hooks, vote_request):
    def handler(request):
        body = json.loads(request.content)

        assert request.headers["content-type"].startswith(
            "application/json"
        )

        assert body == {
            "message_id": "msg-1",
            "sender_id": "node1",
            "lamport": 5,
            "correlation_id": None,
            "payload": {
                "term": 3,
                "candidate_id": "node1",
                "last_log_index": 0,
                "last_log_term": 0,
            },
        }

        return httpx.Response(
            200,
            json={
                "message_id": "response-4",
                "sender_id": "node2",
                "lamport": 7,
                "correlation_id": "msg-1",
                "payload": {
                    "term": 3,
                    "vote_granted": True,
                },
            },
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "vote",
            vote_request,
        )
    )

    assert result.payload.vote_granted is True


def test_tr05_unknown_peer(config, hooks, vote_request):
    def handler(request):
        pytest.fail("Unknown peer must not receive an HTTP request")

    with pytest.raises(InvalidDestinationError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node99",
                "vote",
                vote_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


def test_tr06_reject_local_node(config, hooks, vote_request):
    def handler(request):
        pytest.fail("Local node must not receive a peer RPC")

    with pytest.raises(InvalidDestinationError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node1",
                "vote",
                vote_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


def test_tr07_unsupported_rpc(config, hooks, vote_request):
    def handler(request):
        pytest.fail("Unsupported RPC must not reach the network")

    with pytest.raises(UnsupportedRPCError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "invalid_rpc",
                vote_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


def test_tr08_connection_failure(config, hooks, vote_request):
    attempts = []

    def handler(request):
        attempts.append(request)

        raise httpx.ConnectError(
            "Simulated connection failure",
            request=request,
        )

    with pytest.raises(TransportConnectionError) as exc_info:
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert isinstance(exc_info.value.__cause__, httpx.ConnectError)
    assert len(attempts) == 1
    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def test_tr09_httpx_timeout(config, hooks, vote_request):
    attempts = []

    def handler(request):
        attempts.append(request)

        raise httpx.ReadTimeout(
            "Simulated read timeout",
            request=request,
        )

    with pytest.raises(TransportTimeoutError) as exc_info:
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert isinstance(exc_info.value.__cause__, httpx.ReadTimeout)
    assert len(attempts) == 1
    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def test_tr09_overall_deadline(config, hooks, vote_request):
    attempts = []

    short_config = config.model_copy(
        update={"rpc_timeout_ms": 50}
    )

    async def handler(request):
        attempts.append(request)
        await asyncio.sleep(2)

        pytest.fail("RPC should have exceeded its deadline")

    async def run_test():
        await asyncio.wait_for(
            execute_rpc(
                short_config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            ),
            timeout=1.0,
        )

    with pytest.raises(TransportTimeoutError) as exc_info:
        asyncio.run(run_test())

    assert isinstance(exc_info.value.__cause__, TimeoutError)
    assert len(attempts) == 1
    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


@pytest.mark.parametrize(
    "status_code",
    [400, 500, 503],
)
def test_tr10_http_error_response(
    config,
    hooks,
    vote_request,
    status_code,
):
    attempts = []

    def handler(request):
        attempts.append(request)

        return httpx.Response(
            status_code,
            json={"detail": "Simulated HTTP error"},
        )

    with pytest.raises(TransportHTTPError) as exc_info:
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert str(status_code) in str(exc_info.value)
    assert len(attempts) == 1
    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def valid_vote_response():
    """Return a fresh valid vote response envelope."""

    return {
        "message_id": "response-1",
        "sender_id": "node2",
        "lamport": 7,
        "correlation_id": "msg-1",
        "payload": {
            "term": 3,
            "vote_granted": True,
        },
    }


def test_tr11_malformed_json(config, hooks, vote_request):
    def handler(request):
        return httpx.Response(
            200,
            content=b'{"message_id":',
            headers={"Content-Type": "application/json"},
        )

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


@pytest.mark.parametrize(
    "invalid_payload",
    [
        {"term": 3},
        {"term": -1, "vote_granted": True},
        {"term": 3, "vote_granted": "true"},
        {"term": 3, "success": True, "match_index": 0},
    ],
    ids=[
        "missing-vote-field",
        "negative-term",
        "invalid-boolean-type",
        "wrong-response-model",
    ],
)
def test_tr12_invalid_response_schema(
    config,
    hooks,
    vote_request,
    invalid_payload,
):
    def handler(request):
        body = valid_vote_response()
        body["payload"] = invalid_payload

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def test_tr13_incorrect_sender(config, hooks, vote_request):
    def handler(request):
        body = valid_vote_response()
        body["sender_id"] = "node3"

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert hooks.observe_calls == []


def test_tr14_incorrect_correlation_id(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        body = valid_vote_response()
        body["correlation_id"] = "another-request"

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert hooks.observe_calls == []


def test_tr15_missing_correlation_id(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        body = valid_vote_response()
        del body["correlation_id"]

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert hooks.observe_calls == []


def test_tr16_valid_negative_vote(config, hooks, vote_request):
    def handler(request):
        body = valid_vote_response()
        body["payload"]["vote_granted"] = False

        return httpx.Response(200, json=body)

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "vote",
            vote_request,
        )
    )

    assert isinstance(result.payload, VoteResponse)
    assert result.payload.vote_granted is False
    assert result.payload.term == 3
    assert hooks.observe_calls == [result]


def test_tr17_valid_unsuccessful_append(
    config,
    hooks,
    append_request,
):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "message_id": "response-1",
                "sender_id": "node2",
                "lamport": 7,
                "correlation_id": "msg-1",
                "payload": {
                    "term": 4,
                    "success": False,
                    "match_index": 0,
                    "conflict_index": 1,
                },
            },
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "append",
            append_request,
        )
    )

    assert isinstance(result.payload, AppendResponse)
    assert result.payload.success is False
    assert result.payload.term == 4
    assert result.payload.conflict_index == 1
    assert hooks.observe_calls == [result]


def test_tr18_outbound_clock_hook_called_once(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        assert hooks.stamp_calls == [vote_request]
        assert hooks.observe_calls == []

        body = json.loads(request.content)

        assert body["lamport"] == 5
        assert body["message_id"] == "msg-1"

        return httpx.Response(
            200,
            json=valid_vote_response(),
        )

    asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "vote",
            vote_request,
        )
    )

    assert hooks.stamp_calls == [vote_request]


def test_tr19_inbound_clock_hook_called_once(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        assert hooks.observe_calls == []

        return httpx.Response(
            200,
            json=valid_vote_response(),
        )

    result = asyncio.run(
        execute_rpc(
            config,
            hooks,
            handler,
            "node2",
            "vote",
            vote_request,
        )
    )

    assert len(hooks.observe_calls) == 1
    assert hooks.observe_calls[0] is result
    assert hooks.observe_calls[0].lamport == 7
    assert hooks.observe_calls[0].sender_id == "node2"
    assert isinstance(result.payload, VoteResponse)


def test_tr20_invalid_response_skips_observation(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        body = valid_vote_response()

        body["lamport"] = 999
        body["correlation_id"] = "unrelated-request"

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def test_tr21_outbound_clock_failure(
    config,
    hooks,
    vote_request,
    monkeypatch,
):
    failure = StorageError(
        "Simulated outbound clock persistence failure"
    )

    def failed_stamp(payload):
        hooks.stamp_calls.append(payload)
        raise failure

    monkeypatch.setattr(hooks, "stamp", failed_stamp)

    def handler(request):
        pytest.fail(
            "HTTP request must not be sent after clock failure"
        )

    with pytest.raises(StorageError) as exc_info:
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert exc_info.value is failure
    assert hooks.stamp_calls == [vote_request]
    assert hooks.observe_calls == []


def test_tr22_inbound_clock_failure(
    config,
    hooks,
    vote_request,
    monkeypatch,
):
    failure = StorageError(
        "Simulated inbound clock persistence failure"
    )

    def failed_observe(envelope):
        hooks.observe_calls.append(envelope)
        raise failure

    monkeypatch.setattr(hooks, "observe", failed_observe)

    attempts = []

    def handler(request):
        attempts.append(request)

        return httpx.Response(
            200,
            json=valid_vote_response(),
        )

    with pytest.raises(StorageError) as exc_info:
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert exc_info.value is failure
    assert len(attempts) == 1
    assert hooks.stamp_calls == [vote_request]
    assert len(hooks.observe_calls) == 1
    assert hooks.observe_calls[0].lamport == 7


def test_tr23_async_cancellation(
    config,
    hooks,
    vote_request,
):
    attempts = []

    async def run_test():
        started = asyncio.Event()
        blocked = asyncio.Event()

        async def handler(request):
            attempts.append(request)
            started.set()

            await blocked.wait()

            pytest.fail("Cancelled RPC must not complete normally")

        task = asyncio.create_task(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

        await asyncio.wait_for(started.wait(), timeout=1.0)

        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        assert task.cancelled()

    asyncio.run(run_test())

    assert len(attempts) == 1
    assert hooks.stamp_calls == [vote_request]
    assert hooks.observe_calls == []


def test_tr24_no_automatic_retransmission(
    config,
    hooks,
    vote_request,
):
    attempts = []

    def handler(request):
        attempts.append(request)

        if len(attempts) > 1:
            pytest.fail("Automatic RPC retry is not permitted")

        return httpx.Response(
            503,
            headers={"Retry-After": "0"},
            json={"detail": "Service unavailable"},
        )

    with pytest.raises(TransportHTTPError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert len(attempts) == 1
    assert hooks.stamp_calls == [vote_request]
    assert hooks.observe_calls == []


def test_mismatched_rpc_payload(config, hooks, append_request):
    def handler(request):
        pytest.fail("Invalid payload must not reach the network")

    with pytest.raises(ValueError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                append_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


@pytest.mark.parametrize(
    "peer_id",
    [None, 123, "", "   "],
)
def test_invalid_peer_identifier(
    config,
    hooks,
    vote_request,
    peer_id,
):
    def handler(request):
        pytest.fail("Invalid peer must not receive a request")

    with pytest.raises(InvalidDestinationError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                peer_id,
                "vote",
                vote_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


@pytest.mark.parametrize(
    "rpc",
    [None, 123, "", "VOTE"],
)
def test_invalid_rpc_identifier(
    config,
    hooks,
    vote_request,
    rpc,
):
    def handler(request):
        pytest.fail("Invalid RPC must not reach the network")

    with pytest.raises(UnsupportedRPCError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                rpc,
                vote_request,
            )
        )

    assert hooks.stamp_calls == []
    assert hooks.observe_calls == []


def test_http_redirect_is_rejected(config, hooks, vote_request):
    attempts = []

    def handler(request):
        attempts.append(request)

        if len(attempts) > 1:
            pytest.fail("Transport must not follow redirects")

        return httpx.Response(
            307,
            headers={
                "Location": "http://localhost:8003/internal/v1/vote"
            },
        )

    async def run_test():
        mock = httpx.MockTransport(handler)

        async with httpx.AsyncClient(
            transport=mock,
            follow_redirects=True,
        ) as client:
            transport = PeerTransport(
                config,
                client,
                hooks.stamp,
                hooks.observe,
            )

            await transport.call("node2", "vote", vote_request)

    with pytest.raises(TransportHTTPError):
        asyncio.run(run_test())

    assert len(attempts) == 1
    assert len(hooks.stamp_calls) == 1
    assert hooks.observe_calls == []


def test_invalid_outbound_sender(
    config,
    hooks,
    vote_request,
    monkeypatch,
):
    def invalid_stamp(payload):
        return RpcEnvelope[RequestVote](
            message_id="msg-1",
            sender_id="node3",
            lamport=5,
            payload=payload,
        )

    monkeypatch.setattr(hooks, "stamp", invalid_stamp)

    def handler(request):
        pytest.fail("Incorrect sender must not reach the network")

    with pytest.raises(ValueError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert hooks.observe_calls == []

def test_transport_preserves_client_lifecycle(
    config,
    hooks,
    vote_request,
):
    def handler(request):
        return httpx.Response(
            200,
            json=valid_vote_response(),
        )

    async def run_test():
        mock = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=mock) as client:
            transport = PeerTransport(
                config,
                client,
                hooks.stamp,
                hooks.observe,
            )

            result = await transport.call(
                "node2",
                "vote",
                vote_request,
            )

            assert result.payload.vote_granted is True
            assert client.is_closed is False

        assert client.is_closed is True

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "location",
    ["envelope", "payload"],
)
def test_unexpected_response_fields(
    config,
    hooks,
    vote_request,
    location,
):
    def handler(request):
        body = valid_vote_response()

        if location == "envelope":
            body["unexpected_field"] = "invalid"
        else:
            body["payload"]["success"] = False

        return httpx.Response(200, json=body)

    with pytest.raises(InvalidResponseError):
        asyncio.run(
            execute_rpc(
                config,
                hooks,
                handler,
                "node2",
                "vote",
                vote_request,
            )
        )

    assert hooks.stamp_calls == [vote_request]
    assert hooks.observe_calls == []
