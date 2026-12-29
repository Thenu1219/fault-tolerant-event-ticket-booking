"""Real inbound RPC routes with isolated persistent node state (LN05-LN15)."""

import asyncio
import sqlite3

import httpx
import pytest
from fastapi.testclient import TestClient

from src.common.schemas import AppendEntries, AppendResponse, RequestVote, RpcEnvelope, VoteResponse
from src.config import NodeConfig
from src.main import create_app
from src.replication.storage import StorageError


@pytest.fixture
def config(tmp_path):
    return NodeConfig(node_id="node1", cluster_members={
        "node1": "http://node1:8000", "node2": "http://node2:8000", "node3": "http://node3:8000",
    }, db_path=tmp_path / "node1.sqlite3", election_timeout_min_ms=60_000,
        election_timeout_max_ms=61_000)


def vote(term=1, peer="node2", lamport=7):
    return {"message_id": "vote-1", "sender_id": peer, "lamport": lamport,
            "payload": {"term": term, "candidate_id": peer, "last_log_index": 0, "last_log_term": 0}}


def append(term=1, *, entries=(), prev=0, prev_term=0, commit=0, lamport=10):
    return {"message_id": "append-1", "sender_id": "node2", "lamport": lamport,
            "payload": {"term": term, "leader_id": "node2", "prev_log_index": prev,
                        "prev_log_term": prev_term, "entries": list(entries), "leader_commit": commit}}


def noop(i=1, term=1):
    return {"index": i, "term": term, "command": {"type": "NOOP", "payload": {}}}


def persisted(config):
    db = sqlite3.connect(config.db_path)
    try:
        return tuple(db.execute(sql).fetchall() for sql in (
            "SELECT * FROM raft_metadata", "SELECT * FROM state_metadata",
            "SELECT * FROM clock_metadata", "SELECT * FROM raft_log ORDER BY log_index",
            "SELECT * FROM bookings", "SELECT * FROM request_results",
        ))
    finally:
        db.close()


def test_ln05_real_vote_response_and_durable_lamport(config):
    with TestClient(create_app(config)) as client:
        r = client.post("/internal/v1/vote", json=vote())
        assert r.status_code == 200
        reply = RpcEnvelope[VoteResponse].model_validate_json(r.content, strict=True, extra="forbid")
        assert reply.sender_id == "node1" and reply.correlation_id == "vote-1"
        assert reply.message_id != "vote-1" and reply.lamport == 9  # receive then send exactly once
        assert reply.payload == VoteResponse(term=1, vote_granted=True)
        raft, _, clock, *_ = persisted(config)
        assert raft == [(1, 1, "node2", 0)] and clock == [(1, 9)]
        status = client.get("/cluster/status").json()
        assert status["lamport"] == 9  # diagnostics do not tick
        assert persisted(config)[2] == [(1, 9)]


def test_ln06_real_append_and_heartbeat_does_not_truncate_suffix(config):
    with TestClient(create_app(config)) as client:
        request = append(entries=[noop(), noop(2)], commit=1)
        r = client.post("/internal/v1/append", json=request)
        assert r.status_code == 200
        reply = RpcEnvelope[AppendResponse].model_validate_json(r.content, strict=True, extra="forbid")
        assert reply.sender_id == "node1" and reply.correlation_id == "append-1"
        assert reply.lamport == 12 and reply.payload.success and reply.payload.match_index == 2
        before = persisted(config)
        # Match only first entry; an empty heartbeat must not truncate or
        # commit the later, unverified suffix even if leader_commit is higher.
        heartbeat = append(prev=1, prev_term=1, commit=2, lamport=20)
        heartbeat["message_id"] = "heartbeat"
        r = client.post("/internal/v1/append", json=heartbeat)
        assert r.status_code == 200 and r.json()["payload"]["match_index"] == 1
        assert r.json()["correlation_id"] == "heartbeat" and r.json()["lamport"] == 22
        after = persisted(config)
        assert after[3] == before[3]
        status = client.get("/cluster/status").json()
        assert (status["leader_id"], status["commit_index"], status["last_applied"], status["last_log_index"]) == ("node2", 1, 1, 2)
        assert after[2] == [(1, 22)]


def test_ln07_valid_negative_replies_http_200(config):
    with TestClient(create_app(config)) as client:
        assert client.post("/internal/v1/vote", json=vote(4)).json()["payload"]["vote_granted"]
        old = client.post("/internal/v1/vote", json=vote(3))
        assert old.status_code == 200 and old.json()["payload"] == {"term": 4, "vote_granted": False}
        denied = client.post("/internal/v1/vote", json=vote(4, peer="node3"))
        assert denied.status_code == 200 and denied.json()["payload"]["vote_granted"] is False
        stale = client.post("/internal/v1/append", json=append(3))
        assert stale.status_code == 200 and stale.json()["payload"]["success"] is False
        mismatch = client.post("/internal/v1/append", json=append(4, prev=5, prev_term=1, commit=5))
        assert mismatch.status_code == 200
        assert mismatch.json()["payload"] == {"term": 4, "success": False, "match_index": 0, "conflict_index": 1}
        assert client.get("/cluster/status").json()["commit_index"] == 0
        assert persisted(config)[2][0][1] == mismatch.json()["lamport"]


def malformed_cases():
    cases = []
    for route, factory, changes in [
        ("vote", vote, [("term", "1"), ("term", True), ("last_log_index", 1.0), ("unknown", 1)]),
        ("append", append, [("term", "1"), ("term", 0), ("prev_log_index", True), ("leader_commit", 2**63), ("unknown", 1)]),
    ]:
        for key, value in changes:
            body = factory()
            body["payload"][key] = value
            cases.append((route, body))
    for location in ("envelope", "entry", "command", "ordering_key"):
        body = append(entries=[noop()])
        target = body
        if location == "entry": target = body["payload"]["entries"][0]
        if location == "command": target = body["payload"]["entries"][0]["command"]
        if location == "ordering_key":
            command = body["payload"]["entries"][0]["command"]
            command["ordering_key"] = {"logical_timestamp": 1, "node_id": "node2", "request_id": "r"}
            target = command["ordering_key"]
        target["unexpected"] = "x"
        cases.append(("append", body))
    return cases


@pytest.mark.parametrize("route,body", malformed_cases())
def test_ln08_strict_type_nested_and_extra_rejected(config, route, body):
    with TestClient(create_app(config)) as client:
        before = persisted(config)
        assert client.post(f"/internal/v1/{route}", json=body).status_code == 422
        assert persisted(config) == before
        assert client.post("/internal/v1/vote", json=vote()).status_code == 200


@pytest.mark.parametrize("body", [b"{", b"null", b"[]", b"{}", b'\xff'])
def test_ln08_malformed_json(config, body):
    with TestClient(create_app(config)) as client:
        before = persisted(config)
        r = client.post("/internal/v1/vote", content=body, headers={"Content-Type": "application/json"})
        assert r.status_code == 422 and persisted(config) == before


@pytest.mark.parametrize("route", ["vote", "append"])
@pytest.mark.parametrize("identity", ["unknown", "self", "mismatch", "correlation"])
def test_ln09_identity_binding_and_request_correlation(config, route, identity):
    body = vote() if route == "vote" else append()
    field = "candidate_id" if route == "vote" else "leader_id"
    if identity == "unknown": body["sender_id"] = body["payload"][field] = "unknown"
    elif identity == "self": body["sender_id"] = body["payload"][field] = "node1"
    elif identity == "mismatch": body["payload"][field] = "node3"
    else: body["correlation_id"] = "some-other-message"
    with TestClient(create_app(config)) as client:
        before = persisted(config)
        assert client.post(f"/internal/v1/{route}", json=body).status_code == 422
        assert persisted(config) == before


@pytest.mark.parametrize("field,value", [("lamport", -1), ("lamport", True), ("lamport", 10**9+1), ("lamport", 2**53), ("message_id", " "), ("message_id", ""), ("sender_id", " ")])
def test_ln10_invalid_rpc_ordering_metadata(config, field, value):
    with TestClient(create_app(config)) as client:
        before = persisted(config)
        body = vote()
        body[field] = value
        assert client.post("/internal/v1/vote", json=body).status_code == 422
        assert persisted(config) == before
        assert client.post("/internal/v1/vote", json=vote()).status_code == 200


@pytest.mark.parametrize("case", ["bad-book", "nonempty-noop", "invalid-read", "future-term", "gap", "invalid-vote-position"])
def test_ln10_semantic_validation_before_observation(config, case):
    route, body = "append", append(entries=[noop()])
    entry = body["payload"]["entries"][0]
    if case == "bad-book": entry["command"] = {"type": "BOOK", "payload": {}}
    elif case == "nonempty-noop": entry["command"]["payload"] = {"x": 1}
    elif case == "invalid-read": entry["command"] = {"type": "READ_SEATS", "payload": {"request_id": "r"}}
    elif case == "future-term": entry["term"] = 2
    elif case == "gap": entry["index"] = 2
    else:
        route, body = "vote", vote()
        body["payload"]["last_log_term"] = 1
    with TestClient(create_app(config)) as client:
        before = persisted(config)
        assert client.post(f"/internal/v1/{route}", json=body).status_code == 422
        assert persisted(config) == before
        assert client.post("/internal/v1/vote", json=vote()).status_code == 200


@pytest.mark.parametrize("point", ["observe", "vote", "stamp", "append-after-commit"])
def test_ln11_local_failure_not_client_error_or_false_success(config, monkeypatch, point):
    async def run():
        app = create_app(config)
        async with app.router.lifespan_context(app):
            node = app.state.runtime
            route, body = ("append", append(entries=[noop()], commit=1)) if point == "append-after-commit" else ("vote", vote())
            def failure(*args, **kwargs):
                # A ValueError AFTER validated protocol execution is fatal,
                # not a malformed-peer 422.
                raise ValueError("injected local failure")
            async def vote_failure(*args):
                raise StorageError("injected durable vote failure")
            if point == "observe":
                monkeypatch.setattr(node.store, "persist_clock", failure)
            elif point == "vote":
                monkeypatch.setattr(node.election, "on_vote", vote_failure)
            else:
                original = node.store.persist_clock
                calls = 0
                def fail_send(value):
                    nonlocal calls
                    calls += 1
                    if calls == 2: failure()
                    original(value)
                monkeypatch.setattr(node.store, "persist_clock", fail_send)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://node1") as client:
                response = await client.post(f"/internal/v1/{route}", json=body)
                assert response.status_code == 503 and "payload" not in response.json()
                assert (await client.get("/cluster/status")).status_code == 503
                assert (await client.get("/health")).json() == {"status": "ok"}
                assert node.failure is not None and not node.state.available
                snapshot = node.store.load()
                if point == "observe": assert snapshot.current_term == 0 and node.store.load_clock() == 0
                if point == "vote": assert snapshot.current_term == 0 and node.store.load_clock() == 8
                if point == "stamp": assert snapshot.voted_for == "node2" and snapshot.current_term == 1
                if point == "append-after-commit": assert snapshot.commit_index == snapshot.last_applied == 1
                assert (await client.post("/internal/v1/vote", json=vote(6))).status_code == 503
    asyncio.run(run())


def test_ln12_status_fields_coherent_no_clock_tick(config):
    with TestClient(create_app(config)) as client:
        expected = {"node_id": "node1", "role": "FOLLOWER", "term": 0, "leader_id": None,
                    "commit_index": 0, "last_applied": 0, "last_log_index": 0, "lamport": 0}
        assert client.get("/cluster/status").json() == expected
        assert client.get("/cluster/status").json() == expected
        assert persisted(config)[2] == [(1, 0)]


def test_ln13_unavailable_still_healthy_no_mutation(config):
    async def run():
        app = create_app(config)
        async with app.router.lifespan_context(app):
            node = app.state.runtime
            await node.stop()
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://node1") as client:
                assert (await client.get("/health")).json() == {"status": "ok"}
                assert (await client.get("/cluster/status")).status_code == 503
                assert (await client.post("/internal/v1/append", json=append())).status_code == 503
    asyncio.run(run())


def test_ln14_concurrent_incoming_http_status_and_stale_callback(config):
    async def run():
        app = create_app(config)
        async with app.router.lifespan_context(app):
            node = app.state.runtime
            old_token = node.election._election_token
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://node1") as client:
                established = await client.post("/internal/v1/append", json=append(entries=[noop()], commit=1))
                assert established.status_code == 200
                # Existing timer token was reset by valid AppendEntries.
                async with asyncio.timeout(3):
                    results = await asyncio.gather(
                        *(client.post("/internal/v1/append", json=append(prev=1, prev_term=1, commit=1)) for _ in range(15)),
                        *(client.post("/internal/v1/vote", json=vote(0)) for _ in range(15)),
                        *(client.get("/cluster/status") for _ in range(15)),
                        node._on_timeout(old_token),
                    )
                replies = results[:30]
                clocks = [r.json()["lamport"] for r in replies]
                assert len(set(clocks)) == 30 and min(clocks) > 12
                assert all(r.status_code == 200 for r in results[:-1])
                for r in results[30:45]:
                    s = r.json()
                    assert s["term"] == 1 and s["last_applied"] == s["commit_index"] == s["last_log_index"] == 1
                assert node.store.load_clock() == 72  # 12 + 30x(receive+send)
                assert node.state.current_term == 1 and node.failure is None
                assert not node.protocol_lock.locked() and not node.db.in_transaction
    asyncio.run(run())


def test_ln15_actual_transport_inbound_round_trip_once_each_direction(config, monkeypatch):
    async def run():
        other = config.model_copy(update={"node_id": "node2", "db_path": config.db_path.with_name("node2.sqlite3")})
        a, b = create_app(config), create_app(other)
        async with a.router.lifespan_context(a), b.router.lifespan_context(b):
            n1, n2 = a.state.runtime, b.state.runtime
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=b), base_url="http://node2") as bridge:
                # Bridge only substitutes the network, not the real stamp,
                # response validation, controller, DB or route implementations.
                monkeypatch.setattr(n1.client, "post", bridge.post)
                payload = RequestVote(term=1, candidate_id="node1", last_log_index=0, last_log_term=0)
                response = await n1.transport.call("node2", "vote", payload)
                assert response.sender_id == "node2" and response.payload.vote_granted
                assert response.lamport == 3
                assert n1.store.load_clock() == 4 and n2.store.load_clock() == 3
                payload = AppendEntries(term=1, leader_id="node1", prev_log_index=0, prev_log_term=0,
                                        entries=[], leader_commit=0)
                response = await n1.transport.call("node2", "append", payload)
                assert response.payload.success and response.lamport == 7
                assert n1.store.load_clock() == 8 and n2.store.load_clock() == 7
                assert n2.state.leader_id == "node1"
    asyncio.run(run())
