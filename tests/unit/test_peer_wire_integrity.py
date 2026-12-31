"""WI12–21: actual ASGI and HTTPX peer wire boundaries, not parser mocks."""
from contextlib import closing, nullcontext
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import httpx

from src.common.schemas import AppendEntries, AppendResponse, RequestVote, RpcEnvelope, VoteResponse
from src.config import NodeConfig
from src.fault_tolerance.faults import FaultController
from src.fault_tolerance.transport import (
    InvalidResponseError, PeerTransport, TransportConnectionError, TransportHTTPError,
)
from src.main import create_app


def raw(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


def duplicate(body, field, value, *, first=None, escaped=False):
    """Insert an additional field before the original, without normalizing JSON."""
    original = raw(first if first is not None else value)
    key = raw(field)
    needle = key + b":" + raw(value)
    assert needle in body, (field, body)
    other_key = b'"\\u%04x' % ord(field[0]) + field[1:].encode() + b'"' if escaped else key
    return body.replace(needle, other_key + b":" + original + b"," + needle, 1)


def config(path):
    return NodeConfig(node_id="node1", cluster_members={
        "node1": "http://node1:8000/", "node2": "http://node2:8000/", "node3": "http://node3:8000",
    }, db_path=path, election_timeout_min_ms=60_000, election_timeout_max_ms=61_000)


def vote():
    return {"message_id": "vote-1", "sender_id": "node2", "lamport": 7,
            "payload": {"term": 1, "candidate_id": "node2", "last_log_index": 0, "last_log_term": 0}}


def append():
    return {"message_id": "append-1", "sender_id": "node2", "lamport": 10,
            "payload": {"term": 1, "leader_id": "node2", "prev_log_index": 0,
                        "prev_log_term": 0, "leader_commit": 1,
                        "entries": [{"index": 1, "term": 1, "command": {
                            "type": "BOOK",
                            "payload": {"request_id": "wire-book", "client_id": "wire-test",
                                        "event_id": "event-1", "seat_id": "A01"},
                            "ordering_key": {"logical_timestamp": 5, "node_id": "node2",
                                             "request_id": "wire-book"},
                        }}]}}


def persisted(cfg):
    with closing(sqlite3.connect(cfg.db_path)) as db:
        return tuple(db.execute(sql).fetchall() for sql in (
            "SELECT * FROM raft_metadata", "SELECT * FROM state_metadata",
            "SELECT * FROM clock_metadata", "SELECT * FROM raft_log ORDER BY log_index",
            "SELECT * FROM bookings", "SELECT * FROM request_results",
        ))


class InboundTests(unittest.IsolatedAsyncioTestCase):
    async def snapshot(self, client, cfg, runtime):
        trace = runtime.clock_control.trace_snapshot()
        timers = runtime.timers
        return (
            (await client.get("/cluster/status")).json(), persisted(cfg),
            timers._election_generation, timers._heartbeat_generation,
            timers._election_task, timers._heartbeat_task,
            trace.events, trace.status.total_captured, trace.status.capture_errors,
        )

    async def check_invalid(self, route, bodies):
        with tempfile.TemporaryDirectory() as folder:
            cfg = config(Path(folder) / "node.db")
            app = create_app(cfg, enable_faults=True)
            async with app.router.lifespan_context(app):
                runtime = app.state.runtime
                runtime.clock_control.configure(0, True)
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    before = await self.snapshot(client, cfg, runtime)
                    for body in bodies:
                        with (self.subTest(route=route, body=repr(body)[:150]) if len(bodies) > 1 else nullcontext()):
                            response = await client.post("/internal/v1/" + route, content=body,
                                                         headers={"content-type": "application/json"})
                            self.assertEqual(response.status_code, 422, response.text)
                            self.assertEqual(response.json(), {"detail": "Invalid RPC envelope"})
                            self.assertEqual(await self.snapshot(client, cfg, runtime), before)
                    good = vote() if route == "vote" else append()
                    response = await client.post("/internal/v1/" + route, content=raw(good))
                    self.assertEqual(response.status_code, 200, response.text)
                    expected = VoteResponse(term=1, vote_granted=True) if route == "vote" else AppendResponse(term=1, success=True, match_index=1)
                    reply = RpcEnvelope[type(expected)].model_validate_json(response.content, strict=True, extra="forbid")
                    self.assertEqual(reply.payload, expected)
                    self.assertEqual(reply.sender_id, "node1")
                    self.assertEqual(reply.correlation_id, good["message_id"])
                    self.assertEqual(reply.lamport, good["lamport"] + 2)
                    state = persisted(cfg)
                    self.assertEqual(state[2], [(1, reply.lamport)])
                    self.assertEqual(len(runtime.clock_control.trace_snapshot().events), 2)
                    if route == "append":
                        self.assertEqual(len(state[3]), 1)
                        self.assertEqual(len(state[4]), 1)
                        self.assertEqual(len(state[5]), 1)

    async def test_baseline_red_inbound_vote(self):
        await self.check_invalid("vote", [duplicate(raw(vote()), "lamport", 7, first=99)])

    async def test_baseline_red_inbound_append(self):
        await self.check_invalid("append", [duplicate(raw(append()), "seat_id", "A01", first="A02")])

    async def test_vote_duplicate_boundaries(self):
        body = raw(vote())
        await self.check_invalid("vote", [
            duplicate(body, "sender_id", "node2"),
            duplicate(body, "message_id", "vote-1", escaped=True),
            duplicate(body, "term", 1, first=9),
            duplicate(body, "candidate_id", "node2", first="node3"),
            duplicate(body, "last_log_index", 0),
            duplicate(body, "last_log_term", 0),
            duplicate(body, "payload", vote()["payload"]),
        ])

    async def test_append_duplicate_boundaries(self):
        body = raw(append())
        command = append()["payload"]["entries"][0]["command"]
        await self.check_invalid("append", [
            duplicate(body, "index", 1),
            duplicate(body, "term", 1),
            duplicate(body, "type", "BOOK", first="NOOP"),
            duplicate(body, "payload", command["payload"]),
            duplicate(body, "ordering_key", command["ordering_key"]),
            duplicate(body, "logical_timestamp", 5, first=6),
            duplicate(body, "request_id", "wire-book", escaped=True),
            duplicate(body, "leader_commit", 1),
        ])

    async def test_malformed_inbound(self):
        body = raw(vote())
        await self.check_invalid("vote", [
            b'\xff', b'\xef\xbb\xbf' + body, b'null', b'[]', body + b" {}",
            body.replace(b'"lamport":7', b'"lamport":NaN'),
            body.replace(b'"lamport":7', b'"lamport":1e999'),
            body.replace(b'"lamport":7', b'"lamport":"7"'),
            body.replace(b'"term":1', b'"term":1,"extra":0'),
        ])

    async def test_unavailable_precedes_parse(self):
        app = create_app(enable_faults=False)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            self.assertEqual((await client.post("/internal/v1/vote", content=b'\xff')).status_code, 503)


def response_body(kind, positive=True):
    payload = ({"term": 3, "vote_granted": positive} if kind == "vote" else
               {"term": 3, "success": positive, "match_index": 1 if positive else 0,
                "conflict_index": None if positive else 1})
    return raw({"message_id": "reply", "sender_id": "node2", "correlation_id": "sent",
                "lamport": 12, "payload": payload})


class OutboundTests(unittest.IsolatedAsyncioTestCase):
    async def exchange(self, kind, body, *, error=None, status=200, drop=None, positive=True):
        cfg = config("unused.db")
        stamps, observed, calls = [], [], []

        def stamp(payload):
            stamps.append(payload)
            return RpcEnvelope[type(payload)](message_id="sent", sender_id="node1", lamport=5, payload=payload)

        def handler(request):
            calls.append(request)
            return httpx.Response(status, content=body)

        faults = FaultController(cfg)
        if drop:
            faults.configure({"partition_groups": None, "rules": [
                {"peer_id": "node2", "phase": drop, "action": "drop"},
            ]})
        payload = (RequestVote(term=3, candidate_id="node1", last_log_index=0, last_log_term=0)
                   if kind == "vote" else AppendEntries(term=3, leader_id="node1", prev_log_index=0,
                       prev_log_term=0, entries=[], leader_commit=0))
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            transport = PeerTransport(cfg, client, stamp, observed.append, faults=faults)
            if error:
                with self.assertRaises(error):
                    await transport.call("node2", kind, payload)
                self.assertEqual(observed, [])
            else:
                result = await transport.call("node2", kind, payload)
                expected_type = VoteResponse if kind == "vote" else AppendResponse
                self.assertIsInstance(result.payload, expected_type)
                self.assertEqual(result.payload.model_dump(), json.loads(body)["payload"])
                self.assertEqual(result.lamport, 12)
                self.assertEqual(result.sender_id, "node2")
                self.assertEqual(result.correlation_id, "sent")
                self.assertEqual(observed, [result])
                self.assertEqual(result.payload.vote_granted if kind == "vote" else result.payload.success, positive)
        self.assertEqual(stamps, [payload])
        self.assertEqual(len(calls), 0 if drop == "request" else 1)
        if calls:
            self.assertEqual(str(calls[0].url), "http://node2:8000/internal/v1/" + kind)

    async def test_baseline_red_outbound_vote(self):
        await self.exchange("vote", duplicate(response_body("vote"), "vote_granted", True, first=False),
                            error=InvalidResponseError)

    async def test_baseline_red_outbound_append(self):
        await self.exchange("append", duplicate(response_body("append"), "match_index", 1, first=9),
                            error=InvalidResponseError)

    async def test_vote_response_duplicates(self):
        body = response_body("vote")
        for field, value in (("sender_id", "node2"), ("correlation_id", "sent"), ("lamport", 12),
                             ("message_id", "reply"), ("term", 3), ("vote_granted", True)):
            with self.subTest(field=field):
                await self.exchange("vote", duplicate(body, field, value, escaped=True), error=InvalidResponseError)

    async def test_append_response_duplicates_and_malformed(self):
        body = response_body("append")
        for value in (
            duplicate(body, "success", True), duplicate(body, "conflict_index", None),
            duplicate(body, "term", 3), b'\xff', b'\xef\xbb\xbf' + body, body + b"{}",
            b'[]', body.replace(b'"match_index":1', b'"match_index":1e999'),
            body.replace(b'"match_index":1', b'"match_index":NaN'),
        ):
            with self.subTest(body=value):
                await self.exchange("append", value, error=InvalidResponseError)

    async def test_valid_positive_negative_responses(self):
        for kind in ("vote", "append"):
            for positive in (True, False):
                with self.subTest(kind=kind, positive=positive):
                    await self.exchange(kind, response_body(kind, positive), positive=positive)

    async def test_fault_and_http_precedence(self):
        malformed = duplicate(response_body("vote"), "term", 3)
        for drop in ("request", "response"):
            with self.subTest(drop=drop):
                await self.exchange("vote", malformed, error=TransportConnectionError, drop=drop)
        for status in (302, 503):
            with self.subTest(status=status):
                await self.exchange("vote", malformed, error=TransportHTTPError, status=status)
        await self.exchange("vote", malformed, error=InvalidResponseError)

    async def test_identity_and_typed_schema_still_rejected(self):
        body = response_body("vote")
        for bad in (body.replace(b'"node2"', b'"node3"'),
                    body.replace(b'"sent"', b'"wrong"'),
                    body.replace(b'"term":3', b'"term":"3"'),
                    body.replace(b'"term":3', b'"term":3,"extra":0')):
            with self.subTest(body=bad):
                await self.exchange("vote", bad, error=InvalidResponseError)
