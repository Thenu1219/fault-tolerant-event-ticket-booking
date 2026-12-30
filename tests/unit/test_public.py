"""PA13–PA34: public ASGI contract and actual runtime admission boundary."""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest

from src.common.schemas import Command, CommandType
from src.config import NodeConfig
from src.consensus.proposal import NotLeaderError, ProposalOutcomeUnknown
from src.main import create_app
from src.node import NodeUnavailable
from src.ordering.queue import QueueFullError
from src.replication.state_machine import AppliedResult

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


PAYLOAD = {"request_id": "r", "client_id": "c", "event_id": "event-1", "seat_id": "A01"}
BASE = "/api/v1"


class FakeRuntime:
    """Pure adapter seam; no fake protocol mounted in production."""

    def __init__(self):
        self.config = SimpleNamespace(node_id="node1", cluster_members={"node1": "x", "node2": "y"})
        self.calls = []
        self.error = None
        self.outcome = "CONFIRMED"
        self.replayed = False
        self.transform = lambda result: result
        self.result = None

    def check_available(self):
        if self.error:
            raise self.error

    async def submit(self, command, *, timeout):
        self.calls.append((command, timeout))
        if self.error:
            raise self.error
        rid = command.payload["request_id"]
        code = self.outcome
        if command.type == CommandType.READ_SEATS:
            data = {"event_id": command.payload["event_id"],
                    "seats": [] if code == "EVENT_NOT_FOUND" else [
                        {"seat_id": "Z", "available": False}, {"seat_id": "A", "available": True}]}
            original = 12
        else:
            target = command.payload.get("target_request_id", rid)
            data = {"request_id": target, "outcome": code}
            if code == "CONFIRMED":
                data["booking_id"] = target
            original = 3 if self.replayed or code == "ID_REUSE" or (
                command.type == CommandType.READ_REQUEST and code != "REQUEST_NOT_FOUND"
            ) else 12
        self.result = AppliedResult(12, 2, rid, code, data, original, self.replayed)
        return self.transform(self.result)


@pytest.fixture
async def seam():
    app = create_app()
    runtime = FakeRuntime()
    app.state.runtime = runtime
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        yield app, runtime, client


def check(response, status):
    assert response.status_code == status, response.text
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["content-type"].startswith("application/json")
    return response.json()


async def test_pa13_pa14_pa34_catalog_routes_docs(seam):
    app, runtime, client = seam
    assert check(await client.get(BASE + "/events"), 200) == {
        "events": [{"event_id": "event-1", "name": "Demo Event"}]}
    assert runtime.calls == []
    spec = (await client.get("/openapi.json")).json()["paths"]
    assert set(spec) == {"/health", "/cluster/status", "/internal/v1/vote",
                        "/internal/v1/append", BASE + "/events",
                        BASE + "/events/{event_id}/seats", BASE + "/bookings",
                        BASE + "/requests/{request_id}"}
    body = spec[BASE + "/bookings"]["post"]["requestBody"]["content"]["application/json"]["schema"]
    assert set(body["required"]) == set(PAYLOAD) and body["additionalProperties"] is False
    assert set(spec[BASE + "/bookings"]["post"]["responses"]) >= {"201", "200", "409", "404", "422", "503", "504", "500"}
    assert (await client.get("/health")).json() == {"status": "ok"}
    app.state.runtime = None
    assert check(await client.get(BASE + "/events"), 503)["code"] == "NODE_UNAVAILABLE"


@pytest.mark.parametrize("raw", [
    b"", b"{", b"null", b"[]", b"{}", b'{"request_id":"r","request_id":"s"}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":"A01","term":1}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":NaN}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":Infinity}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":"\xff"}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":"\\ud800"}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":"A01","ordering_key":null}',
    b'{"request_id":"r","client_id":"c","event_id":"event-1","seat_id":"A01","seat_id":"A02"}',
])
async def test_pa15_malformed_body(seam, raw):
    _, runtime, client = seam
    assert check(await client.post(BASE + "/bookings", content=raw,
                                   headers={"Content-Type": "application/json"}), 422) == {
        "code": "INVALID_REQUEST", "retryable": False}
    assert not runtime.calls


@pytest.mark.parametrize("media", ["text/plain", "application/json; charset=utf-16", "application/jsonp"])
async def test_pa15_invalid_media(seam, media):
    _, runtime, client = seam
    response = await client.post(BASE + "/bookings", json=PAYLOAD, headers={"Content-Type": media})
    assert check(response, 422)["code"] == "INVALID_REQUEST"
    assert not runtime.calls


@pytest.mark.parametrize("field", list(PAYLOAD))
@pytest.mark.parametrize("bad", [None, True, 12, "", " ", "\u2003"])
async def test_pa17_invalid_id(seam, field, bad):
    _, runtime, client = seam
    assert check(await client.post(BASE + "/bookings", json={**PAYLOAD, field: bad}), 422)["code"] == "INVALID_REQUEST"
    assert not runtime.calls


@pytest.mark.parametrize("path", ["/requests/%20", "/requests/%FF", "/events/%E2%80%83/seats", "/events/%FF/seats"])
async def test_pa17_invalid_path(seam, path):
    _, runtime, client = seam
    assert check(await client.get(BASE + path), 422)["code"] == "INVALID_REQUEST"
    assert not runtime.calls


@pytest.mark.parametrize("code,replayed,status", [
    ("CONFIRMED", False, 201), ("CONFIRMED", True, 200),
    ("SEAT_ALREADY_BOOKED", False, 409), ("SEAT_ALREADY_BOOKED", True, 409),
    ("ID_REUSE", False, 409), ("EVENT_NOT_FOUND", False, 404),
    ("EVENT_NOT_FOUND", True, 404), ("SEAT_NOT_FOUND", False, 404), ("SEAT_NOT_FOUND", True, 404),
])
async def test_pa18_pa23_booking_mapping(seam, code, replayed, status):
    _, runtime, client = seam
    runtime.outcome, runtime.replayed = code, replayed
    payload = {**PAYLOAD, "request_id": "  R/雪 "}
    response = await client.post(BASE + "/bookings", json=payload,
                                 headers={"Content-Type": "application/json; charset=utf-8"})
    body = check(response, status)
    command, timeout = runtime.calls[0]
    assert len(runtime.calls) == 1 and timeout == 3.0
    assert command.type == CommandType.BOOK and command.ordering_key is None
    assert command.payload == payload
    assert body == {**runtime.result.result_data, "applied_index": 12,
                    "original_applied_index": runtime.result.original_applied_index, "replayed": replayed}
    assert "applied_index" not in runtime.result.result_data


@pytest.mark.parametrize("code,status", [("OK", 200), ("EVENT_NOT_FOUND", 404)])
async def test_pa16_pa24_pa25_seat_reads(seam, code, status):
    _, runtime, client = seam
    runtime.outcome = code
    bodies = [check(await client.get(BASE + "/events/%20%C3%84%2F%E9%9B%AA%20/seats"), status) for _ in range(2)]
    assert bodies[0]["invocation_id"] != bodies[1]["invocation_id"]
    for body, (command, timeout) in zip(bodies, runtime.calls, strict=True):
        assert command.type == CommandType.READ_SEATS and command.ordering_key is None
        assert command.payload == {"request_id": body["invocation_id"], "event_id": " Ä/雪 "}
        assert UUID(body["invocation_id"]).version == 4 and timeout == 3.0
        assert body == {**runtime.result.result_data, "outcome": code,
                        "applied_index": 12, "invocation_id": body["invocation_id"]}


@pytest.mark.parametrize("code", ["CONFIRMED", "SEAT_ALREADY_BOOKED", "EVENT_NOT_FOUND", "SEAT_NOT_FOUND", "REQUEST_NOT_FOUND"])
async def test_pa26_pa28_lookup(seam, code):
    _, runtime, client = seam
    runtime.outcome = code
    absent = code == "REQUEST_NOT_FOUND"
    body = check(await client.get(BASE + "/requests/%20R%2F%E9%9B%AA%20"), 404 if absent else 200)
    command, timeout = runtime.calls[0]
    assert timeout == 3.0 and command.type == CommandType.READ_REQUEST
    assert command.payload == {"request_id": body["invocation_id"], "target_request_id": " R/雪 "}
    assert UUID(body["invocation_id"]).version == 4
    assert body == {**runtime.result.result_data, "invocation_id": body["invocation_id"],
                    "applied_index": 12, "original_applied_index": None if absent else 3}


@pytest.mark.parametrize("changes", [
    None, {"log_index": True}, {"log_term": 0}, {"request_id": "wrong"}, {"outcome_code": "OK"},
    {"original_applied_index": 13}, {"original_applied_index": 3}, {"replayed": 1},
    {"result_data": {"request_id": "r", "outcome": "CONFIRMED"}},
    {"result_data": {"request_id": "r", "outcome": "CONFIRMED", "booking_id": "wrong"}},
])
async def test_pa29_bad_result(seam, changes):
    _, runtime, client = seam
    runtime.transform = lambda r: None if changes is None else replace(r, **changes)
    assert check(await client.post(BASE + "/bookings", json=PAYLOAD), 500) == {
        "code": "INTERNAL_ERROR", "retryable": True, "outcome_unknown": True, "request_id": "r"}
    assert len(runtime.calls) == 1


@pytest.mark.parametrize("error,status,code,hint", [
    (NotLeaderError("node2"), 503, "NOT_LEADER", "node2"),
    (NotLeaderError("node1"), 503, "NOT_LEADER", None),
    (NotLeaderError("unknown"), 503, "NOT_LEADER", None),
    (NotLeaderError(None), 503, "NOT_LEADER", None),
    (QueueFullError("private"), 503, "QUEUE_FULL", None),
    (NodeUnavailable("private"), 503, "NODE_UNAVAILABLE", None),
    (ProposalOutcomeUnknown("private", "private"), 504, "OUTCOME_UNKNOWN", None),
    (ValueError("private"), 500, "INTERNAL_ERROR", None),
])
async def test_pa30_pa33_typed_errors(seam, error, status, code, hint):
    _, runtime, client = seam
    runtime.error = error
    response = await client.get(BASE + "/requests/r")
    body = check(response, status)
    expected = {"code": code, "retryable": True, "request_id": runtime.calls[0][0].payload["request_id"],
                "target_request_id": "r"}
    if code == "NOT_LEADER":
        expected["leader_id"] = hint
    if status == 500:
        expected["outcome_unknown"] = True
    assert body == expected and "location" not in response.headers
    assert len(runtime.calls) == 1


async def test_pa33_cancellation(seam):
    _, runtime, client = seam
    runtime.error = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await client.post(BASE + "/bookings", json=PAYLOAD)
    assert len(runtime.calls) == 1


async def test_pa07_pa12_pa14_real_lifespan_invalid_no_mutation(tmp_path):
    config = NodeConfig(node_id="node1", cluster_members={
        f"node{i}": f"http://127.0.0.1:{8100+i}" for i in range(1, 4)},
        db_path=tmp_path / "node.sqlite3", heartbeat_interval_ms=30000,
        election_timeout_min_ms=60000, election_timeout_max_ms=61000)
    app = create_app(config)
    async with app.router.lifespan_context(app):
        runtime = app.state.runtime
        before = await runtime.status()
        with pytest.raises(ValueError):
            await runtime.submit(Command(type=CommandType.BOOK, payload={**PAYLOAD, "event_id": " "}))
        assert (await runtime.status()) == before
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert check(await client.post(BASE + "/bookings", json={**PAYLOAD, "client_id": " "}), 422)["code"] == "INVALID_REQUEST"
            assert check(await client.get(BASE + "/events"), 200)["events"]
            after = await runtime.status()
            assert before == after
            assert check(await client.post(BASE + "/bookings", json=PAYLOAD), 503)["code"] == "NOT_LEADER"
            assert (await runtime.status()) == before
    assert app.state.runtime is None

@pytest.mark.parametrize("path,code,changes", [
    ("/events/event-1/seats", "OK", {"replayed": True}),
    ("/events/event-1/seats", "OK", {"result_data": {"event_id": "event-1", "seats": [{"seat_id": "A01", "available": 1}]}}),
    ("/events/event-1/seats", "OK", {"result_data": {"event_id": "wrong", "seats": []}}),
    ("/requests/r", "CONFIRMED", {"original_applied_index": 12}),
    ("/requests/r", "CONFIRMED", {"result_data": {"request_id": "wrong", "outcome": "CONFIRMED", "booking_id": "r"}}),
    ("/requests/r", "REQUEST_NOT_FOUND", {"original_applied_index": 3}),
])
async def test_pa29_invalid_read_result(seam, path, code, changes):
    _, runtime, client = seam
    runtime.outcome = code
    runtime.transform = lambda r: replace(r, **changes)
    body = check(await client.get(BASE + path), 500)
    assert body["code"] == "INTERNAL_ERROR" and body["outcome_unknown"] is True


async def test_pa31_unavailable_and_catalog_failure(seam):
    app, runtime, client = seam
    runtime.error = NodeUnavailable("private")
    assert check(await client.get(BASE + "/events"), 503) == {"code": "NODE_UNAVAILABLE", "retryable": True}
    runtime.error = ValueError("private")
    assert check(await client.get(BASE + "/events"), 500) == {"code": "INTERNAL_ERROR", "retryable": True}
    app.state.runtime = None
    assert check(await client.post(BASE + "/bookings", json=PAYLOAD), 503) == {
        "code": "NODE_UNAVAILABLE", "retryable": True, "request_id": "r"}
    assert runtime.calls == []
