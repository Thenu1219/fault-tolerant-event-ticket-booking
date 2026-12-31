"""CL01–CL21: external client contract, routing, timing and observation."""

import asyncio
from datetime import datetime
import json
import time
from uuid import UUID, uuid4

import httpx
import pytest

from client import BookingClient, ClientInputError, parse_nodes, validate_nodes

NODES = {n: f"http://{n}.example:8000" for n in ("a", "b", "c")}
BOOK = {"request_id": " id/雪\n ", "client_id": " client ", "event_id": "event-1", "seat_id": "A01"}
RID = BOOK["request_id"]


def run(coro):
    return asyncio.run(coro)


def book_reply(outcome="CONFIRMED", *, replay=False, index=3, rid=RID):
    status = {"CONFIRMED": 200 if replay else 201, "ID_REUSE": 409,
              "SEAT_ALREADY_BOOKED": 409, "EVENT_NOT_FOUND": 404, "SEAT_NOT_FOUND": 404}[outcome]
    body = {"request_id": rid, "outcome": outcome, "applied_index": index,
            "original_applied_index": 1 if replay or outcome == "ID_REUSE" else index,
            "replayed": replay}
    if outcome == "CONFIRMED":
        body["booking_id"] = rid
    return httpx.Response(status, json=body)


def rejection(code="NOT_LEADER", *, hint=None, rid=RID, operation="book", target=None):
    status = {"NOT_LEADER": 503, "QUEUE_FULL": 503, "NODE_UNAVAILABLE": 503,
              "OUTCOME_UNKNOWN": 504, "INTERNAL_ERROR": 500, "INVALID_REQUEST": 422}[code]
    body = {"code": code, "retryable": status != 422}
    if status != 422 and operation != "events":
        body["request_id"] = rid if operation == "book" else str(uuid4())
        if operation == "lookup":
            body["target_request_id"] = target
        if code == "INTERNAL_ERROR":
            body["outcome_unknown"] = True
        if code == "NOT_LEADER":
            body["leader_id"] = hint
    return httpx.Response(status, json=body)


def seat_reply(target="event-1", *, present=True):
    return httpx.Response(200 if present else 404, json={
        "event_id": target, "seats": [{"seat_id": "A01", "available": False}] if present else [],
        "outcome": "OK" if present else "EVENT_NOT_FOUND", "applied_index": 4,
        "invocation_id": str(uuid4()),
    })


def lookup_reply(target=RID, outcome="CONFIRMED"):
    absent = outcome == "REQUEST_NOT_FOUND"
    data = {"request_id": target, "outcome": outcome, "applied_index": 4,
            "invocation_id": str(uuid4()), "original_applied_index": None if absent else 2}
    if outcome == "CONFIRMED":
        data["booking_id"] = target
    return httpx.Response(404 if absent else 200, json=data)


def exercise(replies, operation="book", *, target=RID, budget=1.5, start=None):
    calls, records = [], []
    async def handler(request):
        calls.append(request)
        index = min(len(calls) - 1, len(replies) - 1)
        reply = replies[index]
        if isinstance(reply, type) and issubclass(reply, httpx.RequestError):
            raise reply("untrusted details", request=request)
        return reply
    async def task():
        async with BookingClient(NODES, transport=httpx.MockTransport(handler), observer=records.append) as c:
            options = {"budget": budget, "start_node": start}
            if operation == "book":
                return await c.book(BOOK, **options)
            if operation == "events":
                return await c.events(**options)
            return await getattr(c, operation)(target, **options)
    return run(task()), calls, records


def test_cl01_canonical_map():
    actual = parse_nodes('{" a ":"HTTP://LOCALHOST:80/","b":"https://EXAMPLE.com:443/","c":"http://[0:0:0:0:0:0:0:1]:8003/"}')
    assert actual == {" a ": "http://localhost", "b": "https://example.com", "c": "http://[::1]:8003"}
    five = {**NODES, "d": "http://127.0.0.1", "e": "https://localhost:444"}
    assert validate_nodes(five) == five
    result, calls, _ = exercise([book_reply()], start="c")
    assert result.contacted_node == "c" and calls[0].url.host == "c.example"


@pytest.mark.parametrize("raw", [None, "", "{", "[]", "null", "42", '{"a":1,"a":2,"b":3,"c":4}',
                                  '{"a":NaN,"b":1,"c":2}', '{"a":1e400,"b":1,"c":2}'])
def test_cl02_bad_json(raw):
    with pytest.raises(ClientInputError):
        parse_nodes(raw)


@pytest.mark.parametrize("url", [
    3, None, True, "", "ftp://x", "http://", "http://u:p@x", "http://x?",
    "http://x#", "http://x/.", "http://x/..", "http://x//", "http://x/path",
    "http://x/%2e", "http://x\\y", "http:// x", "http://x\n", " http://x",
    "http://x:", "http://x:0", "http://x:65536", "http://x:-1", "http://x:abc",
    "http://[::1", "http://::1", "http://[example.com]", "http://[::1]junk",
    "http://x..", "http://x_y", "http://-x", "http://999.1.2.3", "http://%78",
    "http://a.example:8000/", "http://\ud800",
])
def test_cl02_bad_endpoints(url):
    with pytest.raises(ClientInputError):
        validate_nodes({**NODES, "c": url})


@pytest.mark.parametrize("nodes", [{}, {"a": "http://x"}, {**NODES, "d": "http://d"},
                                   {**NODES, "": "http://d", "e": "http://e"},
                                   {**NODES, 1: "http://d", "e": "http://e"},
                                   {"\ud800": "http://x", "b": "http://y", "c": "http://z"},
                                   {"a": "http://X", "b": "http://x:80/", "c": "http://z"}])
def test_cl02_bad_membership(nodes):
    with pytest.raises(ClientInputError):
        validate_nodes(nodes)


def test_cl03_owned_payload_and_map():
    nodes, payload, seen, records = dict(NODES), dict(BOOK), [], []
    async def handler(request):
        seen.append((request.url.host, json.loads(request.content)))
        nodes["b"] = "http://wrong"
        payload["seat_id"] = "other"
        return rejection(hint="b") if len(seen) == 1 else book_reply()
    def observer(record):
        records.append(json.loads(json.dumps(record)))
        if "payload" in record:
            record["payload"]["request_id"] = "bad"
    async def task():
        async with BookingClient(nodes, observer=observer, transport=httpx.MockTransport(handler)) as c:
            return await c.book(payload)
    result = run(task())
    assert seen == [("a.example", BOOK), ("b.example", BOOK)]
    assert result.payload == BOOK and records[0]["payload"] == BOOK


@pytest.mark.parametrize("changes", [{"seat_id": ""}, {"seat_id": " "}, {"request_id": None},
                                     {"client_id": 1}, {"event_id": "\ud800"}, {"extra": "x"}])
def test_cl03_bad_payload(changes):
    async def task():
        async with BookingClient(NODES, transport=httpx.MockTransport(lambda r: pytest.fail("sent"))) as c:
            with pytest.raises(ClientInputError):
                await c.book({**BOOK, **changes})
    run(task())


@pytest.mark.parametrize("target", [".", "..", "a/b", "%2E", "a?b#c", " 雪 ", "x%2Fy", "/"])
@pytest.mark.parametrize("operation", ["seats", "lookup"])
def test_cl05_raw_and_decoded_path(target, operation):
    # ASGI transport exposes the exact raw path and decoded ASGI target.
    from urllib.parse import unquote
    seen = []
    async def app(scope, receive, send):
        raw = scope["raw_path"].decode()
        prefix, suffix = ("/api/v1/events/", "/seats") if operation == "seats" else ("/api/v1/requests/", "")
        assert raw.startswith(prefix) and raw.endswith(suffix)
        encoded = raw[len(prefix):len(raw)-len(suffix) if suffix else None]
        assert "/" not in encoded and unquote(encoded) == target
        assert scope["path"] == prefix + target + suffix and not scope["query_string"]
        assert scope["method"] == "GET" and not (await receive())["body"]
        seen.append(encoded)
        reply = seat_reply(target) if operation == "seats" else lookup_reply(target)
        await send({"type": "http.response.start", "status": reply.status_code,
                    "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": reply.content})
    async def task():
        async with BookingClient(NODES, transport=httpx.ASGITransport(app=app)) as c:
            return await getattr(c, operation)(target)
    assert run(task()).category == "DEFINITIVE"
    assert seen


@pytest.mark.parametrize("outcome,replay", [("CONFIRMED", False), ("CONFIRMED", True),
    ("SEAT_ALREADY_BOOKED", False), ("SEAT_ALREADY_BOOKED", True), ("ID_REUSE", False),
    ("EVENT_NOT_FOUND", False), ("EVENT_NOT_FOUND", True),
    ("SEAT_NOT_FOUND", False), ("SEAT_NOT_FOUND", True)])
def test_cl06_cl07_terminal_book(outcome, replay):
    response = book_reply(outcome, replay=replay)
    result, calls, records = exercise([response])
    assert result.category == "DEFINITIVE" and result.outcome == outcome
    assert result.response == response.json() and result.status == response.status_code
    assert len(calls) == 1 and calls[0].method == "POST"
    assert calls[0].url.path == "/api/v1/bookings" and json.loads(calls[0].content) == BOOK
    assert records[-1]["response"] == result.response


@pytest.mark.parametrize("op,target,response", [
    ("events", None, httpx.Response(200, json={"events":[{"event_id":"event-1","name":"Demo Event"}]})),
    ("seats", "event-1", seat_reply()), ("seats", "missing", seat_reply("missing", present=False)),
    *[("lookup", RID, lookup_reply(outcome=x)) for x in
      ("CONFIRMED", "SEAT_ALREADY_BOOKED", "EVENT_NOT_FOUND", "SEAT_NOT_FOUND", "REQUEST_NOT_FOUND")],
])
def test_cl08_read_results(op, target, response):
    result, calls, _ = exercise([response], op, target=target)
    assert result.category == "DEFINITIVE" and result.response == response.json()
    assert calls[0].method == "GET" and not calls[0].content and len(calls) == 1


@pytest.mark.parametrize("mutation", [
    {"request_id":"wrong"}, {"booking_id":"wrong"}, {"outcome":"OK"},
    {"applied_index":True}, {"applied_index":0}, {"original_applied_index":4},
    {"original_applied_index":False}, {"replayed":True}, {"replayed":1},
    {"extra":1}, {"booking_id":None},
])
def test_cl09_malformed_book(mutation):
    body = {**book_reply().json(), **mutation}
    result, calls, _ = exercise([httpx.Response(201,json=body), book_reply(replay=True)])
    assert result.response["replayed"] and len(calls) == 2


@pytest.mark.parametrize("body,headers,status", [
    (b'{"request_id":"x","request_id":"y"}', {}, 201), (b'\xff', {}, 201),
    (b'[]', {}, 201), (b'{"x":NaN}', {}, 201), (b'{"x":1e400}', {}, 201),
    (b'{"x":{"a":1,"a":2}}', {}, 201),
    (book_reply().content, {"content-type":"text/html"}, 201),
    (book_reply().content, {}, 202), (book_reply().content, {}, 302),
    (b'{}', {}, 404), (b'{}', {}, 409), (b'{}', {}, 422),
])
def test_cl09_cl10_bad_wire(body, headers, status):
    response = httpx.Response(status, content=body, headers={"content-type":"application/json", **headers})
    result, calls, records = exercise([response, book_reply()])
    assert result.category == "DEFINITIVE" and len(calls) == 2
    assert records[1]["error"] == "INVALID_RESPONSE" and "outcome" not in records[1]


@pytest.mark.parametrize("mutation", [{"event_id":"wrong"}, {"invocation_id":"invalid"},
    {"applied_index":True}, {"seats":[{"seat_id":"A","available":1}]},
    {"seats":[{"seat_id":"A","available":True}]*2}, {"seats":[{"seat_id":"A","available":True,"extra":1}]}])
def test_cl09_bad_seats(mutation):
    good = seat_reply()
    result, calls, _ = exercise([httpx.Response(200,json={**good.json(), **mutation}), good],
                                 "seats", target="event-1")
    assert result.response == good.json() and len(calls) == 2


@pytest.mark.parametrize("mutation", [{"request_id":"wrong"}, {"invocation_id":str(UUID(int=0))},
    {"original_applied_index":4}, {"original_applied_index":None}, {"replayed":False},
    {"outcome":"ID_REUSE"}, {"booking_id":"wrong"}])
def test_cl09_bad_lookup(mutation):
    good = lookup_reply()
    result, calls, _ = exercise([httpx.Response(200,json={**good.json(), **mutation}), good],"lookup")
    assert result.response == good.json() and len(calls) == 2


@pytest.mark.parametrize("first,category", [(None,"INVALID_REQUEST"),
    (rejection("QUEUE_FULL"),"INVALID_REQUEST"), (rejection("OUTCOME_UNKNOWN"),"OUTCOME_UNKNOWN"),
    (httpx.ReadError,"OUTCOME_UNKNOWN"), (httpx.Response(404,json={}),"OUTCOME_UNKNOWN")])
def test_cl10_input_rejection_preserves_uncertainty(first, category):
    result, calls, _ = exercise(([first] if first is not None else []) + [rejection("INVALID_REQUEST")])
    assert result.category == category and len(calls) == (1 if first is None else 2)


@pytest.mark.parametrize("hint,rid,expected,reason", [
    ("c",RID,"c.example","accepted"), (None,RID,"b.example","null"),
    ("a",RID,"b.example","self"), ("https://evil.invalid",RID,"b.example","unknown"),
    ("c","wrong","b.example","not_supplied"), (5,RID,"b.example","not_supplied"),
])
def test_cl11_hint_validation(hint, rid, expected, reason):
    result, calls, records = exercise([rejection(hint=hint,rid=rid),book_reply()])
    assert result.category == "DEFINITIVE" and calls[1].url.host == expected
    assert records[1]["hint_reason"] == reason


def test_cl12_round_rotation():
    result, calls, records = exercise([rejection(hint="b"), rejection(hint="a"),
                                       rejection(hint="b"), rejection(hint="b"), book_reply()],
                                      budget=2)
    assert result.category == "DEFINITIVE"
    assert [r.url.host for r in calls] == ["a.example","b.example","c.example","a.example","b.example"]
    assert records[2]["hint_reason"] == "already_tried"


def test_cl13_no_redirect_or_proxy(monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", "http://bad.invalid:666")
    monkeypatch.setenv("HTTPS_PROXY", "http://bad.invalid:666")
    result, calls, _ = exercise([httpx.Response(307,headers={"location":"http://bad.invalid"}),
                                  book_reply()])
    assert result.category == "DEFINITIVE" and [r.url.host for r in calls] == ["a.example","b.example"]
    async def task():
        async with BookingClient(NODES) as c:
            assert not c._http.trust_env and not c._http.follow_redirects
    run(task())


@pytest.mark.parametrize("failure", [rejection("QUEUE_FULL"), rejection("NODE_UNAVAILABLE"),
    rejection("OUTCOME_UNKNOWN"), rejection("INTERNAL_ERROR"), httpx.ConnectError,
    httpx.ReadError, httpx.WriteError, httpx.ConnectTimeout, httpx.ReadTimeout, httpx.WriteTimeout])
def test_cl14_cl15_retry_exact_identity(failure):
    result, calls, records = exercise([failure,book_reply(replay=True)])
    assert result.category == "DEFINITIVE" and result.response["original_applied_index"] == 1
    assert [json.loads(r.content) for r in calls] == [BOOK, BOOK]
    assert len([r for r in records if r["record_type"] == "operation_result"]) == 1


@pytest.mark.parametrize("budget", [True,False,0,-1,10.01,float("nan"),float("inf"),"1",None])
def test_cl16_bad_budget(budget):
    async def task():
        async with BookingClient(NODES, transport=httpx.MockTransport(lambda r: pytest.fail("sent"))) as c:
            with pytest.raises(ClientInputError):
                await c.book(BOOK,budget=budget)
    run(task())


def test_cl16_observer_consumes_deadline():
    def observer(record):
        if record["record_type"] == "operation_start":
            time.sleep(.05)
    async def task():
        async with BookingClient(NODES, observer=observer, transport=httpx.MockTransport(lambda r: pytest.fail("sent"))) as c:
            return await c.book(BOOK,budget=.02)
    result = run(task())
    assert result.category == "OUTCOME_UNKNOWN" and result.attempt_count == 0


def test_cl17_real_outer_deadline():
    cancelled = []
    async def handler(request):
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(True)
    async def task():
        async with BookingClient(NODES,transport=httpx.MockTransport(handler)) as c:
            return await c.book(BOOK,budget=.12)
    result = run(task())
    assert cancelled == [True] and result.category == "OUTCOME_UNKNOWN"
    assert result.last_error == "TIMEOUT" and 90 <= result.elapsed_ms < 1500


def test_cl17_attempt_cap_then_retry():
    seen = []
    async def handler(request):
        seen.append(request)
        if len(seen) == 1:
            await asyncio.Event().wait()
        return book_reply()
    async def task():
        async with BookingClient(NODES,transport=httpx.MockTransport(handler)) as c:
            return await c.book(BOOK,budget=5)
    result = run(task())
    assert result.category == "DEFINITIVE" and len(seen) == 2
    assert 2950 <= result.elapsed_ms < 5000
    assert seen[0].extensions["timeout"]["read"] <= 3


@pytest.mark.parametrize("op,category", [("book","OUTCOME_UNKNOWN"),("seats","UNAVAILABLE"),
                                         ("lookup","UNAVAILABLE"),("events","UNAVAILABLE")])
def test_cl18_exhaustion(op, category):
    result, calls, records = exercise([httpx.ConnectError],op,budget=.36)
    assert result.category == category and result.response is None and result.outcome is None
    assert result.last_error == "ConnectError" and 2 <= len(calls) <= 3
    attempts = [r for r in records if r["record_type"] == "attempt"]
    assert [r["attempt_number"] for r in attempts] == list(range(1,len(calls)+1))
    assert result.elapsed_ms >= 330
    assert result.payload == BOOK if op == "book" else result.payload is None


@pytest.mark.parametrize("op,category", [
    ("book", "OUTCOME_UNKNOWN"), ("seats", "UNAVAILABLE"),
    ("lookup", "UNAVAILABLE"), ("events", "UNAVAILABLE"),
])
@pytest.mark.parametrize("budget,expected_times", [
    (.36, [0, .1, .3]),
    (1.8, [0, .1, .3, .7, 1.2, 1.7]),
])
@pytest.mark.parametrize("early_wake", [False, True])
def test_cl18_monotonic_backoff_with_early_timer_wake(
    monkeypatch, op, category, budget, expected_times, early_wake
):
    """An early event-loop wake cannot shorten backoff or enable a fourth short-budget attempt."""
    async def task():
        loop = asyncio.get_running_loop()
        now = 0.0
        calls, times, records = [], [], []

        async def sleep(seconds):
            nonlocal now
            assert seconds > 0
            # Model timer granularity: a scheduled delay may complete early.
            # Short residual waits advance to their target to ensure progress.
            now += seconds - .01 if early_wake and seconds > .02 else seconds

        async def handler(request):
            calls.append(request)
            times.append(now)
            raise httpx.ConnectError("unavailable", request=request)

        with monkeypatch.context() as patch:
            patch.setattr(loop, "time", lambda: now)
            patch.setattr(asyncio, "sleep", sleep)
            async with BookingClient(
                NODES, transport=httpx.MockTransport(handler), observer=records.append
            ) as client:
                if op == "book":
                    result = await client.book(BOOK, budget=budget)
                elif op == "events":
                    result = await client.events(budget=budget)
                else:
                    result = await getattr(client, op)(RID, budget=budget)
        assert result.category == category
        assert result.response is None and result.outcome is None
        assert result.last_error == "ConnectError"
        assert times == pytest.approx(expected_times)
        assert all(t < budget for t in times)
        assert result.elapsed_ms == pytest.approx(budget * 1000)
        assert result.attempt_count == len(expected_times) == len(calls)
        assert [r.url.host for r in calls] == [
            f"{'abc'[i % 3]}.example" for i in range(len(expected_times))
        ]
        attempts = [r for r in records if r["record_type"] == "attempt"]
        assert [r["attempt_number"] for r in attempts] == list(range(1, len(calls) + 1))
        assert len([r for r in records if r["record_type"] == "operation_result"]) == 1
        if op == "book":
            assert all(json.loads(r.content) == BOOK for r in calls)

    run(task())


@pytest.mark.parametrize("during", ["request","backoff"])
def test_cl19_cancel(during):
    async def task():
        reached, records, calls = asyncio.Event(), [], []
        async def handler(request):
            calls.append(request)
            if during == "request":
                reached.set()
                await asyncio.Event().wait()
            return rejection()
        def observer(record):
            records.append(record)
            if during == "backoff" and record["record_type"] == "attempt":
                reached.set()
        async with BookingClient(NODES,observer=observer,transport=httpx.MockTransport(handler)) as c:
            pending = asyncio.create_task(c.book(BOOK))
            await reached.wait()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            await asyncio.sleep(.15)
        assert len(calls) == 1 and records[0]["payload"] == BOOK
        assert records[-1]["cancelled"] and records[-1]["category"] == "OUTCOME_UNKNOWN"
    run(task())


def test_cl20_concurrent_independent():
    async def task():
        records, requests = [], []
        async def handler(request):
            data = json.loads(request.content)
            requests.append(data)
            await asyncio.sleep(.01)
            return book_reply(rid=data["request_id"])
        async with BookingClient(NODES,observer=records.append,transport=httpx.MockTransport(handler)) as c:
            results = await asyncio.gather(c.book(BOOK,start_node="b"),
                c.book({**BOOK,"request_id":"second"},start_node="c"),c.book(BOOK))
        assert len({r.operation_id for r in results}) == 3
        assert [r.contacted_node for r in results] == ["b","c","a"]
        assert all(r.attempt_count == 1 for r in results)
        assert len(requests) == 3 and len(records) == 9
    run(task())


def test_cl20_fresh_read():
    async def task():
        calls = []
        def handler(request):
            reply = seat_reply()
            calls.append(reply.json())
            return reply
        async with BookingClient(NODES,transport=httpx.MockTransport(handler)) as c:
            a,b = await c.seats("event-1"), await c.seats("event-1")
        assert a.response != b.response and [a.response,b.response] == calls
    run(task())


def test_cl21_observations_and_logging_failure():
    result, _, records = exercise([rejection(hint="c"),book_reply()])
    assert len({r["operation_id"] for r in records}) == 1
    assert UUID(result.operation_id).version == 4
    for record in records:
        for key,value in record.items():
            if key.endswith("_utc"):
                assert datetime.fromisoformat(value).utcoffset().total_seconds() == 0
            if key.endswith("elapsed_ms"):
                assert value >= 0
        assert "lamport" not in record and "term" not in record
    async def task():
        calls = []
        def handler(request):
            calls.append(request)
            return book_reply()
        def observer(record):
            if record["record_type"] == "operation_result":
                raise OSError("logger failed")
        async with BookingClient(NODES,observer=observer,transport=httpx.MockTransport(handler)) as c:
            with pytest.raises(OSError):
                await c.book(BOOK)
        assert len(calls) == 1
    run(task())
