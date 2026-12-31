"""Bounded client-side discovery. Commitment and business decisions remain server-owned."""

import asyncio
from collections.abc import Callable, Mapping
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import ipaddress
import json
import math
import re
from urllib.parse import quote, urlsplit
from uuid import UUID, uuid4

import httpx

BOOK_FIELDS = {"request_id", "client_id", "event_id", "seat_id"}
BOOK_CODES = {"CONFIRMED": 201, "SEAT_ALREADY_BOOKED": 409, "ID_REUSE": 409,
              "EVENT_NOT_FOUND": 404, "SEAT_NOT_FOUND": 404}
STORED_CODES = BOOK_CODES.keys() - {"ID_REUSE"}
ERROR_CODES = {503: {"NOT_LEADER", "QUEUE_FULL", "NODE_UNAVAILABLE"},
               504: {"OUTCOME_UNKNOWN"}, 500: {"INTERNAL_ERROR"}}


class ClientInputError(ValueError):
    """Invalid local configuration or operation input; no request has been sent."""


def _string(value):
    if type(value) is not str or not value.strip():
        return False
    try:
        value.encode("utf-8")
    except UnicodeError:
        return False
    return True


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON member")
        result[key] = value
    return result


def _constant(value):
    raise ValueError("Nonfinite JSON constant")


def _float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Nonfinite JSON number")
    return number


def _json(raw):
    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant,
                      parse_float=_float)


def _origin(raw):
    if not _string(raw) or any(c.isspace() or ord(c) < 32 or ord(c) == 127
                               or c in "\\?#" for c in raw):
        raise ClientInputError("Expected a root HTTP(S) URL")
    try:
        url = urlsplit(raw)
        if url.scheme not in ("http", "https") or url.path not in ("", "/"):
            raise ValueError()
        authority = url.netloc
        if "@" in authority or "%" in authority:
            raise ValueError()
        if authority.startswith("["):
            match = re.fullmatch(r"\[([^\]]+)\](?::([0-9]+))?", authority)
            if not match:
                raise ValueError()
            host = "[" + ipaddress.IPv6Address(match[1]).compressed + "]"
        else:
            match = re.fullmatch(r"([^:\[\]]+)(?::([0-9]+))?", authority)
            if not match:
                raise ValueError()
            host = match[1].encode("idna").decode("ascii").lower().removesuffix(".")
            # Reject ambiguous numeric host spellings and invalid dotted IPv4.
            if re.fullmatch(r"[0-9.]+", host):
                host = str(ipaddress.IPv4Address(host))
            elif (len(host) > 253 or not all(re.fullmatch(
                    r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                    for label in host.split("."))):
                raise ValueError()
        port = url.port
        if port is not None and not 1 <= port <= 65535:
            raise ValueError()
        default = 80 if url.scheme == "http" else 443
        return f"{url.scheme}://{host}" + (f":{port}" if port not in (None, default) else "")
    except (ValueError, UnicodeError):
        raise ClientInputError("Invalid root HTTP(S) endpoint") from None


def validate_nodes(nodes: Mapping[str, str]) -> dict[str, str]:
    if not isinstance(nodes, Mapping):
        raise ClientInputError("Expected a node ID to URL mapping")
    snapshot = dict(nodes)
    if len(snapshot) not in (3, 5) or not all(_string(key) for key in snapshot):
        raise ClientInputError("Expected exactly three or five nonblank node IDs")
    result = {key: _origin(value) for key, value in snapshot.items()}
    if len(set(result.values())) != len(result):
        raise ClientInputError("Node endpoints must be distinct")
    return result


def parse_nodes(raw: str) -> dict[str, str]:
    if type(raw) is not str:
        raise ClientInputError("FTB_CLIENT_NODES must be a JSON object")
    try:
        nodes = _json(raw)
    except (ValueError, RecursionError):
        raise ClientInputError("Invalid FTB_CLIENT_NODES JSON") from None
    return validate_nodes(nodes)


def _segment(value):
    if value in (".", ".."):
        return "%2E" * len(value)
    return quote(value, safe="")


def _index(value):
    return type(value) is int and value > 0


def _uuid4(value):
    if type(value) is not str:
        return False
    try:
        parsed = UUID(value)
        return parsed.version == 4 and str(parsed) == value
    except ValueError:
        return False


@dataclass(frozen=True)
class ClientResult:
    """One logical operation, with detached wire data (never a local commit decision)."""

    operation_id: str
    operation: str
    category: str
    outcome: str | None
    code: str | None
    status: int | None
    contacted_node: str | None
    response: dict | None
    attempt_count: int
    elapsed_ms: float
    last_error: str | None
    request_id: str | None = None
    event_id: str | None = None
    payload: dict | None = None


@dataclass(frozen=True)
class _Operation:
    name: str
    path: str
    payload: dict | None = None
    request_id: str | None = None
    event_id: str | None = None

    def identity(self):
        result = {}
        if self.request_id is not None:
            result["request_id"] = self.request_id
        if self.event_id is not None:
            result["event_id"] = self.event_id
        if self.payload is not None:
            result["payload"] = self.payload
        return result


@dataclass(frozen=True)
class _Reply:
    category: str
    body: dict
    ambiguous: bool = False


def _business(op, status, body):
    """Validate only the public wire contract, not the server's business algorithm."""
    outcome = body.get("outcome")
    if op.name == "events":
        events = body.get("events")
        return (status == 200 and set(body) == {"events"} and type(events) is list
                and all(type(e) is dict and set(e) == {"event_id", "name"}
                        and _string(e["event_id"]) and _string(e["name"]) for e in events)
                and len({e["event_id"] for e in events}) == len(events))
    if type(outcome) is not str or not _index(body.get("applied_index")):
        return False
    applied = body["applied_index"]
    if op.name == "book":
        keys = {"request_id", "outcome", "applied_index", "original_applied_index", "replayed"}
        original, replayed = body.get("original_applied_index"), body.get("replayed")
        if outcome == "CONFIRMED":
            keys.add("booking_id")
            if body.get("booking_id") != op.request_id:
                return False
        if (set(body) != keys or body["request_id"] != op.request_id
                or outcome not in BOOK_CODES or not _index(original)
                or type(replayed) is not bool):
            return False
        expected = 200 if outcome == "CONFIRMED" and replayed else BOOK_CODES[outcome]
        if outcome == "ID_REUSE":
            return status == expected and not replayed and original < applied
        return status == expected and (original < applied if replayed else original == applied)
    if not _uuid4(body.get("invocation_id")):
        return False
    if op.name == "seats":
        seats = body.get("seats")
        return (set(body) == {"event_id", "seats", "outcome", "applied_index", "invocation_id"}
                and body["event_id"] == op.event_id and type(seats) is list
                and ((status == 200 and outcome == "OK")
                     or (status == 404 and outcome == "EVENT_NOT_FOUND" and not seats))
                and all(type(s) is dict and set(s) == {"seat_id", "available"}
                        and _string(s["seat_id"]) and type(s["available"]) is bool for s in seats)
                and len({s["seat_id"] for s in seats}) == len(seats))
    keys = {"request_id", "outcome", "invocation_id", "applied_index", "original_applied_index"}
    if outcome == "CONFIRMED":
        keys.add("booking_id")
        if body.get("booking_id") != op.request_id:
            return False
    if set(body) != keys or body["request_id"] != op.request_id:
        return False
    original = body["original_applied_index"]
    return ((status == 404 and outcome == "REQUEST_NOT_FOUND" and original is None)
            or (status == 200 and outcome in STORED_CODES and _index(original) and original < applied))


def _error(op, status, body):
    code = body.get("code")
    if status == 422 and body == {"code": "INVALID_REQUEST", "retryable": False} and body["retryable"] is False:
        return _Reply("INVALID_REQUEST", body)
    if type(code) is not str or code not in ERROR_CODES.get(status, ()) or body.get("retryable") is not True:
        return None
    keys = {"code", "retryable"}
    if op.name == "events":
        if code not in ("NODE_UNAVAILABLE", "INTERNAL_ERROR"):
            return None
    else:
        keys.add("request_id")
        rid = body.get("request_id")
        if not (rid == op.request_id if op.name == "book" else _uuid4(rid)):
            return None
        if op.name == "lookup":
            keys.add("target_request_id")
            if body.get("target_request_id") != op.request_id:
                return None
        if code == "INTERNAL_ERROR":
            keys.add("outcome_unknown")
            if body.get("outcome_unknown") is not True:
                return None
        if code == "NOT_LEADER":
            keys.add("leader_id")
            hint = body.get("leader_id")
            if hint is not None and not _string(hint):
                return None
    if set(body) != keys:
        return None
    return _Reply("RETRY", body, code in ("OUTCOME_UNKNOWN", "INTERNAL_ERROR"))


def _classify(op, response):
    media, *parameters = response.headers.get("content-type", "").split(";")
    if media.strip().lower() != "application/json" or any(
        parameter.strip().lower() not in ("charset=utf-8", 'charset="utf-8"')
        for parameter in parameters
    ):
        return None
    try:
        body = _json(response.content.decode("utf-8", errors="strict"))
    except (ValueError, RecursionError):
        return None
    if type(body) is not dict:
        return None
    if _business(op, response.status_code, body):
        return _Reply("DEFINITIVE", body)
    return _error(op, response.status_code, body)


def _utc():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class BookingClient:
    """One owned HTTP context; all operation state is local to each coroutine."""

    def __init__(self, nodes: Mapping[str, str], *,
                 observer: Callable[[dict], None] | None = None,
                 transport: httpx.AsyncBaseTransport | None = None):
        self._nodes = validate_nodes(nodes)
        self._observer = observer
        self._transport = transport
        self._http = None
        self._used = False

    async def __aenter__(self):
        if self._used:
            raise RuntimeError("BookingClient contexts are single-use")
        self._used = True
        self._http = httpx.AsyncClient(
            transport=(self._transport if self._transport is not None
                       else httpx.AsyncHTTPTransport(retries=0, trust_env=False)),
            trust_env=False, follow_redirects=False,
        )
        return self

    async def __aexit__(self, *exc):
        http, self._http = self._http, None
        await http.aclose()

    def _emit(self, record):
        if self._observer is not None:
            self._observer(deepcopy(record))

    async def book(self, payload, *, budget=10.0, start_node=None):
        if not isinstance(payload, Mapping):
            raise ClientInputError("BOOK requires a mapping of four exact fields")
        owned = dict(payload)
        if set(owned) != BOOK_FIELDS or not all(_string(v) for v in owned.values()):
            raise ClientInputError("BOOK requires request_id, client_id, event_id and seat_id strings")
        return await self._run(_Operation("book", "/bookings", owned,
                                          request_id=owned["request_id"]), budget, start_node)

    async def events(self, *, budget=10.0, start_node=None):
        return await self._run(_Operation("events", "/events"), budget, start_node)

    async def seats(self, event_id, *, budget=10.0, start_node=None):
        if not _string(event_id):
            raise ClientInputError("Expected a nonblank UTF-8 event ID")
        return await self._run(_Operation("seats", "/events/" + _segment(event_id) + "/seats",
                                          event_id=event_id), budget, start_node)

    async def lookup(self, request_id, *, budget=10.0, start_node=None):
        if not _string(request_id):
            raise ClientInputError("Expected a nonblank UTF-8 request ID")
        return await self._run(_Operation("lookup", "/requests/" + _segment(request_id),
                                          request_id=request_id), budget, start_node)

    async def _run(self, op, budget, start_node):
        if type(budget) not in (int, float) or not 0 < budget <= 10:
            raise ClientInputError("Budget must be a finite positive number up to 10 seconds")
        if start_node is not None and (not _string(start_node) or start_node not in self._nodes):
            raise ClientInputError("Start node must be a configured ID")
        http = self._http
        if http is None:
            raise RuntimeError("Use BookingClient inside its async context")
        ids = tuple(self._nodes)
        node = start_node if start_node is not None else ids[0]
        loop = asyncio.get_running_loop()
        start = loop.time()
        deadline = start + budget
        common = {"operation_id": str(uuid4()), "operation": op.name}
        count, tried, delay = 0, set(), 0.1
        status, contacted, last_error = None, None, None
        ambiguous = False

        def elapsed():
            return (loop.time() - start) * 1000

        def finish(category, reply=None, *, cancelled=False):
            body = deepcopy(reply.body) if reply else None
            result = ClientResult(**common, category=category,
                                  outcome=body.get("outcome") if body else None,
                                  code=body.get("code") if body else None,
                                  status=status, contacted_node=contacted, response=body,
                                  attempt_count=count, elapsed_ms=elapsed(),
                                  last_error=last_error, **op.identity())
            self._emit({"record_type": "operation_result", **asdict(result),
                        "completed_at_utc": _utc(), "cancelled": cancelled})
            return result

        def unresolved():
            return "OUTCOME_UNKNOWN" if op.name == "book" else "UNAVAILABLE"

        self._emit({"record_type": "operation_start", **common, **op.identity(),
                    "started_at_utc": _utc(), "budget_ms": budget * 1000,
                    "start_node": start_node})
        try:
            while loop.time() < deadline:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    break
                count += 1
                tried.add(node)
                contacted, status = node, None
                invoked, attempt_start = _utc(), loop.time()
                reply = None
                error = None
                try:
                    cap = min(3.0, max(0.0, deadline - loop.time()))
                    if cap <= 0:
                        raise TimeoutError()
                    async with asyncio.timeout_at(min(deadline, loop.time() + cap)):
                        kwargs = {"json": op.payload} if op.payload is not None else {}
                        response = await http.request(
                            "POST" if op.name == "book" else "GET",
                            self._nodes[node] + "/api/v1" + op.path,
                            timeout=cap, **kwargs,
                        )
                        status = response.status_code
                        reply = _classify(op, response)
                except (TimeoutError, httpx.TimeoutException):
                    error = "TIMEOUT"
                except httpx.RequestError as exc:
                    error = type(exc).__name__
                except asyncio.CancelledError:
                    try:
                        self._emit({"record_type": "attempt", **common, "attempt_number": count,
                                    "contacted_node": node, "invoked_at_utc": invoked,
                                    "completed_at_utc": _utc(), "status": status,
                                    "attempt_elapsed_ms": (loop.time() - attempt_start) * 1000,
                                    "operation_elapsed_ms": elapsed(), "error": "CANCELLED"})
                    except Exception:
                        pass  # Preserve external cancellation if observation fails.
                    raise
                if loop.time() >= deadline or loop.time() - attempt_start >= 3.0:
                    reply, error = None, "TIMEOUT"
                if reply is None and error is None:
                    error = "INVALID_RESPONSE"
                if reply and reply.category == "RETRY":
                    error = reply.body["code"]
                ambiguous |= reply is None or reply.ambiguous
                last_error = error if error else last_error
                fields = {} if reply is None else {
                    k: reply.body[k] for k in ("outcome", "code", "applied_index",
                                               "original_applied_index", "invocation_id",
                                               "replayed") if k in reply.body
                }
                hint = reply.body.get("leader_id") if reply else None
                next_node, hint_reason = None, "not_supplied"
                if reply and reply.body.get("code") == "NOT_LEADER":
                    if hint is None:
                        hint_reason = "null"
                    elif hint not in self._nodes:
                        hint_reason = "unknown"
                    elif hint == node:
                        hint_reason = "self"
                    elif hint in tried:
                        hint_reason = "already_tried"
                    else:
                        next_node, hint_reason = hint, "accepted"
                self._emit({"record_type": "attempt", **common, "attempt_number": count,
                            "contacted_node": node, "invoked_at_utc": invoked,
                            "completed_at_utc": _utc(), "status": status,
                            "attempt_elapsed_ms": (loop.time() - attempt_start) * 1000,
                            "operation_elapsed_ms": elapsed(), "error": error,
                            "hint": hint, "hint_reason": hint_reason, **fields})
                if loop.time() >= deadline:
                    last_error = last_error or "DEADLINE"
                    break
                if reply and reply.category == "DEFINITIVE":
                    return finish("DEFINITIVE", reply)
                if reply and reply.category == "INVALID_REQUEST":
                    if op.name == "book" and ambiguous:
                        last_error = "PRIOR_ATTEMPT_UNCERTAIN"
                        return finish("OUTCOME_UNKNOWN")
                    return finish("INVALID_REQUEST", reply)
                if len(tried) == len(ids):
                    tried.clear()
                if next_node is None:
                    position = ids.index(node)
                    next_node = next(ids[(position + offset) % len(ids)]
                                     for offset in range(1, len(ids) + 1)
                                     if ids[(position + offset) % len(ids)] not in tried)
                # Event-loop timers may wake early. Honor the monotonic backoff
                # target (including a final wait clipped to the operation deadline).
                wake_at = min(deadline, loop.time() + delay)
                while (wait := wake_at - loop.time()) > 0:
                    await asyncio.sleep(wait)
                delay = min(0.5, delay * 2)
                node = next_node
            last_error = last_error or "DEADLINE"
            return finish(unresolved())
        except asyncio.CancelledError:
            last_error = "CANCELLED"
            try:
                finish(unresolved(), cancelled=True)
            except Exception:
                # Logging failure must not turn a task cancellation into a retry.
                pass
            raise
