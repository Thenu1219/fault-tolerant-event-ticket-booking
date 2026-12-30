"""Public booking and linearizable read adapter for the live Raft runtime."""

import json
import logging
from urllib.parse import unquote_to_bytes
from uuid import uuid4

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from src.common.schemas import BookingRequest, Command, CommandType
from src.consensus.proposal import NotLeaderError, ProposalOutcomeUnknown
from src.node import NodeUnavailable
from src.ordering.queue import QueueFullError
from src.replication.commands import owned_client_command
from src.replication.schema import SEED_EVENT_ID, SEED_EVENT_NAME
from src.replication.state_machine import AppliedResult

router = APIRouter(prefix="/api/v1", tags=["Public booking"])
logger = logging.getLogger(__name__)
BOOK_CODES = {
    "CONFIRMED": 201, "SEAT_ALREADY_BOOKED": 409, "ID_REUSE": 409,
    "EVENT_NOT_FOUND": 404, "SEAT_NOT_FOUND": 404,
}
STORED_CODES = set(BOOK_CODES) - {"ID_REUSE"}


def _response(status: int, body: dict) -> JSONResponse:
    return JSONResponse(body, status_code=status, headers={"Cache-Control": "no-store"})


def _error(status: int, code: str, **fields) -> JSONResponse:
    return _response(status, {"code": code, "retryable": status != 422, **fields})


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("Duplicate JSON key")
        result[key] = value
    return result


def _invalid_constant(value):
    raise ValueError("Invalid JSON constant")


async def _booking(request: Request) -> Command:
    # Reject other media types and non-UTF-8 encodings rather than coercing.
    media, *parameters = request.headers.get("content-type", "").split(";")
    if media.strip().lower() != "application/json" or any(
        parameter.strip().lower() not in (
            "charset=utf-8", 'charset="utf-8"'
        ) for parameter in parameters
    ):
        raise ValueError("Expected JSON")
    raw = json.loads(
        (await request.body()).decode("utf-8", errors="strict"),
        object_pairs_hook=_pairs, parse_constant=_invalid_constant,
    )
    booking = BookingRequest.model_validate(raw, strict=True, extra="forbid")
    return owned_client_command(Command(type=CommandType.BOOK, payload=booking.model_dump()))


def _read(request: Request, command_type: CommandType, target_field: str, target: str) -> Command:
    # ASGI servers can replace malformed path octets before routing.
    raw_path = request.scope.get("raw_path")
    if raw_path is not None:
        unquote_to_bytes(raw_path).decode("utf-8", errors="strict")
    return owned_client_command(Command(
        type=command_type, payload={"request_id": str(uuid4()), target_field: target},
    ))


def _metadata(result: AppliedResult, command: Command) -> tuple[int, dict]:
    """Check the runtime boundary; never recalculate business outcomes."""
    if (
        type(result) is not AppliedResult
        or type(result.log_index) is not int or result.log_index <= 0
        or type(result.log_term) is not int or result.log_term <= 0
        or type(result.original_applied_index) is not int
        or not 1 <= result.original_applied_index <= result.log_index
        or type(result.request_id) is not str
        or result.request_id != command.payload["request_id"]
        or type(result.outcome_code) is not str
        or type(result.replayed) is not bool
        or type(result.result_data) is not dict
    ):
        raise ValueError("Invalid applied result")
    code, data = result.outcome_code, result.result_data
    index, original = result.log_index, result.original_applied_index
    if command.type == CommandType.BOOK:
        if code not in BOOK_CODES:
            raise ValueError("Invalid booking outcome")
        if code == "ID_REUSE":
            valid_index = not result.replayed and original < index
        else:
            valid_index = original < index if result.replayed else original == index
        expected = {"request_id": result.request_id, "outcome": code}
        if code == "CONFIRMED":
            expected["booking_id"] = result.request_id
        if not valid_index or data != expected:
            raise ValueError("Invalid booking result")
        status = 200 if code == "CONFIRMED" and result.replayed else BOOK_CODES[code]
        return status, {**data, "applied_index": index,
                        "original_applied_index": original, "replayed": result.replayed}

    if result.replayed:
        raise ValueError("Invalid read replay")
    if command.type == CommandType.READ_SEATS:
        if (
            code not in ("OK", "EVENT_NOT_FOUND") or original != index
            or set(data) != {"event_id", "seats"}
            or data["event_id"] != command.payload["event_id"]
            or type(data["seats"]) is not list
            or (code == "EVENT_NOT_FOUND" and data["seats"])
            or any(
                type(seat) is not dict or set(seat) != {"seat_id", "available"}
                or type(seat["seat_id"]) is not str or not seat["seat_id"]
                or type(seat["available"]) is not bool
                for seat in data["seats"]
            )
        ):
            raise ValueError("Invalid seat read result")
        return (200 if code == "OK" else 404), {
            **data, "outcome": code, "applied_index": index, "invocation_id": result.request_id,
        }

    if command.type == CommandType.READ_REQUEST:
        target = command.payload["target_request_id"]
        expected = {"request_id": target, "outcome": code}
        if code == "CONFIRMED":
            expected["booking_id"] = target
        absent = code == "REQUEST_NOT_FOUND"
        if (
            (not absent and code not in STORED_CODES)
            or (original != index if absent else original >= index)
            or data != expected
        ):
            raise ValueError("Invalid request lookup result")
        return (404 if absent else 200), {
            **data, "invocation_id": result.request_id, "applied_index": index,
            "original_applied_index": None if absent else original,
        }
    raise ValueError("Unsupported public operation")


async def _submit(request: Request, command: Command) -> JSONResponse:
    fields = {"request_id": command.payload["request_id"]}
    if command.type == CommandType.READ_REQUEST:
        fields["target_request_id"] = command.payload["target_request_id"]
    runtime = getattr(request.app.state, "runtime", None)
    if runtime is None:
        return _error(503, "NODE_UNAVAILABLE", **fields)
    try:
        result = await runtime.submit(command, timeout=3.0)
        status, body = _metadata(result, command)
        return _response(status, body)
    except NotLeaderError as exc:
        hint = exc.leader_id
        if (
            type(hint) is not str or hint == runtime.config.node_id
            or hint not in runtime.config.cluster_members
        ):
            hint = None
        return _error(503, "NOT_LEADER", leader_id=hint, **fields)
    except QueueFullError:
        return _error(503, "QUEUE_FULL", **fields)
    except NodeUnavailable:
        return _error(503, "NODE_UNAVAILABLE", **fields)
    except ProposalOutcomeUnknown:
        return _error(504, "OUTCOME_UNKNOWN", **fields)
    except Exception as exc:
        # Log only the failure category; no untrusted IDs or exception text.
        logger.error("Public submission failed: %s", type(exc).__name__)
        return _error(500, "INTERNAL_ERROR", outcome_unknown=True, **fields)


ERROR_RESPONSES = {
    422: {"description": "Invalid request; not admitted"},
    503: {"description": "Not leader, queue full, or node unavailable"},
    504: {"description": "Outcome unknown; preserve booking identity"},
    500: {"description": "Unexpected failure; outcome may be unknown"},
}


@router.get("/events", responses={503: ERROR_RESPONSES[503], 500: ERROR_RESPONSES[500]})
async def events(request: Request):
    runtime = getattr(request.app.state, "runtime", None)
    try:
        if runtime is None:
            raise NodeUnavailable("Runtime absent")
        runtime.check_available()
        return _response(200, {"events": [{"event_id": SEED_EVENT_ID, "name": SEED_EVENT_NAME}]})
    except NodeUnavailable:
        return _error(503, "NODE_UNAVAILABLE")
    except Exception as exc:
        logger.error("Public catalog failed: %s", type(exc).__name__)
        return _error(500, "INTERNAL_ERROR")


@router.get("/events/{event_id:path}/seats", responses={
    **ERROR_RESPONSES, 404: {"description": "Event absent at committed read index"},
})
async def seats(request: Request, event_id: str):
    try:
        command = _read(request, CommandType.READ_SEATS, "event_id", event_id)
    except ValueError:
        return _error(422, "INVALID_REQUEST")
    return await _submit(request, command)


@router.post("/bookings", status_code=201, responses={
    **ERROR_RESPONSES, 200: {"description": "Confirmed replay"},
    409: {"description": "Booked seat or reused request ID"},
    404: {"description": "Event or seat absent in committed result"},
}, openapi_extra={"requestBody": {
    "required": True, "content": {"application/json": {
        "schema": {**BookingRequest.model_json_schema(), "additionalProperties": False},
    }},
}})
async def bookings(request: Request):
    try:
        command = await _booking(request)
    except (ValueError, RecursionError):
        return _error(422, "INVALID_REQUEST")
    return await _submit(request, command)


@router.get("/requests/{request_id:path}", responses={
    **ERROR_RESPONSES, 404: {"description": "Request absent at committed read index"},
})
async def lookup(request: Request, request_id: str):
    try:
        command = _read(request, CommandType.READ_REQUEST, "target_request_id", request_id)
    except ValueError:
        return _error(422, "INVALID_REQUEST")
    return await _submit(request, command)
