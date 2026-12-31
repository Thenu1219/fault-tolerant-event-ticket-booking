"""Opt-in trusted lab clock controls, separate from peer fault policy."""

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from src.api.internal import _runtime
from src.fault_tolerance.faults import MAX_CONTROL_BYTES, strict_json
from src.ordering.skew_control import validate_settings

router = APIRouter(prefix="/admin/v1/clock")
_HEADERS = {"Cache-Control": "no-store"}


def _controller(request: Request):
    try:
        runtime = _runtime(request)
    except HTTPException as exc:
        raise HTTPException(exc.status_code, exc.detail, headers=_HEADERS) from exc
    if runtime.clock_control is None:
        raise HTTPException(503, "Clock controller unavailable", headers=_HEADERS)
    return runtime.clock_control


def _response(snapshot):
    return JSONResponse(snapshot.wire(), headers=_HEADERS)


def _error(status: int, detail: str):
    return JSONResponse({"detail": detail}, status_code=status, headers=_HEADERS)


@router.get("")
async def status(request: Request):
    control = _controller(request)
    try:
        return _response(control.snapshot())
    except (ValueError, OverflowError):
        return _error(503, "Diagnostic sample unavailable")


@router.get("/trace")
async def trace(request: Request):
    control = _controller(request)
    try:
        return _response(control.trace_snapshot())
    except (ValueError, OverflowError):
        return _error(503, "Diagnostic sample unavailable")


@router.put("")
async def configure(request: Request):
    _controller(request)
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
        return _error(422, "Expected application/json")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_CONTROL_BYTES:
            return _error(413, "Control body too large")
        body.extend(chunk)
    control = _controller(request)
    try:
        value = strict_json(bytes(body))
        if type(value) is not dict or set(value) != {"offset_ms", "capture_enabled"}:
            raise ValueError("Invalid configuration fields")
        validate_settings(value["offset_ms"], value["capture_enabled"])
    except (ValueError, RecursionError):
        return _error(422, "Invalid clock configuration")
    try:
        return _response(control.configure(**value))
    except (ValueError, OverflowError):
        return _error(503, "Diagnostic sample unavailable")


@router.delete("")
async def clear(request: Request):
    control = _controller(request)
    try:
        return _response(control.clear())
    except (ValueError, OverflowError):
        return _error(503, "Diagnostic sample unavailable")
