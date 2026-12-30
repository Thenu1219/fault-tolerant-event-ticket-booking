"""Opt-in lab control API, local policy only (not authenticated production API)."""

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse

from src.api.internal import _runtime
from src.fault_tolerance.faults import MAX_CONTROL_BYTES, strict_json

router = APIRouter(prefix="/admin/v1/faults")
_HEADERS = {"Cache-Control": "no-store"}


def _error(status, detail):
    return JSONResponse({"detail": detail}, status_code=status, headers=_HEADERS)


def _controller(request):
    try:
        runtime = _runtime(request)
    except HTTPException as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail, headers=_HEADERS) from exc
    if runtime.faults is None:
        raise HTTPException(status_code=503, detail="Fault controller unavailable", headers=_HEADERS)
    return runtime.faults


def _snapshot(controller):
    return JSONResponse(controller.snapshot().wire(), headers=_HEADERS)


@router.get("")
async def status(request: Request):
    return _snapshot(_controller(request))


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
    controller = _controller(request)
    try:
        value = strict_json(bytes(body))
        controller.configure(value)
    except (ValueError, RecursionError):
        return _error(422, "Invalid fault configuration")
    return _snapshot(controller)


@router.delete("")
async def clear(request: Request):
    controller = _controller(request)
    controller.clear()
    return _snapshot(controller)
