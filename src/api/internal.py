"""Strict inbound peer envelopes and local diagnostic status."""

from fastapi import APIRouter, HTTPException, Request
from pydantic import ValidationError

from src.common.wire_validation import WireValidationError, strict_json_object
from src.common.schemas import (
    AppendEntries, AppendResponse, NodeStatus, RequestVote, RpcEnvelope, VoteResponse,
)
from src.fault_tolerance.faults import PeerFaultRejected
from src.node import InvalidPeerRequest, NodeRuntime, NodeUnavailable


router = APIRouter()


def _runtime(request: Request) -> NodeRuntime:
    runtime = getattr(request.app.state, "runtime", None)
    if runtime is None:
        raise HTTPException(status_code=503, detail="Node runtime unavailable")
    try:
        runtime.check_available()
    except NodeUnavailable as exc:
        raise HTTPException(status_code=503, detail="Node runtime unavailable") from exc
    return runtime


async def _parse(request: Request, envelope_type):
    body = await request.body()
    try:
        strict_json_object(body)
        # JSON-aware strict validation preserves the correct enum wire format
        # and forbids nested extras before any durable clock observation.
        return envelope_type.model_validate_json(body, strict=True, extra="forbid")
    except (WireValidationError, ValidationError) as exc:
        raise HTTPException(status_code=422, detail="Invalid RPC envelope") from exc


@router.get("/cluster/status", response_model=NodeStatus)
async def cluster_status(request: Request) -> NodeStatus:
    runtime = _runtime(request)
    try:
        return await runtime.status()
    except NodeUnavailable as exc:
        raise HTTPException(status_code=503, detail="Node runtime unavailable") from exc


@router.post("/internal/v1/vote", response_model=RpcEnvelope[VoteResponse])
async def vote(request: Request) -> RpcEnvelope[VoteResponse]:
    runtime = _runtime(request)
    envelope = await _parse(request, RpcEnvelope[RequestVote])
    try:
        return await runtime.receive_vote(envelope)
    except PeerFaultRejected as exc:
        raise HTTPException(status_code=503, detail="Peer communication fault") from exc
    except InvalidPeerRequest as exc:
        raise HTTPException(status_code=422, detail="Invalid peer request") from exc
    except NodeUnavailable as exc:
        raise HTTPException(status_code=503, detail="Node runtime unavailable") from exc


@router.post("/internal/v1/append", response_model=RpcEnvelope[AppendResponse])
async def append(request: Request) -> RpcEnvelope[AppendResponse]:
    runtime = _runtime(request)
    envelope = await _parse(request, RpcEnvelope[AppendEntries])
    try:
        return await runtime.receive_append(envelope)
    except PeerFaultRejected as exc:
        raise HTTPException(status_code=503, detail="Peer communication fault") from exc
    except InvalidPeerRequest as exc:
        raise HTTPException(status_code=422, detail="Invalid peer request") from exc
    except NodeUnavailable as exc:
        raise HTTPException(status_code=503, detail="Node runtime unavailable") from exc
