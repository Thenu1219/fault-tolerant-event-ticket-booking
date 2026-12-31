"""Asynchronous peer RPC transport for configured cluster nodes."""

import asyncio
from collections.abc import Callable

import httpx
from pydantic import ValidationError

from src.common.wire_validation import WireValidationError, strict_json_object
from src.common.schemas import (
    AppendEntries,
    AppendResponse,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.config import NodeConfig
from src.fault_tolerance.faults import FaultController, PeerFaultRejected


class TransportError(Exception):
    """Base exception for peer transport failures."""


class InvalidDestinationError(TransportError):
    """Raised for unknown peers or self-directed requests."""


class UnsupportedRPCError(TransportError):
    """Raised for unsupported RPC identifiers."""


class TransportTimeoutError(TransportError):
    """Raised when an RPC exceeds its deadline."""


class TransportConnectionError(TransportError):
    """Raised when communication with a peer fails."""


class TransportHTTPError(TransportError):
    """Raised when a peer returns an HTTP error."""


class InvalidResponseError(TransportError):
    """Raised when an RPC response fails validation."""


_RPC_SPECS = {
    "vote": (
        "/internal/v1/vote",
        RequestVote,
        VoteResponse,
    ),
    "append": (
        "/internal/v1/append",
        AppendEntries,
        AppendResponse,
    ),
}


class PeerTransport:
    """Provide outbound RPC communication between cluster peers."""

    def __init__(
        self,
        config: NodeConfig,
        client: httpx.AsyncClient,
        stamp: Callable,
        observe: Callable,
        *,
        faults: FaultController | None = None,
    ) -> None:
        self._config = config
        self._client = client
        self._stamp = stamp
        self._observe = observe
        self._timeout = config.rpc_timeout_ms / 1000
        self._faults = faults

    def _resolve_target(
        self,
        peer_id: str,
        rpc: str,
    ) -> tuple[str, type, type]:
        """Resolve a configured peer and supported RPC endpoint."""

        if not isinstance(peer_id, str):
            raise InvalidDestinationError("Invalid peer identifier")

        if peer_id == self._config.node_id:
            raise InvalidDestinationError(
                "Cannot send an RPC to the local node"
            )

        peers = self._config.peers

        if peer_id not in peers:
            raise InvalidDestinationError("Unknown peer")

        if not isinstance(rpc, str) or rpc not in _RPC_SPECS:
            raise UnsupportedRPCError("Unsupported RPC identifier")

        endpoint, request_type, response_type = _RPC_SPECS[rpc]

        base_url = peers[peer_id].rstrip("/")
        url = f"{base_url}{endpoint}"

        return url, request_type, response_type

    async def call(
        self,
        peer_id: str,
        rpc: str,
        payload: RequestVote | AppendEntries,
    ) -> RpcEnvelope[VoteResponse] | RpcEnvelope[AppendResponse]:
        """Send one RPC and return its validated response envelope."""

        url, request_type, response_type = self._resolve_target(
            peer_id,
            rpc,
        )

        if not isinstance(payload, request_type):
            raise ValueError("Payload does not match the RPC type")

        outbound = self._stamp(payload)

        if not isinstance(outbound, RpcEnvelope):
            raise ValueError("Invalid outbound RPC envelope")

        if outbound.sender_id != self._config.node_id:
            raise ValueError("Invalid outbound sender identifier")

        if (
            not isinstance(outbound.payload, request_type)
            or outbound.payload != payload
        ):
            raise ValueError("Invalid outbound RPC payload")

        revision = self._faults.revision if self._faults is not None else None
        try:
            async with asyncio.timeout(self._timeout):
                if self._faults is not None:
                    await self._faults.before_request(peer_id, revision)
                response = await self._client.post(
                    url,
                    json=outbound.model_dump(mode="json"),
                    timeout=self._timeout,
                    follow_redirects=False,
                )
                if self._faults is not None:
                    await self._faults.before_response(peer_id, revision)

        except (TimeoutError, httpx.TimeoutException) as exc:
            raise TransportTimeoutError(
                f"RPC timeout while contacting {peer_id}"
            ) from exc

        except (httpx.RequestError, PeerFaultRejected) as exc:
            raise TransportConnectionError(
                f"Communication with {peer_id} failed"
            ) from exc

        if not 200 <= response.status_code < 300:
            raise TransportHTTPError(
                f"Peer {peer_id} returned HTTP {response.status_code}"
            )

        try:
            strict_json_object(response.content)
            envelope = RpcEnvelope[response_type].model_validate_json(
                response.content,
                strict=True,
                extra="forbid",
            )

        except (WireValidationError, ValidationError) as exc:
            raise InvalidResponseError(
                "Invalid RPC response envelope"
            ) from exc

        if envelope.sender_id != peer_id:
            raise InvalidResponseError(
                "Unexpected RPC response sender"
            )

        if envelope.correlation_id != outbound.message_id:
            raise InvalidResponseError(
                "RPC response correlation ID mismatch"
            )

        self._observe(envelope)

        return envelope
