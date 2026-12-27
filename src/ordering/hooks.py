"""Persistent Lamport ordering hooks for peer RPC messages."""

from collections.abc import Callable
from uuid import uuid4

from pydantic import BaseModel

from src.common.schemas import (
    AppendEntries,
    AppendResponse,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.fault_tolerance.transport import InvalidResponseError
from src.ordering.persistent_clock import PersistentLamportClock


RpcPayload = (
    RequestVote
    | VoteResponse
    | AppendEntries
    | AppendResponse
)


_SUPPORTED_PAYLOADS = (
    RequestVote,
    VoteResponse,
    AppendEntries,
    AppendResponse,
)


def _validate_identifier(value: str, name: str) -> None:
    """Reject invalid or blank identifiers."""

    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")


def _reject_unknown_model_fields(value: object) -> None:
    """Reject fields injected into models outside normal validation."""

    if isinstance(value, BaseModel):
        unknown = vars(value).keys() - type(value).model_fields.keys()

        if unknown or value.model_extra:
            raise ValueError("Unexpected RPC model fields")

        for item in vars(value).values():
            _reject_unknown_model_fields(item)

    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_unknown_model_fields(item)

    elif isinstance(value, dict):
        for item in value.values():
            _reject_unknown_model_fields(item)


class InvalidIncomingRpcError(InvalidResponseError, ValueError):
    """Reject invalid peer data without declaring local storage failure."""


class RpcOrderingHooks:
    """Connect peer RPC events to a node's persistent logical clock.

    The caller must serialize clock operations and share one
    persistent Lamport clock per node. An injected message ID factory
    must generate globally unique identifiers.
    """

    # Keep RPC timestamps well below the durable SQLite limit.
    # Reserve one additional logical tick for a received RPC.
    MAX_RPC_TIMESTAMP = 2**53 - 2

    # Reject implausibly large jumps from a peer. This is a deployment
    # policy: a peer farther ahead requires explicit recovery guidance.
    MAX_REMOTE_LEAD = 10**9

    def __init__(
        self,
        node_id: str,
        clock: PersistentLamportClock,
        message_id_factory: Callable[[], str] | None = None,
    ) -> None:
        _validate_identifier(node_id, "Node identifier")

        if (
            message_id_factory is not None
            and not callable(message_id_factory)
        ):
            raise ValueError("Message ID factory must be callable")

        self._node_id = node_id
        self._clock = clock

        self._message_id_factory = (
            message_id_factory
            if message_id_factory is not None
            else lambda: str(uuid4())
        )

    def stamp(
        self,
        payload: RpcPayload,
        *,
        correlation_id: str | None = None,
    ) -> RpcEnvelope:
        """Create a typed envelope with a durable send timestamp."""

        if type(payload) not in _SUPPORTED_PAYLOADS:
            raise ValueError("Unsupported RPC payload type")

        if correlation_id is not None:
            _validate_identifier(
                correlation_id,
                "Correlation identifier",
            )

        message_id = self._message_id_factory()

        _validate_identifier(
            message_id,
            "Message identifier",
        )

        if message_id == correlation_id:
            raise ValueError("Message ID must differ from correlation ID")

        _reject_unknown_model_fields(payload)

        # Validate the complete envelope before advancing the clock.
        envelope = RpcEnvelope[type(payload)].model_validate(
            {
                "message_id": message_id,
                "sender_id": self._node_id,
                "lamport": 0,
                "correlation_id": correlation_id,
                "payload": payload.model_dump(
                    mode="python",
                    warnings="error",
                ),
            },
            strict=True,
            extra="forbid",
        )

        if self._clock.value >= self.MAX_RPC_TIMESTAMP:
            raise OverflowError("RPC timestamp capacity exhausted")

        # Persist the logical send event before returning the envelope.
        timestamp = self._clock.send()

        return envelope.model_copy(
            update={"lamport": timestamp}
        )

    def _validate_incoming(
        self, envelope: RpcEnvelope
    ) -> RpcEnvelope:
        """Validate remote input without accessing the local clock."""

        if not isinstance(envelope, RpcEnvelope):
            raise ValueError("Invalid RPC envelope")

        payload = getattr(envelope, "payload", None)

        if type(payload) not in _SUPPORTED_PAYLOADS:
            raise ValueError("Unsupported RPC payload type")

        envelope_type = RpcEnvelope[type(payload)]

        if not isinstance(envelope, envelope_type):
            raise ValueError("RPC envelope payload type mismatch")

        _reject_unknown_model_fields(envelope)

        # Revalidate the envelope and its nested payload.
        validated = envelope_type.model_validate(
            envelope.model_dump(
                mode="python",
                warnings="error",
            ),
            strict=True,
            extra="forbid",
        )

        _validate_identifier(
            validated.message_id,
            "Message identifier",
        )

        _validate_identifier(
            validated.sender_id,
            "Sender identifier",
        )

        if validated.correlation_id is not None:
            _validate_identifier(
                validated.correlation_id,
                "Correlation identifier",
            )

        if validated.message_id == validated.correlation_id:
            raise ValueError("Message ID must differ from correlation ID")

        if validated.lamport > self.MAX_RPC_TIMESTAMP:
            raise ValueError("Remote timestamp exceeds RPC limit")

        return validated

    def observe(self, envelope: RpcEnvelope) -> None:
        """Observe and persist a valid incoming RPC timestamp."""

        try:
            validated = self._validate_incoming(envelope)
        except ValueError as exc:
            raise InvalidIncomingRpcError(str(exc)) from exc

        local = self._clock.value

        if validated.lamport > local + self.MAX_REMOTE_LEAD:
            raise InvalidIncomingRpcError(
                "Remote timestamp exceeds allowed clock lead"
            )

        if local >= self.MAX_RPC_TIMESTAMP:
            raise OverflowError("RPC timestamp capacity exhausted")

        # Do not catch local persistence or clock exhaustion failures.
        self._clock.receive(validated.lamport)
