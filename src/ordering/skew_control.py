"""Volatile, event-loop-local laboratory clock controls and observations."""

from collections import deque
from dataclasses import asdict, dataclass
from math import isfinite
from uuid import uuid4

from src.common.schemas import RpcEnvelope
from src.config import NodeConfig
from src.ordering.wall_clock import WallClock

MAX_OFFSET_MS = 60_000
TRACE_LIMIT = 1024


def validate_settings(offset_ms: int, capture_enabled: bool) -> None:
    if type(offset_ms) is not int or not -MAX_OFFSET_MS <= offset_ms <= MAX_OFFSET_MS:
        raise ValueError("Invalid clock offset")
    if type(capture_enabled) is not bool:
        raise ValueError("Invalid capture flag")


@dataclass(frozen=True)
class ClockSnapshot:
    node_id: str
    member_ids: tuple[str, ...]
    instance_id: str
    offset_ms: int
    application_time_s: float
    capture_enabled: bool
    capture_generation: int
    total_captured: int
    evicted: int
    capture_errors: int

    def wire(self) -> dict:
        return {**asdict(self), "member_ids": list(self.member_ids)}


@dataclass(frozen=True)
class TraceEvent:
    node_id: str
    instance_id: str
    capture_generation: int
    seq: int
    event: str
    message_id: str
    sender_id: str
    correlation_id: str | None
    rpc_type: str
    wire_lamport: int
    local_before: int
    local_after: int
    offset_ms: int
    wall_time_s: float


@dataclass(frozen=True)
class TraceSnapshot:
    status: ClockSnapshot
    events: tuple[TraceEvent, ...]

    def wire(self) -> dict:
        return {**self.status.wire(), "events": [asdict(event) for event in self.events]}


class ClockControl:
    """Own local diagnostic state; never change persistent or protocol state."""

    def __init__(self, config: NodeConfig, wall_clock: WallClock | None = None):
        self._node_id = config.node_id
        self._members = tuple(sorted(config.cluster_members))
        self._instance_id = str(uuid4())
        self._wall = WallClock() if wall_clock is None else wall_clock
        self._wall.set_offset(0)
        self._capture_enabled = False
        self._generation = 0
        self._total = 0
        self._errors = 0
        self._events: deque[TraceEvent] = deque(maxlen=TRACE_LIMIT)

    @property
    def capture_enabled(self) -> bool:
        return self._capture_enabled

    def _sample(self) -> float:
        try:
            value = self._wall.now()
        except Exception as exc:
            raise ValueError("Diagnostic wall sample unavailable") from exc
        if type(value) not in (int, float) or not isfinite(value):
            raise ValueError("Invalid diagnostic wall timestamp")
        return float(value)

    def snapshot(self) -> ClockSnapshot:
        return ClockSnapshot(
            self._node_id, self._members, self._instance_id,
            self._wall.offset_ms, self._sample(), self._capture_enabled,
            self._generation, self._total, self._total - len(self._events), self._errors,
        )

    def trace_snapshot(self) -> TraceSnapshot:
        return TraceSnapshot(self.snapshot(), tuple(self._events))

    def configure(self, offset_ms: int, capture_enabled: bool) -> ClockSnapshot:
        validate_settings(offset_ms, capture_enabled)
        old_offset = self._wall.offset_ms
        self._wall.set_offset(offset_ms)
        # Validate the new sample before publishing any capture change.
        try:
            now = self._sample()
        except Exception:
            self._wall.set_offset(old_offset)
            raise
        if capture_enabled and not self._capture_enabled:
            self._generation += 1
            self._events.clear()
            self._total = 0
            self._errors = 0
        self._capture_enabled = capture_enabled
        return ClockSnapshot(
            self._node_id, self._members, self._instance_id,
            offset_ms, now, capture_enabled, self._generation,
            self._total, self._total - len(self._events), self._errors,
        )

    def clear(self) -> ClockSnapshot:
        return self.configure(0, False)

    def diagnostic_failure(self) -> None:
        """Freeze incomplete capture without changing the Raft result."""
        if self._capture_enabled:
            self._errors += 1
            self._capture_enabled = False

    def _record(self, kind: str, envelope: RpcEnvelope, before: int, after: int) -> None:
        if not self._capture_enabled:
            return
        try:
            if kind == "send_attempt":
                valid = after == before + 1 == envelope.lamport
            else:
                valid = after == max(before, envelope.lamport) + 1
            if not valid:
                raise ValueError("Invalid observed recurrence")
            event = TraceEvent(
                self._node_id, self._instance_id, self._generation,
                self._total + 1, kind, envelope.message_id, envelope.sender_id,
                envelope.correlation_id, type(envelope.payload).__name__,
                envelope.lamport, before, after, self._wall.offset_ms, self._sample(),
            )
            self._events.append(event)
            self._total += 1
        except Exception:
            self.diagnostic_failure()

    def record_send(self, envelope: RpcEnvelope, *, local_before: int, local_after: int) -> None:
        self._record("send_attempt", envelope, local_before, local_after)

    def record_receive(self, envelope: RpcEnvelope, *, local_before: int, local_after: int) -> None:
        self._record("receive_accepted", envelope, local_before, local_after)
