"""Bounded leader-side admission and Lamport ordering of pending commands.

One event loop and the caller's shared protocol lock serialize queue and
clock operations. Leadership checks and all post-drain work belong to
consensus, not to this queue.
"""

import asyncio
import math
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from src.common.schemas import Command, CommandType, OrderingKey
from src.ordering.persistent_clock import PersistentLamportClock
from src.replication.commands import validate_command


class QueueFullError(RuntimeError):
    """Pending capacity is exhausted; the caller may retry."""


class ObsoleteTermError(ValueError):
    """Admission attempted in a term already retired by the queue."""


@dataclass(frozen=True, slots=True)
class PendingProposal:
    """Owned command and unresolved future transferred together at drain."""

    command: Command
    term: int
    future: asyncio.Future[Any]
    _admitted_at: float = field(repr=False)
    _sequence: int = field(repr=False)


def _finite_seconds(value: object, name: str) -> float:
    """Validate seconds without accepting booleans or coercing strings."""

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite number")
    try:
        seconds = float(value)
    except OverflowError as exc:
        raise ValueError(f"{name} must be a finite number") from exc
    if not math.isfinite(seconds):
        raise ValueError(f"{name} must be a finite number")
    return seconds


def _validate_term(term: int) -> None:
    if type(term) is not int or not 1 <= term <= 2**63 - 1:
        raise ValueError("Term must be a positive SQLite integer")


def _owned_client_command(command: Command) -> Command:
    """Revalidate a defensive snapshot; share business validation rules."""

    if not isinstance(command, Command):
        raise ValueError("Invalid command")

    # Serialization alone can hide fields injected into mutable models.
    if vars(command).keys() - Command.model_fields.keys() or command.model_extra:
        raise ValueError("Unexpected command fields")
    key = getattr(command, "ordering_key", None)
    if key is not None and (
        not isinstance(key, OrderingKey)
        or vars(key).keys() - OrderingKey.model_fields.keys()
        or key.model_extra
    ):
        raise ValueError("Invalid ordering key")

    try:
        owned = Command.model_validate(
            command.model_dump(mode="python", warnings="error"),
            strict=True,
            extra="forbid",
        )
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("Invalid command") from exc

    validate_command(owned)
    if owned.type == CommandType.NOOP:
        raise ValueError("NOOP is not a client proposal")
    return owned


class PendingQueue:
    """Volatile pending proposals with durable ingress keys.

    Construct and operate on one thread. The first operation binds the
    queue to its running event loop. Callers must verify leadership and
    serialize operations with the shared persistent clock, including RPC
    hooks, before enqueue/drain. No background tasks are created.

    Valid newer terms retire older pending work; an unsuccessful admission
    does not advance the term guard. Obsolete futures are canceled.
    Already-drained proposals are no longer owned by this queue.
    """

    def __init__(
        self,
        node_id: str,
        clock: PersistentLamportClock,
        *,
        capacity: int = 256,
        max_batch_size: int = 32,
        window_seconds: float = 0.005,
        time_source: Callable[[], float] | None = None,
    ) -> None:
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("Node identifier must be a non-empty string")
        if not isinstance(clock, PersistentLamportClock):
            raise ValueError("A shared PersistentLamportClock is required")
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Capacity must be a positive integer")
        if (
            type(max_batch_size) is not int
            or not 1 <= max_batch_size <= capacity
        ):
            raise ValueError("Batch size must be positive and at most capacity")
        window = _finite_seconds(window_seconds, "Batching window")
        if window < 0:
            raise ValueError("Batching window must be nonnegative")
        if time_source is not None and not callable(time_source):
            raise ValueError("Time source must be callable")

        self._node_id = node_id
        self._clock = clock
        self._capacity = capacity
        self._max_batch_size = max_batch_size
        self._window = window
        self._time_source = time.monotonic if time_source is None else time_source
        self._thread_id = threading.get_ident()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._highest_term = 0
        self._last_time: float | None = None
        self._sequence = 0
        self._pending: list[PendingProposal] = []

    def _running_loop(self) -> asyncio.AbstractEventLoop:
        """Reject cross-thread/loop use before inspecting pending state."""

        if threading.get_ident() != self._thread_id:
            raise RuntimeError("PendingQueue cannot be used across threads")
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("PendingQueue cannot be used across event loops")
        return loop

    def _now(self) -> float:
        now = _finite_seconds(self._time_source(), "Monotonic time")
        if self._last_time is not None and now < self._last_time:
            raise ValueError("Monotonic time moved backwards")
        return now

    def _prune_done(self) -> None:
        self._pending = [p for p in self._pending if not p.future.done()]

    def _cancel_all(self) -> None:
        # Drop references before asking futures to run cancellation callbacks.
        pending, self._pending = self._pending, []
        for proposal in pending:
            if not proposal.future.done():
                proposal.future.cancel()

    def _advance_term(self, term: int) -> None:
        # Every retained pending item belongs to _highest_term.
        if term > self._highest_term:
            self._cancel_all()
            self._highest_term = term

    def enqueue(self, command: Command, term: int) -> asyncio.Future[Any]:
        """Admit one validated client command with a fresh durable timestamp."""

        loop = self._running_loop()
        _validate_term(term)
        if term < self._highest_term:
            raise ObsoleteTermError("Cannot admit a proposal in an obsolete term")

        owned = _owned_client_command(command)
        self._prune_done()
        if term == self._highest_term and len(self._pending) >= self._capacity:
            raise QueueFullError("Pending proposal capacity exhausted")

        # The shared validator guarantees a string invocation request_id.
        request_id = owned.payload["request_id"]
        admitted_at = self._now()
        # Persist before exposing a future or retiring earlier-term work.
        timestamp = self._clock.tick()
        if (
            type(timestamp) is not int
            or not 1 <= timestamp <= PersistentLamportClock.MAX_TIMESTAMP
        ):
            raise ValueError("Invalid durable Lamport timestamp")
        owned.ordering_key = OrderingKey(
            logical_timestamp=timestamp,
            node_id=self._node_id,
            request_id=request_id,
        )
        future = loop.create_future()
        proposal = PendingProposal(
            command=owned,
            term=term,
            future=future,
            _admitted_at=admitted_at,
            _sequence=self._sequence,
        )

        self._advance_term(term)
        self._pending.append(proposal)
        self._sequence += 1
        self._last_time = admitted_at
        return future

    @staticmethod
    def _ordering_tuple(proposal: PendingProposal) -> tuple[int, str, str, int]:
        key = proposal.command.ordering_key
        assert key is not None  # Guaranteed by admission; not exposed until drain.
        return key.logical_timestamp, key.node_id, key.request_id, proposal._sequence

    def drain(self, term: int) -> list[PendingProposal]:
        """Transfer one closed batch, leaving later arrivals in the queue.

        Membership is decided in admission order, using the first live
        item's original deadline (inclusive). Later arrivals never join
        that closed window. A full eligible batch can leave early.
        With a zero window, the first cohort is immediately eligible.
        """

        self._running_loop()
        _validate_term(term)
        if term < self._highest_term:
            return []
        self._advance_term(term)
        self._prune_done()
        if not self._pending:
            return []

        now = self._now()
        deadline = self._pending[0]._admitted_at + self._window
        count = 0
        for proposal in self._pending:
            if proposal._admitted_at > deadline or count == self._max_batch_size:
                break
            count += 1

        self._last_time = now
        if count < self._max_batch_size and now < deadline:
            return []

        selected = self._pending[:count]
        # Sort before transferring ownership, not after consuming the batch.
        selected.sort(key=self._ordering_tuple)
        del self._pending[:count]
        return selected

    def invalidate(self, term: int) -> None:
        """Retain only pending proposals of a valid, non-retired term."""

        self._running_loop()
        _validate_term(term)
        if term < self._highest_term:
            return
        self._advance_term(term)
        self._prune_done()

    def cancel_pending(self, term: int) -> None:
        """Dispose of pending work on leadership loss without lowering the guard.

        A delayed callback for an older term cannot cancel newer work.
        The caller must gate admission by actual Raft leadership, including
        same-term role changes. Nothing already drained is affected.
        """

        self._running_loop()
        _validate_term(term)
        if term < self._highest_term:
            return
        self._advance_term(term)
        self._cancel_all()
