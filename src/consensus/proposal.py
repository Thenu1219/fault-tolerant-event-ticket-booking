"""Leader-local submission, with results delivered by the Raft apply path.

All mutable protocol work uses the runtime's existing lock. The queue owns
ingress ordering, the append controller owns commitment, and the state
machine owns business outcomes. This controller does not perform any of them.
"""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, replace

from src.common.schemas import Command, CommandType, LogEntry, NodeRole, OrderingKey
from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.ordering.hooks import RpcOrderingHooks
from src.ordering.queue import (
    PendingQueue, QueueFullError, _finite_seconds, _owned_client_command,
)
from src.replication.state_machine import AppliedResult
from src.replication.storage import SQLiteStore, StorageError, StorageSnapshot


class NotLeaderError(RuntimeError):
    """Admission requires an active local leader, not just a leader hint."""

    def __init__(self, leader_id: str | None = None) -> None:
        super().__init__("Local node is not the active leader")
        self.leader_id = leader_id


class ProposalOutcomeUnknown(RuntimeError):
    """The caller cannot infer whether its proposal committed."""

    def __init__(self, request_id: str, reason: str) -> None:
        super().__init__(f"Proposal outcome unknown: {reason}")
        self.request_id = request_id
        self.reason = reason


@dataclass(slots=True)
class _Waiter:
    generation: tuple[int, int]
    command: Command
    deadline: float
    future: asyncio.Future
    entry: LogEntry | None = None

    @property
    def request_id(self) -> str:
        return self.command.payload["request_id"]


class ProposalController:
    """One bounded queue consumer and generation-scoped result registry."""

    CAPACITY = 256
    BATCH_SIZE = 32
    WINDOW_SECONDS = 0.005

    def __init__(
        self, config: NodeConfig, state: RaftState, store: SQLiteStore,
        election: ElectionController, queue: PendingQueue, *,
        protocol_lock: asyncio.Lock,
        check_available: Callable[[], None],
        fail_locked: Callable[[Exception], None],
    ) -> None:
        if (
            election._config is not config or election._state is not state
            or election._storage is not store or election._lock is not protocol_lock
            or state._storage is not store or queue._node_id != state.node_id
            or queue._clock._store is not store
            or (queue._capacity, queue._max_batch_size, queue._window)
            != (self.CAPACITY, self.BATCH_SIZE, self.WINDOW_SECONDS)
        ):
            raise ValueError("Proposal dependencies must match the runtime")
        self._config = config
        self._state = state
        self._store = store
        self._election = election
        self._queue = queue
        self._clock = queue._clock
        self._lock = protocol_lock
        self._check_available = check_available
        self._fail_locked = fail_locked
        self._loop = asyncio.get_running_loop()
        self._wake = asyncio.Event()
        self._generation: tuple[int, int] | None = None
        self._waiters: dict[asyncio.Future, _Waiter] = {}
        self._appended: dict[int, _Waiter] = {}

    def _snapshot_locked(self) -> StorageSnapshot:
        state = self._state
        if self._store._db.in_transaction:
            raise StorageError("Proposal requires an idle connection")
        snapshot = self._store.load()
        if (
            snapshot != StorageSnapshot(
                state.current_term, state.voted_for, state.commit_index,
                state.last_applied, state.last_log_index, state.last_log_term,
            )
            or self._store.term_at(snapshot.last_log_index) != snapshot.last_log_term
        ):
            raise StorageError("Proposal cache differs from durable log")
        return snapshot

    def _active_generation_locked(self) -> tuple[int, int] | None:
        state = self._state
        if not state.available or state.role != NodeRole.LEADER:
            return None
        start = self._election.leader_start
        token = self._election.heartbeat_token
        if (
            state.leader_id != state.node_id or state.voted_for != state.node_id
            or type(state.current_term) is not int or state.current_term <= 0
            or type(token) is not int or token <= 0 or start is None
            or start.term != state.current_term
            or not 1 <= start.noop_index <= state.last_log_index
            or start.noop_index != start.previous_log_index + 1
            or self._store.term_at(start.noop_index) != state.current_term
            or self._store.term_at(start.previous_log_index) != start.previous_log_term
        ):
            raise StorageError("Missing or inconsistent leader generation")
        generation = state.current_term, token
        if generation != self._generation:
            # Validate the actual durable leader-start command once per
            # generation. Later tail appends cannot replace this entry.
            suffix = self._store.entries_from(start.noop_index)
            if not suffix or suffix[0].index != start.noop_index or (
                suffix[0].command.type != CommandType.NOOP
                or suffix[0].term != state.current_term
            ):
                raise StorageError("Leader-start entry is not a durable NOOP")
        return generation

    @staticmethod
    def _observe_future(future: asyncio.Future) -> None:
        # A caller can be cancelled just as retirement sets an exception.
        # Retrieve it even if nobody remains to await the future.
        if not future.cancelled():
            future.exception()

    def _forget_locked(self, record: _Waiter) -> None:
        self._waiters.pop(record.future, None)
        if record.entry is not None:
            self._appended.pop(record.entry.index, None)

    def _unknown_locked(self, record: _Waiter, reason: str) -> None:
        if not record.future.done():
            record.future.set_exception(ProposalOutcomeUnknown(record.request_id, reason))
        self._forget_locked(record)

    def _prune_locked(self) -> None:
        now = self._loop.time()
        for record in tuple(self._waiters.values()):
            if record.future.done():
                self._forget_locked(record)
            elif now >= record.deadline:
                self._unknown_locked(record, "deadline expired")

    def retire_locked(self) -> None:
        """Retire waiters before the queue cancels any pending futures."""
        for record in tuple(self._waiters.values()):
            self._unknown_locked(record, "leadership or runtime retired")
        self._generation = None
        # Term zero occurs before the first election. Queue API requires >0.
        if self._state.current_term > 0:
            self._queue.cancel_pending(self._state.current_term)
        self._wake.set()

    def _pending_count(self) -> int:
        return sum(record.entry is None for record in self._waiters.values())

    def _clock_guard_locked(self, *, admission: bool = False) -> None:
        self._check_available()
        limit = RpcOrderingHooks.MAX_RPC_TIMESTAMP - int(admission)
        if self._clock.value >= limit:
            raise OverflowError("Proposal would exhaust the operational RPC clock")

    @staticmethod
    def _validate_client(command: Command) -> Command:
        owned = _owned_client_command(command)
        if any(
            not value.strip() for value in owned.payload.values()
            if isinstance(value, str)
        ):
            raise ValueError("Proposal identifiers must not be blank")
        return owned

    async def submit(self, command: Command, *, timeout: float = 3.0) -> AppliedResult:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Proposal controller requires its owning loop")
        duration = _finite_seconds(timeout, "Submission timeout")
        if duration <= 0:
            raise ValueError("Submission timeout must be positive")
        deadline = self._loop.time() + duration
        owned = self._validate_client(command)
        request_id = owned.payload["request_id"]
        record = None
        try:
            async with asyncio.timeout_at(deadline):
                async with self._lock:
                    self._check_available()
                    if self._loop.time() >= deadline:
                        raise ProposalOutcomeUnknown(request_id, "deadline before admission")
                    try:
                        generation = self._active_generation_locked()
                        if generation != self._generation:
                            self.retire_locked()
                            self._generation = generation
                        if generation is None:
                            hint = self._state.leader_id
                            raise NotLeaderError(hint if hint in self._config.peers else None)
                        self._prune_locked()
                        before = self._snapshot_locked()
                        if (
                            len(self._waiters) >= self.CAPACITY
                            or before.last_log_index - before.last_applied
                            + self._pending_count() >= self.CAPACITY
                        ):
                            raise QueueFullError("Proposal or unapplied log capacity exhausted")
                        self._clock_guard_locked(admission=True)
                        if self._loop.time() >= deadline:
                            raise ProposalOutcomeUnknown(request_id, "deadline before admission")
                        # Capture the expected next durable tick, without ticking
                        # independently of the queue. Everything is lock-held.
                        expected = owned.model_copy(deep=True)
                        expected.ordering_key = OrderingKey(
                            logical_timestamp=self._clock.value + 1,
                            node_id=self._state.node_id, request_id=request_id,
                        )
                        future = self._queue.enqueue(owned, generation[0])
                        if isinstance(future, asyncio.Future):
                            future.add_done_callback(self._observe_future)
                        if (
                            not isinstance(future, asyncio.Future)
                            or future.get_loop() is not self._loop
                            or future.done() or future in self._waiters
                        ):
                            raise StorageError("Queue did not return a new pending future")
                        record = _Waiter(generation, expected, deadline, future)
                        self._waiters[future] = record
                        if self._clock.value != expected.ordering_key.logical_timestamp:
                            raise StorageError("Queue clock tick differs from durable ingress key")
                        self._clock_guard_locked()
                        self._wake.set()
                    except (NotLeaderError, QueueFullError, ProposalOutcomeUnknown):
                        raise
                    except Exception as exc:
                        self._fail_locked(exc)
                        if record is not None:
                            raise ProposalOutcomeUnknown(request_id, "local admission failure") from exc
                        # Runtime owns the pre-admission unavailable exception.
                        self._check_available()
                        raise
                # Never await commitment with the Raft lock held. Caller
                # cancellation cancels only this future, not replication.
                result = await record.future
                if self._loop.time() >= deadline:
                    raise ProposalOutcomeUnknown(request_id, "deadline expired")
                return result
        except TimeoutError as exc:
            raise ProposalOutcomeUnknown(request_id, "deadline expired") from exc
        finally:
            if record is not None:
                if not record.future.done():
                    record.future.cancel()
                # No blocking cleanup on a contended lock. The worker or
                # next admission prunes done records before any new append.
                self._wake.set()

    def _drain_locked(self) -> bool:
        """One queue-owned batch; return whether undrained work remains."""
        self._check_available()
        self._prune_locked()
        generation = self._active_generation_locked()
        if generation != self._generation:
            self.retire_locked()
            self._generation = generation
        if generation is None:
            return False
        if not self._pending_count():
            self._queue.invalidate(generation[0])  # prune done queue futures
            return False
        self._clock_guard_locked()
        before = self._snapshot_locked()
        batch = self._queue.drain(generation[0])
        if len(batch) > self.BATCH_SIZE:
            raise StorageError("Queue exceeded maximum batch size")
        selected = []
        seen = set()
        for item in batch:
            if item.future.done():
                continue
            record = self._waiters.get(item.future)
            if (
                record is None or item.future in seen or record.entry is not None
                or record.generation != generation or item.term != generation[0]
                or item.command != record.command
            ):
                raise StorageError("Queue transferred an inconsistent proposal")
            seen.add(item.future)
            if self._loop.time() >= record.deadline:
                self._unknown_locked(record, "deadline before append")
                continue
            selected.append(record)
        if not selected:
            return bool(self._pending_count())
        if before.last_log_index - before.last_applied + self._pending_count() > self.CAPACITY:
            raise StorageError("Proposal backlog reservation exceeded")
        if before.last_log_index + len(selected) > 2**63 - 1:
            raise StorageError("Raft log index capacity exhausted")
        self._clock_guard_locked()
        # Recheck deadlines immediately before the indivisible SQLite attempt.
        for record in tuple(selected):
            if record.future.done() or self._loop.time() >= record.deadline:
                self._unknown_locked(record, "deadline before append")
                selected.remove(record)
        if not selected:
            return bool(self._pending_count())
        entries = [
            LogEntry(index=before.last_log_index + offset, term=generation[0],
                     command=record.command.model_copy(deep=True))
            for offset, record in enumerate(selected, 1)
        ]
        if not self._store.append_or_replace(
            before.last_log_index, before.last_log_term, entries,
        ):
            raise StorageError("Exact-tail proposal append failed")
        after = self._store.load()
        if (
            self._store._db.in_transaction
            or after != replace(before, last_log_index=entries[-1].index,
                                last_log_term=generation[0])
            or self._store.entries_from(entries[0].index) != entries
        ):
            raise StorageError("Unexpected durable proposal append")
        self._state.last_log_index = after.last_log_index
        self._state.last_log_term = after.last_log_term
        for record, entry in zip(selected, entries, strict=True):
            record.entry = entry
            self._appended[entry.index] = record
        self._clock_guard_locked()
        self._prune_locked()
        return bool(self._pending_count())

    async def run(self) -> None:
        """Sleep while idle; use the queue's window while pending work exists."""
        while True:
            await self._wake.wait()
            async with self._lock:
                self._wake.clear()
                more = self._drain_locked()
            if more:
                # Do not use asyncio.timeout() around this worker: it
                # transiently cancels the task, which the runtime correctly
                # treats as an unexpected worker cancellation. A single
                # event-loop wake handle neither cancels the worker nor
                # creates a second background task.
                wake = self._loop.call_later(self.WINDOW_SECONDS, self._wake.set)
                try:
                    await self._wake.wait()
                finally:
                    wake.cancel()

    def on_applied_locked(self, results: list[AppliedResult]) -> None:
        """Validate the complete notification before resolving any future."""
        self._clock_guard_locked()
        self._prune_locked()
        generation = self._active_generation_locked()
        if generation != self._generation:
            self.retire_locked()
            return
        if generation is None:
            return
        snapshot = self._snapshot_locked()
        expected = {
            index: record for index, record in self._appended.items()
            if index <= snapshot.last_applied and record.generation == generation
        }
        if not expected:
            return
        matched = {}
        if not isinstance(results, list):
            raise StorageError("Invalid applied result notification")
        for result in results:
            if not isinstance(result, AppliedResult):
                raise StorageError("Invalid applied result")
            if result.log_index not in expected:
                continue
            record = expected[result.log_index]
            if (
                result.log_index in matched or result.log_term != record.entry.term
                or result.request_id != record.request_id
                or type(result.log_index) is not int or type(result.log_term) is not int
                or result.log_index > snapshot.commit_index
            ):
                raise StorageError("Inconsistent applied proposal result")
            matched[result.log_index] = result
        if matched.keys() != expected.keys():
            raise StorageError("Missing applied proposal result")
        # Entry identity was verified after exact-tail append; check the
        # persisted suffix as well before delivering these invocation results.
        durable = {e.index: e for e in self._store.entries_from(min(expected))}
        if any(durable.get(index) != record.entry for index, record in expected.items()):
            raise StorageError("Applied proposal command identity changed")
        self._clock_guard_locked()
        self._prune_locked()
        for index, result in matched.items():
            record = expected[index]
            if not record.future.done():
                record.future.set_result(result)
                self._forget_locked(record)
