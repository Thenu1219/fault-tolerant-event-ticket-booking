"""Own a single live Raft node and its event-loop-bound resources."""

import asyncio
import logging
import sqlite3
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import TypeVar

import httpx

from src.common.schemas import (
    AppendEntries, AppendResponse, Command, NodeRole, NodeStatus, RequestVote,
    RpcEnvelope, VoteResponse,
)
from src.config import NodeConfig
from src.consensus.append import AppendController, _validate_append_request
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.consensus.proposal import ProposalController
from src.fault_tolerance.faults import FaultController, PeerFaultRejected
from src.fault_tolerance.timers import RaftTimers
from src.fault_tolerance.transport import PeerTransport
from src.ordering.hooks import InvalidIncomingRpcError, RpcOrderingHooks, RpcPayload
from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.queue import PendingQueue
from src.ordering.skew_control import ClockControl
from src.replication.recovery import restore_and_replay, validate_recovery_state
from src.replication.schema import DatabaseIdentity, initialize
from src.replication.state_machine import AppliedResult, BookingStateMachine
from src.replication.storage import SQLiteStore, StorageError


logger = logging.getLogger(__name__)
RequestT = TypeVar("RequestT", RequestVote, AppendEntries)
ResponseT = TypeVar("ResponseT", VoteResponse, AppendResponse)


class NodeUnavailable(RuntimeError):
    """The local runtime must not accept or acknowledge protocol work."""


class InvalidPeerRequest(ValueError):
    """A malformed inbound request rejected before protocol execution."""


class NodeRuntime:
    """Assemble existing mechanisms; never perform a second Raft algorithm.

    Instances are single-use and belong to one running event loop. Local
    SQLite/clock operations are synchronous; controller awaits and timer
    draining are always outside the shared protocol lock.
    """

    def __init__(self, config: NodeConfig, *, enable_faults: bool = False) -> None:
        if type(enable_faults) is not bool:
            raise ValueError("Invalid fault enablement")
        self.config = config
        self._enable_faults = enable_faults
        self.faults: FaultController | None = None
        self.clock_control: ClockControl | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._phase = "new"
        self.failure: Exception | None = None
        self._failure_applied = False
        self._startup_finished = asyncio.Event()
        self._startup_finished.set()
        self._handlers_idle = asyncio.Event()
        self._handlers_idle.set()
        self._handlers: set[asyncio.Task] = set()
        self._callbacks: set[asyncio.Task] = set()
        self._cleanup_task: asyncio.Task[None] | None = None
        self._supervisor: asyncio.Task[None] | None = None
        self.protocol_lock: asyncio.Lock | None = None
        self.db: sqlite3.Connection | None = None
        self.store: SQLiteStore | None = None
        self.clock: PersistentLamportClock | None = None
        self.hooks: RpcOrderingHooks | None = None
        self.state: RaftState | None = None
        self.machine: BookingStateMachine | None = None
        self.client: httpx.AsyncClient | None = None
        self.transport: PeerTransport | None = None
        self.timers: RaftTimers | None = None
        self.election: ElectionController | None = None
        self.append: AppendController | None = None
        self.queue: PendingQueue | None = None
        self.proposal: ProposalController | None = None
        self._proposal_worker: asyncio.Task[None] | None = None

    def _require_loop(self) -> None:
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("Node runtime must use its owning event loop")

    async def start(self) -> None:
        """Recover durable state, assemble all components, then arm election."""
        if self._phase != "new":
            raise RuntimeError("Node runtime instances can only start once")
        self._loop = asyncio.get_running_loop()
        self._phase = "starting"
        self._startup_finished.clear()
        try:
            if not isinstance(self.config, NodeConfig):
                raise ValueError("Invalid node configuration")
            # Revalidate a snapshot even when a caller supplies a model instance.
            self.config = NodeConfig.model_validate(
                self.config.model_dump(mode="python", warnings="error"),
                strict=True, extra="forbid",
            )
            if self._enable_faults:
                self.faults = FaultController(self.config)
                self.clock_control = ClockControl(self.config)
            path = self.config.db_path
            if str(path) == ":memory:":
                raise ValueError("A durable database file is required")
            path = path.resolve()
            existed = path.exists()
            if existed and not path.is_file():
                raise ValueError("Database path must be a regular file")
            path.parent.mkdir(parents=True, exist_ok=True)
            identity = DatabaseIdentity.from_members(
                self.config.node_id, self.config.cluster_members.keys(),
            )
            self.db = (
                sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)
                if existed else sqlite3.connect(path)
            )
            # initialize() creates and seeds a DB with no user tables. An
            # existing empty file may be a truncated DB; never reseed it.
            if existed and self.db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' LIMIT 1"
            ).fetchone() is None:
                raise StorageError("Existing database has no initialized tables")
            # Existing files must pass the read-only audit before even a
            # persistent journal-mode change. Revalidation at replay is
            # intentional; no other process may own this node's volume.
            if existed:
                self.db.execute("PRAGMA foreign_keys = ON")
                preflight = validate_recovery_state(self.db, identity=identity)
                if preflight.voted_for is not None and preflight.voted_for not in identity.member_ids:
                    raise StorageError("Persisted vote is not a configured member")
                if SQLiteStore(self.db).load_clock() >= RpcOrderingHooks.MAX_RPC_TIMESTAMP:
                    raise OverflowError("Persisted RPC clock is exhausted")
            initialize(self.db, identity=identity)
            self.store = SQLiteStore(self.db)
            vote = self.store.load().voted_for
            if vote is not None and vote not in self.config.cluster_members:
                raise StorageError("Persisted vote is not a configured member")
            snapshot = restore_and_replay(self.db, identity=identity)
            self.state = RaftState(self.config.node_id, self.store)
            self.state.restore(snapshot)
            self.machine = BookingStateMachine(self.db)
            self.clock = PersistentLamportClock(self.store)
            if self.clock.value >= RpcOrderingHooks.MAX_RPC_TIMESTAMP:
                raise OverflowError("Persisted RPC clock is exhausted")
            self.hooks = RpcOrderingHooks(self.config.node_id, self.clock)
            self.protocol_lock = asyncio.Lock()
            self.client = httpx.AsyncClient(trust_env=False)
            self.transport = PeerTransport(
                self.config, self.client, self._stamp, self._observe,
                **({"faults": self.faults} if self.faults is not None else {}),
            )
            self.timers = RaftTimers(
                self.config, self._on_timeout, self._on_heartbeat,
            )
            self.election = ElectionController(
                self.config, self.state, self.store, self.transport, self.timers,
                protocol_lock=self.protocol_lock,
                on_leadership_lost_locked=self._retire_proposals_locked,
            )
            self.queue = PendingQueue(self.config.node_id, self.clock)
            self.proposal = ProposalController(
                self.config, self.state, self.store, self.election, self.queue,
                protocol_lock=self.protocol_lock, check_available=self.check_available,
                fail_locked=self._proposal_failure_locked,
            )
            self.append = AppendController(
                self.config, self.state, self.store, self.transport,
                self.election, self.machine, protocol_lock=self.protocol_lock,
                on_applied_locked=self.proposal.on_applied_locked,
            )
            # Fully assembled before the first callback can run. The app does
            # not publish this runtime until start() successfully returns.
            self._phase = "running"
            await self.election.arm_election()
            self.check_available()
            self._proposal_worker = asyncio.create_task(self._run_proposals())
            self._supervisor = asyncio.create_task(self._supervise())
            logger.info("Raft node %s restored and started", self.config.node_id)
        except BaseException as exc:
            if isinstance(exc, Exception):
                self._record_failure(exc)
            # A concurrent stop can wait for assembly without deadlocking
            # against startup's own error cleanup.
            self._startup_finished.set()
            try:
                await self.stop()
            except BaseException as cleanup_error:
                exc.add_note(f"Startup cleanup also failed: {cleanup_error}")
            raise
        finally:
            self._startup_finished.set()

    def _record_failure(self, error: Exception) -> None:
        # Synchronous outbound hooks cannot await the protocol lock. Close
        # the gate immediately; the async caller/supervisor invalidates
        # controller state under the lock.
        if self._phase not in ("closing", "stopped") and self.failure is None:
            self.failure = error
            logger.error("Local Raft runtime failed", exc_info=(
                type(error), error, error.__traceback__,
            ))

    def _known_failure(self) -> Exception | None:
        if self.failure is not None:
            return self.failure
        if self.timers is None or self.state is None or self.clock is None:
            return RuntimeError("Node runtime not assembled")
        if self._supervisor is not None and self._supervisor.done():
            return RuntimeError("Failure observer stopped unexpectedly")
        if self._proposal_worker is not None and (
            self._proposal_worker.done() or self._proposal_worker.cancelling()
        ):
            return RuntimeError("Proposal worker stopped unexpectedly")
        if self.timers.failure is not None:
            return self.timers.failure
        if self.timers.closed or not self.state.available:
            return RuntimeError("Raft protocol is unavailable")
        try:
            if self.clock.value >= RpcOrderingHooks.MAX_RPC_TIMESTAMP:
                return OverflowError("Local RPC clock is exhausted")
        except Exception as exc:
            return exc
        return None

    def check_available(self) -> None:
        """Reject new work immediately, including known scheduler failures."""
        if self._phase != "running":
            raise NodeUnavailable("Node runtime unavailable")
        self._require_loop()
        failure = self._known_failure()
        if failure is not None:
            self._record_failure(failure)
            raise NodeUnavailable("Node runtime unavailable") from failure

    def _invalidate_locked(self, error: Exception) -> None:
        if self.election is not None:
            self.election._fail_closed_locked(error)
        elif self.state is not None:
            self.state.available = False
            self.state.role = NodeRole.FOLLOWER
            self.state.leader_id = None

    def _retire_proposals_locked(self) -> None:
        if self.proposal is not None:
            self.proposal.retire_locked()

    def _proposal_failure_locked(self, error: Exception) -> None:
        self._record_failure(error)
        self._invalidate_locked(error)
        self._failure_applied = True

    async def _run_proposals(self) -> None:
        assert self.proposal is not None
        try:
            await self.proposal.run()
            if self._phase == "running":
                await self._fail_closed(RuntimeError("Proposal worker exited"))
        except asyncio.CancelledError:
            if self._phase == "running":
                await self._fail_closed(RuntimeError("Proposal worker cancelled"))
            raise
        except Exception as exc:
            if self._phase == "running":
                await self._fail_closed(exc)

    async def _fail_closed(self, error: Exception) -> None:
        self._record_failure(error)
        if self.protocol_lock is not None:
            async with self.protocol_lock:
                if self.failure is not None and not self._failure_applied:
                    self._invalidate_locked(self.failure)
                    self._failure_applied = True

    async def _supervise(self) -> None:
        """Observe local scheduler failure; not another Raft timer loop."""
        try:
            while self._phase == "running":
                failure = self._known_failure()
                if failure is not None:
                    await self._fail_closed(failure)
                    return
                await asyncio.sleep(0.05)
        except asyncio.CancelledError:
            if self._phase == "running":
                await self._fail_closed(RuntimeError("Failure observer cancelled"))
            raise
        except Exception as exc:
            await self._fail_closed(exc)

    def _trace_before(self) -> int | None:
        control = self.clock_control
        if control is None or not control.capture_enabled:
            return None
        try:
            assert self.clock is not None
            return self.clock.value
        except Exception:
            control.diagnostic_failure()
            return None

    def _trace_after(self, envelope: RpcEnvelope, before: int | None, *, receive: bool) -> None:
        control = self.clock_control
        if before is None or control is None:
            return
        try:
            assert self.clock is not None
            record = control.record_receive if receive else control.record_send
            record(envelope, local_before=before, local_after=self.clock.value)
        except Exception:
            control.diagnostic_failure()

    def _stamp(self, payload: RpcPayload, *, correlation_id: str | None = None):
        self.check_available()
        assert self.hooks is not None
        before = self._trace_before()
        try:
            envelope = self.hooks.stamp(payload, correlation_id=correlation_id)
        except Exception as exc:
            self._record_failure(exc)
            raise
        self._trace_after(envelope, before, receive=False)
        return envelope

    def _observe(self, envelope: RpcEnvelope) -> None:
        self.check_available()
        assert self.hooks is not None
        before = self._trace_before()
        try:
            self.hooks.observe(envelope)
            self.check_available()
        except InvalidIncomingRpcError:
            # Bad remote data is not a local persistence failure.
            raise
        except Exception as exc:
            self._record_failure(exc)
            raise
        self._trace_after(envelope, before, receive=True)

    async def _callback(self, callback: Callable[[int], Awaitable[None]], token: int) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._callbacks.add(task)
        try:
            try:
                self.check_available()
            except NodeUnavailable:
                return
            await callback(token)
        except asyncio.CancelledError:
            raise  # Existing timer generation/shutdown owns cancellation.
        except Exception as exc:
            await self._fail_closed(exc)
            raise
        finally:
            self._callbacks.discard(task)

    async def _on_timeout(self, token: int) -> None:
        assert self.election is not None
        await self._callback(self.election.on_timeout, token)

    async def _on_heartbeat(self, token: int) -> None:
        assert self.append is not None
        await self._callback(self.append.on_heartbeat, token)

    @asynccontextmanager
    async def _operation(self):
        """Track inbound/status work until its last possible resource use."""
        self.check_available()
        task = asyncio.current_task()
        assert task is not None
        if task in self._handlers:
            raise RuntimeError("Nested node operation")
        self._handlers.add(task)
        self._handlers_idle.clear()
        try:
            yield
        finally:
            self._handlers.remove(task)
            if not self._handlers:
                self._handlers_idle.set()

    def _validate_peer(self, envelope: RpcEnvelope, claimed_id: str) -> None:
        if (
            envelope.sender_id not in self.config.peers
            or envelope.sender_id != claimed_id
            or envelope.correlation_id is not None
        ):
            raise InvalidPeerRequest("Invalid request peer identity or correlation")

    async def receive_vote(self, envelope: RpcEnvelope[RequestVote]) -> RpcEnvelope[VoteResponse]:
        self.check_available()
        assert self.election is not None
        try:
            self._validate_peer(envelope, envelope.payload.candidate_id)
            self.election._validate_vote_request(envelope.payload)
        except ValueError as exc:
            raise InvalidPeerRequest("Invalid vote request") from exc
        return await self._receive(envelope, self.election.on_vote)

    async def receive_append(self, envelope: RpcEnvelope[AppendEntries]) -> RpcEnvelope[AppendResponse]:
        self.check_available()
        assert self.append is not None
        try:
            self._validate_peer(envelope, envelope.payload.leader_id)
            _validate_append_request(envelope.payload)
        except ValueError as exc:
            raise InvalidPeerRequest("Invalid append request") from exc
        return await self._receive(envelope, self.append.on_append)

    async def _receive(
        self,
        envelope: RpcEnvelope[RequestT],
        dispatch: Callable[[RequestT], Awaitable[ResponseT]],
    ) -> RpcEnvelope[ResponseT]:
        async with self._operation():
            assert self.protocol_lock is not None
            try:
                async with self.protocol_lock:
                    self.check_available()
                    revision = (self.faults.check_inbound(envelope.sender_id)
                                if self.faults is not None else None)
                    try:
                        self._observe(envelope)
                    except InvalidIncomingRpcError as exc:
                        raise InvalidPeerRequest("Invalid RPC ordering metadata") from exc
                    self.check_available()
                # Both controllers acquire this lock themselves. No lock
                # is held across dispatch or network I/O.
                response = await dispatch(envelope.payload)
                async with self.protocol_lock:
                    if self.faults is not None:
                        self.faults.check_reply(envelope.sender_id, revision)
                    return self._stamp(response, correlation_id=envelope.message_id)
            except (InvalidPeerRequest, PeerFaultRejected, asyncio.CancelledError):
                raise
            except NodeUnavailable:
                if self.failure is not None:
                    await self._fail_closed(self.failure)
                raise
            except Exception as exc:
                await self._fail_closed(exc)
                raise NodeUnavailable("Node runtime unavailable") from exc

    async def submit(self, command: Command, *, timeout: float = 3.0) -> AppliedResult:
        """Submit a client command; return only its exact durable applied result."""
        if not self._startup_finished.is_set():
            raise NodeUnavailable("Node runtime unavailable")
        async with self._operation():
            assert self.proposal is not None
            return await self.proposal.submit(command, timeout=timeout)

    async def status(self) -> NodeStatus:
        """Return coherent local diagnostic state, not a quorum proof."""
        async with self._operation():
            assert self.protocol_lock is not None and self.state is not None
            assert self.clock is not None
            try:
                async with self.protocol_lock:
                    self.check_available()
                    state = self.state
                    return NodeStatus(
                        node_id=state.node_id, role=state.role, term=state.current_term,
                        leader_id=state.leader_id, commit_index=state.commit_index,
                        last_applied=state.last_applied, last_log_index=state.last_log_index,
                        lamport=self.clock.value,
                    )
            except (NodeUnavailable, asyncio.CancelledError):
                raise
            except Exception as exc:
                await self._fail_closed(exc)
                raise NodeUnavailable("Node runtime unavailable") from exc

    async def stop(self) -> None:
        """Idempotently drain before closing, even if a caller is cancelled."""
        if self._loop is None:
            self._loop = asyncio.get_running_loop()
        self._require_loop()
        current = asyncio.current_task()
        if (current in self._handlers or current in self._callbacks
                or current is self._supervisor or current is self._proposal_worker):
            raise RuntimeError("Runtime shutdown requires an external lifecycle task")
        if self._cleanup_task is None:
            # Close admission synchronously, before any cleanup can suspend.
            self._phase = "closing"
            self._cleanup_task = asyncio.create_task(self._cleanup())
        # A shield alone is insufficient: the caller must wait until shared
        # cleanup finishes even when repeatedly cancelled.
        cancelled = False
        while not self._cleanup_task.done():
            try:
                await asyncio.shield(self._cleanup_task)
            except asyncio.CancelledError:
                cancelled = True
        self._cleanup_task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _cleanup(self) -> None:
        await self._startup_finished.wait()
        errors: list[Exception] = []
        stopping = RuntimeError("Node runtime stopping")
        try:
            if self.protocol_lock is not None:
                async with self.protocol_lock:
                    self._invalidate_locked(stopping)
                    self._retire_proposals_locked()
            else:
                self._invalidate_locked(stopping)
        except Exception as exc:
            errors.append(exc)
        # No lock while awaiting tasks whose cleanup may acquire it.
        if self._proposal_worker is not None:
            self._proposal_worker.cancel()
            result, = await asyncio.gather(self._proposal_worker, return_exceptions=True)
            if isinstance(result, Exception):
                errors.append(result)
        if self._supervisor is not None:
            self._supervisor.cancel()
            result, = await asyncio.gather(self._supervisor, return_exceptions=True)
            if isinstance(result, Exception):
                errors.append(result)
        if self.timers is not None:
            try:
                await self.timers.stop()
            except Exception as exc:
                errors.append(exc)
                # Do not release resources if the scheduler could still use
                # them. Its owner must investigate/restart the process.
                logger.exception("Could not drain Raft timers; resources retained")
                raise ExceptionGroup("Runtime scheduler cleanup failed", errors)
        await self._handlers_idle.wait()
        if self.client is not None:
            try:
                await self.client.aclose()
            except Exception as exc:
                errors.append(exc)
        if self.db is not None:
            try:
                self.db.close()
            except Exception as exc:
                errors.append(exc)
        self._phase = "stopped"
        logger.info("Raft node stopped")
        if errors:
            logger.error("Node shutdown had cleanup errors: %s", errors)
            raise ExceptionGroup("Node runtime cleanup failed", errors)
