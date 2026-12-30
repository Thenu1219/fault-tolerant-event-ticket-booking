"""Raft AppendEntries handling."""

import asyncio

from collections.abc import Callable
from dataclasses import dataclass

from pydantic import BaseModel, ValidationError

from src.common.schemas import (
    AppendEntries,
    AppendResponse,
    Command,
    LogEntry,
    NodeRole,
    RpcEnvelope,
)
from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.consensus.state import RaftState
from src.consensus.commit import select_commit_index
from src.fault_tolerance.transport import (
    PeerTransport,
    TransportError,
)
from src.replication.commands import validate_command
from src.replication.state_machine import AppliedResult, BookingStateMachine
from src.replication.storage import SQLiteStore, StorageError


MAX_RAFT_INTEGER = 2**63 - 1


def _validate_integer(
    value: int,
    *,
    minimum: int = 0,
) -> None:
    if type(value) is not int or not (
        minimum <= value <= MAX_RAFT_INTEGER
    ):
        raise ValueError("Invalid AppendEntries integer")


def _reject_unknown_model_fields(value: object) -> None:
    """Reject injected fields before Pydantic serialization can discard them."""
    if isinstance(value, BaseModel):
        unknown = vars(value).keys() - type(value).model_fields.keys()
        if unknown or value.model_extra:
            raise ValueError("Unexpected AppendEntries model fields")

        for item in vars(value).values():
            _reject_unknown_model_fields(item)

    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_unknown_model_fields(item)

    elif isinstance(value, dict):
        for item in value.values():
            _reject_unknown_model_fields(item)


def _validate_append_request(
    request: AppendEntries,
) -> AppendEntries:
    """Validate and copy an incoming request before protocol transitions."""

    if not isinstance(request, AppendEntries):
        raise ValueError("Invalid AppendEntries request")

    try:
        _reject_unknown_model_fields(request)

        if not isinstance(request.entries, list):
            raise ValueError("Invalid AppendEntries entries")

        for entry in request.entries:
            if not isinstance(entry, LogEntry):
                raise ValueError("Invalid log entry")

            if not isinstance(entry.command, Command):
                raise ValueError("Invalid command")

        validated = AppendEntries.model_validate(
            request.model_dump(
                mode="python",
                warnings="error",
            ),
            strict=True,
            extra="forbid",
        )

    except (
        ValidationError,
        ValueError,
        TypeError,
        AttributeError,
        RecursionError,
    ) as exc:
        raise ValueError("Invalid AppendEntries request") from exc

    _validate_integer(validated.term, minimum=1)
    _validate_integer(validated.prev_log_index)
    _validate_integer(validated.prev_log_term)
    _validate_integer(validated.leader_commit)

    if not validated.leader_id.strip():
        raise ValueError("Invalid leader identifier")

    if (
        (validated.prev_log_index == 0)
        != (validated.prev_log_term == 0)
    ):
        raise ValueError("Invalid preceding log sentinel")

    if validated.prev_log_term > validated.term:
        raise ValueError("Preceding term exceeds leader term")

    previous_term = validated.prev_log_term

    for index, entry in enumerate(
        validated.entries,
        start=validated.prev_log_index + 1,
    ):
        _validate_integer(entry.index, minimum=1)
        _validate_integer(entry.term, minimum=1)

        if entry.index != index:
            raise ValueError("Non-contiguous log entries")

        if not previous_term <= entry.term <= validated.term:
            raise ValueError("Invalid incoming log term")

        validate_command(entry.command)

        previous_term = entry.term

    return validated


@dataclass(frozen=True)
class _AppendAttempt:
    """Identify the exact log range sent to a peer."""

    peer_id: str
    generation: tuple[int, int]
    next_index: int
    matched_index: int


class AppendController:
    """Coordinate replication using the existing election protocol lock."""

    def __init__(
        self,
        config: NodeConfig,
        state: RaftState,
        storage: SQLiteStore,
        transport: PeerTransport,
        election: ElectionController,
        state_machine: BookingStateMachine,
        *,
        protocol_lock: asyncio.Lock,
        on_applied_locked: Callable[[list[AppliedResult]], None] | None = None,
    ) -> None:
        if (
            protocol_lock is not election._lock
            or config is not election._config
            or state is not election._state
            or storage is not election._storage
            or transport is not election._transport
            or state.node_id != config.node_id
            or state._storage is not storage
            or state_machine._db is not storage._db
        ):
            raise ValueError(
                "Append and election dependencies must match"
            )

        self._config = config
        self._state = state
        self._storage = storage
        self._transport = transport
        self._election = election
        self._machine = state_machine
        self._on_applied_locked = on_applied_locked
        self._lock = protocol_lock
        self._peers = frozenset(config.peers)
        self._leader_generation: tuple[int, int] | None = None

        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._inflight: dict[str, _AppendAttempt] = {}
        self._heartbeat_round: object | None = None

    def _establish_leader_locked(
        self,
        request: AppendEntries,
    ) -> bool:
        """Accept valid leader authority before checking its log prefix.

        Caller must hold the shared protocol lock and validate the request.
        """
        state = self._state

        if not state.available:
            raise RuntimeError("Raft state is unavailable")

        if request.leader_id not in self._peers:
            return False

        if request.term < state.current_term:
            return False

        try:
            if self._storage._db.in_transaction:
                raise StorageError(
                    "AppendEntries requires no active transaction"
                )

            if request.term == state.current_term and (
                state.role == NodeRole.LEADER
                or (
                    state.leader_id is not None
                    and state.leader_id != request.leader_id
                )
            ):
                raise StorageError(
                    "Conflicting leaders in the same term"
                )

            was_leader = state.role == NodeRole.LEADER

            state.step_down(request.term)

            if was_leader:
                self._election._cancel_heartbeat_locked()

            state.leader_id = request.leader_id

            self._election._reset_election_locked()

        except Exception as exc:
            self._election._fail_closed_locked(exc)
            raise

        return True

    def _reconcile_log_locked(
        self,
        request: AppendEntries,
    ) -> AppendResponse:
        """Reconcile the durable log; commit and application happen separately.

        Caller must hold the protocol lock and establish leader authority first.
        The returned result is internal until commit/application completes.
        """
        state = self._state
        store = self._storage

        try:
            before = store.load()

            if (
                before.current_term != state.current_term
                or before.voted_for != state.voted_for
                or before.commit_index != state.commit_index
                or before.last_applied != state.last_applied
                or before.last_log_index != state.last_log_index
                or before.last_log_term != state.last_log_term
            ):
                raise StorageError(
                    "Durable state does not match Raft cache"
                )

            prev = request.prev_log_index
            local_term = store.term_at(prev)

            if local_term != request.prev_log_term:
                if local_term is None:
                    if prev <= before.last_log_index:
                        raise StorageError(
                            "Unexpected gap in persisted Raft log"
                        )

                    hint = before.last_log_index + 1
                else:
                    hint = prev

                return AppendResponse(
                    term=state.current_term,
                    success=False,
                    match_index=0,
                    conflict_index=hint,
                )

            if request.entries:
                if not store.append_or_replace(
                    prev,
                    request.prev_log_term,
                    request.entries,
                ):
                    raise StorageError(
                        "Matched-prefix reconciliation rejected"
                    )

            matched = prev + len(request.entries)

            matched_term = (
                request.entries[-1].term
                if request.entries
                else request.prev_log_term
            )

            after = store.load()

            if (
                after.current_term != before.current_term
                or after.voted_for != before.voted_for
                or after.commit_index != before.commit_index
                or after.last_applied != before.last_applied
                or after.last_log_index < matched
                or store.term_at(matched) != matched_term
                or after.last_log_term > after.current_term
                or (
                    (after.last_log_index == 0)
                    != (after.last_log_term == 0)
                )
            ):
                raise StorageError(
                    "Unexpected durable state after reconciliation"
                )

            state.last_log_index = after.last_log_index
            state.last_log_term = after.last_log_term

            return AppendResponse(
                term=state.current_term,
                success=True,
                match_index=matched,
            )

        except Exception as exc:
            self._election._fail_closed_locked(exc)
            raise

    # Follower commit advancement
    def _persist_and_apply_commit_locked(
        self,
        new_commit: int,
    ) -> None:
        """Persist and apply a commit boundary already verified by the caller."""
        state = self._state
        store = self._storage

        if (
            type(new_commit) is not int
            or not (
                state.commit_index
                <= new_commit
                <= state.last_log_index
            )
        ):
            raise StorageError(
                "Invalid verified commit boundary"
            )

        if new_commit > state.commit_index:
            store.persist_commit(new_commit)

            state.commit_index = new_commit

        advanced = state.last_applied < new_commit
        results = []
        if advanced:
            results = self._machine.apply_through(new_commit)

        after = store.load()

        if (
            after.current_term != state.current_term
            or after.voted_for != state.voted_for
            or after.last_log_index != state.last_log_index
            or after.last_log_term != state.last_log_term
            or after.commit_index != new_commit
            or after.last_applied != new_commit
            or not (
                0 <= after.last_applied
                <= after.commit_index
                <= after.last_log_index
            )
        ):
            raise StorageError(
                "Unexpected durable state after commit"
            )

        state.commit_index = after.commit_index
        state.last_applied = after.last_applied
        if advanced and self._on_applied_locked is not None:
            if store._db.in_transaction:
                raise StorageError("Applied notification requires an idle connection")
            self._on_applied_locked(results)

    def _advance_follower_commit_locked(
        self,
        leader_commit: int,
        matched_index: int,
    ) -> None:
        """Commit only the prefix verified by the incoming request."""
        state = self._state

        try:
            new_commit = max(
                state.commit_index,
                min(leader_commit, matched_index),
            )

            self._persist_and_apply_commit_locked(
                new_commit
            )

        except Exception as exc:
            self._clear_leader_progress_locked()
            self._election._fail_closed_locked(exc)
            raise

    # Public AppendEntries handler
    async def on_append(
        self,
        request: AppendEntries,
    ) -> AppendResponse:
        """Handle validated AppendEntries under the shared protocol lock."""
        validated = _validate_append_request(request)

        async with self._lock:
            if not self._establish_leader_locked(validated):
                return AppendResponse(
                    term=self._state.current_term,
                    success=False,
                    match_index=0,
                )

            result = self._reconcile_log_locked(validated)

            if not result.success:
                return result

            self._advance_follower_commit_locked(
                validated.leader_commit,
                result.match_index,
            )

            return result


    def _clear_leader_progress_locked(self) -> None:
        """Discard all progress belonging to the previous leadership."""
        self._leader_generation = None

        self._next_index.clear()
        self._match_index.clear()
        self._inflight.clear()
        self._heartbeat_round = None

    def _sync_leader_progress_locked(
        self,
    ) -> tuple[int, int] | None:
        """Validate active leadership and initialize its per-peer progress."""
        state = self._state

        if not state.available or state.role != NodeRole.LEADER:
            self._clear_leader_progress_locked()
            return None

        try:
            if self._storage._db.in_transaction:
                raise StorageError(
                    "Replication requires no active transaction"
                )

            start = self._election.leader_start
            token = self._election.heartbeat_token

            if (
                start is None
                or token is None
                or start.term != state.current_term
                or state.leader_id != state.node_id
            ):
                raise StorageError(
                    "Missing active leader generation"
                )

            snapshot = self._storage.load()

            if (
                snapshot.current_term != state.current_term
                or snapshot.voted_for != state.voted_for
                or snapshot.voted_for != state.node_id
                or snapshot.last_log_index != state.last_log_index
                or snapshot.last_log_term != state.last_log_term
                or snapshot.commit_index != state.commit_index
                or snapshot.last_applied != state.last_applied
                or not 1 <= start.noop_index <= snapshot.last_log_index
                or start.noop_index != start.previous_log_index + 1
                or self._storage.term_at(start.noop_index) != start.term
            ):
                raise StorageError(
                    "Durable leader state does not match Raft cache"
                )

            generation = (state.current_term, token)

            if generation != self._leader_generation:
                self._clear_leader_progress_locked()

                self._next_index = {
                    peer_id: snapshot.last_log_index + 1
                    for peer_id in self._peers
                }

                self._match_index = {
                    peer_id: 0
                    for peer_id in self._peers
                }

                self._leader_generation = generation

            return generation

        except Exception as exc:
            self._clear_leader_progress_locked()
            self._election._fail_closed_locked(exc)
            raise


    # Outbound request preparation
    def _prepare_append_locked(
        self,
        peer_id: str,
    ) -> tuple[_AppendAttempt, AppendEntries] | None:
        """Capture one request and reserve its peer for the active generation."""
        if (
            not isinstance(peer_id, str)
            or peer_id not in self._peers
        ):
            raise ValueError("Invalid replication peer")

        generation = self._sync_leader_progress_locked()

        if generation is None or peer_id in self._inflight:
            return None

        state = self._state
        store = self._storage

        try:
            next_index = self._next_index[peer_id]
            known_match = self._match_index[peer_id]

            last = state.last_log_index

            if (
                type(next_index) is not int
                or type(known_match) is not int
                or not 0 <= known_match < next_index <= last + 1
            ):
                raise StorageError(
                    "Invalid replication progress"
                )

            prev = next_index - 1
            prev_term = store.term_at(prev)

            if prev_term is None:
                raise StorageError(
                    "Missing preceding leader log entry"
                )

            entries = (
                store.entries_from(next_index)
                if next_index <= last
                else []
            )

            if len(entries) != last - prev:
                raise StorageError(
                    "Unexpected leader log suffix length"
                )

            request = _validate_append_request(
                AppendEntries(
                    term=state.current_term,
                    leader_id=state.node_id,
                    prev_log_index=prev,
                    prev_log_term=prev_term,
                    entries=entries,
                    leader_commit=state.commit_index,
                )
            )

            end_term = (
                entries[-1].term
                if entries
                else prev_term
            )

            if end_term != state.last_log_term:
                raise StorageError(
                    "Unexpected leader log suffix term"
                )

            attempt = _AppendAttempt(
                peer_id=peer_id,
                generation=generation,
                next_index=next_index,
                matched_index=prev + len(entries),
            )

            self._inflight[peer_id] = attempt

            return attempt, request

        except Exception as exc:
            self._clear_leader_progress_locked()
            self._election._fail_closed_locked(exc)
            raise


    async def _cleanup_reservation(
        self,
        cleanup: Callable[[], None],
    ) -> None:
        """Release a reservation under the lock even after repeated cancellation."""
        cancelled = False

        while True:
            try:
                async with self._lock:
                    cleanup()
                break
            except asyncio.CancelledError:
                cancelled = True

        if cancelled:
            raise asyncio.CancelledError


    # Asynchronous RPC sending
    async def _send_append_once(
        self,
        peer_id: str,
        *,
        expected_generation: tuple[int, int] | None = None,
    ) -> tuple[_AppendAttempt, RpcEnvelope] | None:
        """Send one RPC and process its response before releasing the peer."""
        async with self._lock:
            if expected_generation is not None and expected_generation != (
                self._state.current_term,
                self._election.heartbeat_token,
            ):
                return None

            prepared = self._prepare_append_locked(peer_id)

        if prepared is None:
            return None

        attempt, request = prepared

        try:
            try:
                envelope = await self._transport.call(
                    peer_id,
                    "append",
                    request,
                )

            except TransportError:
                return None

            except Exception as exc:
                async with self._lock:
                    self._clear_leader_progress_locked()
                    self._election._fail_closed_locked(exc)

                raise

            async with self._lock:
                self._process_append_reply_locked(
                    attempt,
                    envelope,
                )

            return attempt, envelope

        finally:
            def release_attempt() -> None:
                if self._inflight.get(peer_id) is attempt:
                    del self._inflight[peer_id]

            await self._cleanup_reservation(release_attempt)

    # Response validation
    @staticmethod
    def _validated_append_reply(
        peer_id: str,
        envelope: RpcEnvelope,
    ) -> AppendResponse | None:
        """Validate reply identity, type and supported integer bounds."""
        if (
            not isinstance(envelope, RpcEnvelope)
            or envelope.sender_id != peer_id
            or not isinstance(envelope.payload, AppendResponse)
        ):
            return None

        try:
            _reject_unknown_model_fields(envelope)

            validated = RpcEnvelope[AppendResponse].model_validate(
                envelope.model_dump(
                    mode="python",
                    warnings="error",
                ),
                strict=True,
                extra="forbid",
            )

        except (
            ValidationError,
            ValueError,
            TypeError,
            AttributeError,
            RecursionError,
        ):
            return None

        response = validated.payload

        if (
            not 0 <= response.term <= MAX_RAFT_INTEGER
            or not 0 <= response.match_index <= MAX_RAFT_INTEGER
            or (
                response.conflict_index is not None
                and not 1 <= response.conflict_index <= MAX_RAFT_INTEGER
            )
        ):
            return None

        return response


# Higher-term handling and progress updates
    def _process_append_reply_locked(
        self,
        attempt: _AppendAttempt,
        envelope: RpcEnvelope,
    ) -> None:
        """Observe higher terms and accept only current, verified progress."""
        peer_id = attempt.peer_id

        if peer_id not in self._peers:
            return

        response = self._validated_append_reply(
            peer_id,
            envelope,
        )

        if response is None:
            return

        # A malformed acknowledgement is not a valid higher-term response.
        # Validate against the original attempt, even if its generation is old.
        if response.success:
            if (
                response.term != attempt.generation[0]
                or response.conflict_index is not None
                or response.match_index != attempt.matched_index
            ):
                return
        elif response.match_index != 0:
            return

        state = self._state

        if not state.available:
            self._clear_leader_progress_locked()
            return

        try:
            if response.term > state.current_term:
                was_leader = state.role == NodeRole.LEADER

                state.step_down(response.term)

                self._clear_leader_progress_locked()

                if was_leader:
                    self._election._cancel_heartbeat_locked()

                self._election._reset_election_locked()

                return

            generation = self._sync_leader_progress_locked()

            if (
                generation is None
                or attempt.generation != generation
                or response.term != state.current_term
                or self._inflight.get(peer_id) is not attempt
                or self._next_index[peer_id] != attempt.next_index
            ):
                return

            known_match = self._match_index[peer_id]

            if response.success:
                if (
                    not (
                        known_match
                        <= response.match_index
                        <= state.last_log_index
                    )
                ):
                    return

                self._match_index[peer_id] = response.match_index

                self._next_index[peer_id] = (
                    response.match_index + 1
                )

                self._advance_leader_commit_locked()

                return

            floor = known_match + 1
            current_next = attempt.next_index
            hint = response.conflict_index

            if (
                hint is not None
                and floor <= hint < current_next
            ):
                self._next_index[peer_id] = hint

            else:
                self._next_index[peer_id] = max(
                    floor,
                    current_next - 1,
                )

        except Exception as exc:
            self._clear_leader_progress_locked()

            if state.available:
                self._election._fail_closed_locked(exc)
            else:
                self._election._stop_timers_after_failure_locked(exc)

            raise


    async def replicate(
        self,
        peer_id: str,
    ) -> None:
        """Run one replication attempt; retry on a subsequent call."""
        await self._send_append_once(peer_id)


    # Leader-specific majority advancement
    def _advance_leader_commit_locked(self) -> None:
        """Advance using only the active generation's verified peer progress."""
        if self._sync_leader_progress_locked() is None:
            return

        candidate = select_commit_index(
            self._config,
            self._storage,
            self._match_index,
            current_term=self._state.current_term,
        )

        self._persist_and_apply_commit_locked(
            candidate
        )


    # Heartbeat callback
    async def on_heartbeat(self, token: int) -> None:
        """Replicate concurrently for the matching active heartbeat generation."""
        if type(token) is not int or token <= 0:
            return

        async with self._lock:
            if token != self._election.heartbeat_token:
                return

            generation = self._sync_leader_progress_locked()

            if generation is None or self._heartbeat_round is not None:
                return

            round_id = object()
            self._heartbeat_round = round_id
            peers = tuple(sorted(self._peers))

        try:
            results = await asyncio.gather(
                *(
                    self._send_append_once(
                        peer_id,
                        expected_generation=generation,
                    )
                    for peer_id in peers
                ),
                return_exceptions=True,
            )

            for result in results:
                if isinstance(result, BaseException):
                    error = (
                        RuntimeError(
                            "Heartbeat replication task cancelled unexpectedly"
                        )
                        if isinstance(result, asyncio.CancelledError)
                        else result
                    )

                    if isinstance(error, Exception):
                        async with self._lock:
                            current_generation = (
                                self._state.current_term,
                                self._election.heartbeat_token,
                            )

                            if (
                                isinstance(result, asyncio.CancelledError)
                                and self._state.available
                                and generation != current_generation
                            ):
                                continue

                            if self._state.available:
                                self._clear_leader_progress_locked()
                                self._election._fail_closed_locked(error)

                    raise error

        finally:
            def release_round() -> None:
                if self._heartbeat_round is round_id:
                    self._heartbeat_round = None

            await self._cleanup_reservation(release_round)
