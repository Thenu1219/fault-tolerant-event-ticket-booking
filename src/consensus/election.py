"""Raft leader election coordination."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from src.common.schemas import (
    Command,
    CommandType,
    LogEntry,
    NodeRole,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.config import NodeConfig
from src.consensus.state import RaftState
from src.fault_tolerance.transport import (
    PeerTransport,
    TransportError,
)
from src.replication.storage import (
    SQLiteStore,
    StorageError,
)


class ElectionTimers(Protocol):
    """Timer operations required by the election controller."""

    def reset_election(self, token: int) -> None:
        ...

    def cancel_election(self) -> None:
        ...

    def schedule_heartbeat(self, token: int) -> None:
        ...

    def cancel_heartbeat(self) -> None:
        ...


@dataclass
class ElectionCampaign:
    """Track votes belonging to one election campaign."""

    term: int
    token: int
    votes: set[str]

    def has_quorum(self, quorum_size: int) -> bool:
        """Return whether distinct votes satisfy the majority."""

        return len(self.votes) >= quorum_size


@dataclass(frozen=True)
class LeaderStart:
    """Describe the durable log boundary of a new leader."""

    term: int
    previous_log_index: int
    previous_log_term: int
    noop_index: int


class ElectionController:
    """Coordinate Raft leader elections for a configured node."""

    def __init__(
        self,
        config: NodeConfig,
        state: RaftState,
        storage: SQLiteStore,
        transport: PeerTransport,
        timers: ElectionTimers,
        *,
        protocol_lock: asyncio.Lock | None = None,
        on_leadership_lost_locked: Callable[[], None] | None = None,
    ) -> None:
        if config.node_id != state.node_id:
            raise ValueError(
                "Configuration and Raft state node IDs must match"
            )

        self._config = config
        self._state = state
        self._storage = storage
        self._transport = transport
        self._timers = timers
        self._on_leadership_lost_locked = on_leadership_lost_locked

        # Capture the fixed cluster membership.
        self._members = frozenset(config.cluster_members)
        self._peers = tuple(config.peers)
        self._quorum_size = config.quorum_size

        # Serialize local Raft protocol transitions.
        self._lock = (
            protocol_lock
            if protocol_lock is not None
            else asyncio.Lock()
        )

        # Distinguish timer generations from Raft terms.
        self._election_generation = 0
        self._election_token: int | None = None
        self._campaign: ElectionCampaign | None = None

        self._heartbeat_generation = 0
        self._heartbeat_token: int | None = None
        self._leader_start: LeaderStart | None = None

    @property
    def quorum_size(self) -> int:
        """Return the configured election majority."""

        return self._quorum_size

    async def arm_election(self) -> int:
        """Schedule a fresh election timeout."""

        async with self._lock:
            if not self._state.available:
                raise RuntimeError("Raft state is unavailable")

            if self._state.role == NodeRole.LEADER:
                raise RuntimeError(
                    "Leader cannot arm an election timeout"
                )

            return self._reset_election_locked()

    def _reset_election_locked(self) -> int:
        """Replace the active election timer generation."""

        self._campaign = None
        self._election_generation += 1
        token = self._election_generation

        self._election_token = token

        try:
            self._timers.reset_election(token)
        except BaseException:
            self._election_token = None
            raise

        return token

    def _cancel_election_locked(self) -> None:
        """Invalidate the current election timeout and campaign."""

        self._campaign = None
        self._election_generation += 1
        self._election_token = None

        self._timers.cancel_election()

    # RequestVote validation
    @staticmethod
    def _validate_vote_request(request: RequestVote) -> None:
        """Validate election-specific RequestVote invariants."""

        if not isinstance(request, RequestVote):
            raise ValueError("Invalid vote request")

        numeric_fields = (
            request.term,
            request.last_log_index,
            request.last_log_term,
        )

        for value in numeric_fields:
            if (
                type(value) is not int
                or not 0 <= value <= 2**63 - 1
            ):
                raise ValueError("Invalid vote request metadata")

        if (
            not isinstance(request.candidate_id, str)
            or not request.candidate_id.strip()
        ):
            raise ValueError("Invalid candidate identifier")

        if request.last_log_index == 0:
            if request.last_log_term != 0:
                raise ValueError("Empty log must have term zero")
        elif request.last_log_term == 0:
            raise ValueError("Non-empty log must have a positive term")

        if request.last_log_term > request.term:
            raise ValueError(
                "Candidate log term exceeds election term"
            )

    # log freshness comparison
    def _is_log_up_to_date(
        self,
        request: RequestVote,
    ) -> bool:
        """Check whether the candidate's log is sufficiently current."""

        candidate_position = (
            request.last_log_term,
            request.last_log_index,
        )

        local_position = (
            self._state.last_log_term,
            self._state.last_log_index,
        )

        return candidate_position >= local_position

    # on_vote()
    async def on_vote(
        self,
        request: RequestVote,
    ) -> VoteResponse:
        """Handle an incoming Raft RequestVote message."""

        self._validate_vote_request(request)

        async with self._lock:
            state = self._state

            if not state.available:
                raise RuntimeError("Raft state is unavailable")

            if (
                request.candidate_id not in self._members
                or request.candidate_id == state.node_id
            ):
                return VoteResponse(
                    term=state.current_term,
                    vote_granted=False,
                )

            if (
                request.term == 0
                or request.term < state.current_term
            ):
                return VoteResponse(
                    term=state.current_term,
                    vote_granted=False,
                )

            higher_term = request.term > state.current_term
            was_leader = state.role == NodeRole.LEADER

            try:
                if higher_term:
                    state.step_down(request.term)

                    if was_leader:
                        self._cancel_heartbeat_locked()

                granted = False

                if self._is_log_up_to_date(request):
                    granted = state.record_vote(
                        request.candidate_id,
                    )

                if granted:
                    self._reset_election_locked()

                elif higher_term and self._election_token is None:
                    # A newly stepped-down leader needs an election timer.
                    self._reset_election_locked()

            except Exception as exc:
                self._fail_closed_locked(exc)
                raise

            return VoteResponse(
                term=state.current_term,
                vote_granted=granted,
            )

    def _stop_timers_after_failure_locked(
        self,
        error: Exception,
    ) -> None:
        """Stop protocol timers after a durable state failure."""

        for cancel in (
            self._cancel_election_locked,
            self._cancel_heartbeat_locked,
        ):
            try:
                cancel()
            except Exception as cleanup_error:
                error.add_note(
                    f"Timer cleanup failed: {cleanup_error}"
                )

    #on_timeout()
    async def on_timeout(self, token: int) -> None:
        """Start an election when the active timeout expires."""

        async with self._lock:
            state = self._state

            if (
                type(token) is not int
                or token != self._election_token
            ):
                return

            if not state.available:
                return

            if state.role == NodeRole.LEADER:
                return

            # Consume the timeout and invalidate the previous campaign.
            self._election_token = None
            self._campaign = None

            try:
                term = state.start_election()
            except Exception as exc:
                if not state.available:
                    self._stop_timers_after_failure_locked(exc)

                raise

            request = RequestVote(
                term=term,
                candidate_id=state.node_id,
                last_log_index=state.last_log_index,
                last_log_term=state.last_log_term,
            )

            try:
                next_token = self._reset_election_locked()
            except Exception as exc:
                self._fail_closed_locked(exc)
                raise

            campaign = ElectionCampaign(
                term=term,
                token=next_token,
                votes={state.node_id},
            )

            self._campaign = campaign

        # Perform network communication outside the protocol lock.
        results = await asyncio.gather(
            *(
                self._request_peer_vote(
                    peer_id,
                    request,
                    campaign,
                )
                for peer_id in self._peers
            ),
            return_exceptions=True,
        )

        for result in results:
            if isinstance(result, BaseException):
                raise result

    # outgoing RPC handling
    async def _request_peer_vote(
        self,
        peer_id: str,
        request: RequestVote,
        campaign: ElectionCampaign,
    ) -> None:
        """Request a vote for a specific election campaign."""

        try:
            envelope = await self._transport.call(
                peer_id,
                "vote",
                request,
            )

        except TransportError:
            # An unreachable peer does not reduce the quorum.
            return

        except Exception as exc:
            # Unexpected local failures must not leave the active
            # election or its newly promoted leader operational.
            async with self._lock:
                state = self._state

                active_campaign = self._campaign is campaign

                active_leader = (
                    self.leader_start is not None
                    and state.current_term == campaign.term
                )

                if (
                    state.available
                    and state.current_term == campaign.term
                    and (active_campaign or active_leader)
                ):
                    state.available = False
                    state.role = NodeRole.FOLLOWER
                    state.leader_id = None

                    self._stop_timers_after_failure_locked(exc)

            raise

        await self._process_vote_response(
            peer_id,
            campaign,
            envelope,
        )

    # basic response handling
    async def _process_vote_response(
        self,
        peer_id: str,
        campaign: ElectionCampaign,
        envelope: RpcEnvelope,
    ) -> None:
        """Process distinct votes for the active election campaign."""

        if peer_id not in self._peers:
            return

        if not isinstance(envelope, RpcEnvelope):
            return

        if envelope.sender_id != peer_id:
            return

        response = envelope.payload

        if not isinstance(response, VoteResponse):
            return

        if (
            type(response.term) is not int
            or not 0 <= response.term <= 2**63 - 1
            or type(response.vote_granted) is not bool
        ):
            return

        async with self._lock:
            state = self._state

            if not state.available:
                return

            # Process higher terms even for older campaigns.
            if response.term > state.current_term:
                was_leader = state.role == NodeRole.LEADER

                try:
                    state.step_down(response.term)

                    if was_leader:
                        self._cancel_heartbeat_locked()

                    self._reset_election_locked()

                except Exception as exc:
                    self._fail_closed_locked(exc)
                    raise

                return

            # Only the active campaign can collect votes.
            if self._campaign is not campaign:
                return

            if self._election_token != campaign.token:
                return

            if state.role != NodeRole.CANDIDATE:
                return

            if state.current_term != campaign.term:
                return

            if response.term != campaign.term:
                return

            if not response.vote_granted:
                return

            campaign.votes.add(peer_id)

            if campaign.has_quorum(self._quorum_size):
                self._promote_to_leader_locked(campaign)

    @property
    def leader_start(self) -> LeaderStart | None:
        """Return startup information for the current leader."""

        if (
            not self._state.available
            or self._state.role != NodeRole.LEADER
            or self._leader_start is None
            or self._leader_start.term != self._state.current_term
        ):
            return None

        return self._leader_start

    @property
    def heartbeat_token(self) -> int | None:
        """Return the active leader heartbeat generation."""

        if self.leader_start is None:
            return None

        return self._heartbeat_token

    def _cancel_heartbeat_locked(self) -> None:
        """Invalidate heartbeat scheduling and leader startup data."""

        self._heartbeat_generation += 1
        self._heartbeat_token = None
        self._leader_start = None

        try:
            self._timers.cancel_heartbeat()
        finally:
            if self._on_leadership_lost_locked is not None:
                self._on_leadership_lost_locked()

    def _promote_to_leader_locked(
        self,
        campaign: ElectionCampaign,
    ) -> None:
        """Promote a valid candidate after durably appending a NOOP."""

        state = self._state

        if (
            not state.available
            or state.role != NodeRole.CANDIDATE
            or self._campaign is not campaign
            or self._election_token != campaign.token
            or state.current_term != campaign.term
            or state.voted_for != state.node_id
            or not campaign.has_quorum(self._quorum_size)
        ):
            return

        try:
            before = self._storage.load()

            if (
                before.current_term != campaign.term
                or before.voted_for != state.node_id
                or before.last_log_index != state.last_log_index
                or before.last_log_term != state.last_log_term
            ):
                raise StorageError(
                    "Durable state does not match election state"
                )

            if before.last_log_index >= 2**63 - 1:
                raise OverflowError("Raft log index overflow")

            noop_index = before.last_log_index + 1

            noop = LogEntry(
                index=noop_index,
                term=campaign.term,
                command=Command(
                    type=CommandType.NOOP,
                    payload={},
                ),
            )

            appended = self._storage.append_or_replace(
                before.last_log_index,
                before.last_log_term,
                [noop],
            )

            if not appended:
                raise StorageError(
                    "Could not append leader NOOP entry"
                )

            after = self._storage.load()

            if (
                after.current_term != campaign.term
                or after.voted_for != state.node_id
                or after.last_log_index != noop_index
                or after.last_log_term != campaign.term
                or after.commit_index != before.commit_index
                or after.last_applied != before.last_applied
            ):
                raise StorageError(
                    "Unexpected durable state after NOOP append"
                )

            # Refresh cached durable metadata before promotion.
            state.last_log_index = after.last_log_index
            state.last_log_term = after.last_log_term
            state.commit_index = after.commit_index
            state.last_applied = after.last_applied

            self._cancel_election_locked()

            self._leader_start = LeaderStart(
                term=campaign.term,
                previous_log_index=before.last_log_index,
                previous_log_term=before.last_log_term,
                noop_index=noop_index,
            )

            self._heartbeat_generation += 1
            self._heartbeat_token = self._heartbeat_generation

            state.role = NodeRole.LEADER
            state.leader_id = state.node_id

            self._timers.schedule_heartbeat(
                self._heartbeat_token
            )

        except Exception as exc:
            state.available = False
            state.role = NodeRole.FOLLOWER
            state.leader_id = None

            self._stop_timers_after_failure_locked(exc)

            raise

    def _fail_closed_locked(self, error: Exception) -> None:
        """Make the node unavailable after an unsafe protocol failure."""

        self._state.available = False
        self._state.role = NodeRole.FOLLOWER
        self._state.leader_id = None

        self._stop_timers_after_failure_locked(error)
