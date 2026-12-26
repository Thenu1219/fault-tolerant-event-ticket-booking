"""Local Raft state management."""

from typing import Protocol

from src.common.schemas import NodeRole
from src.replication.storage import StorageSnapshot


class StorageBackend(Protocol):
    """Storage interface required by Raft state management."""

    def load(self) -> StorageSnapshot:
        ...

    def persist_term_vote(
        self,
        term: int,
        voted_for: str | None,
    ) -> None:
        ...


class RaftState:
    """Maintain the local state of a Raft node."""

    def __init__(
        self,
        node_id: str,
        storage: StorageBackend,
    ) -> None:
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("Node identifier must be a non-empty string")

        self.node_id = node_id
        self._storage = storage

        # Persistent state cached in memory.
        self.current_term = 0
        self.voted_for: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self.last_log_index = 0
        self.last_log_term = 0

        # Volatile state.
        self.role = NodeRole.FOLLOWER
        self.leader_id: str | None = None
        self.available = False

    def restore(self, snapshot: StorageSnapshot) -> None:
        """Restore local Raft state from a durable storage snapshot.

        The caller must provide a fresh snapshot from the local storage
        backend and serialize recovery with other protocol transitions.
        """

        self.available = False
        self.role = NodeRole.FOLLOWER
        self.leader_id = None

        if not isinstance(snapshot, StorageSnapshot):
            raise ValueError("Invalid storage snapshot")

        numeric_fields = {
            "current_term": snapshot.current_term,
            "commit_index": snapshot.commit_index,
            "last_applied": snapshot.last_applied,
            "last_log_index": snapshot.last_log_index,
            "last_log_term": snapshot.last_log_term,
        }

        for name, value in numeric_fields.items():
            if type(value) is not int or not 0 <= value <= 2**63 - 1:
                raise ValueError(f"Invalid snapshot field: {name}")

        if snapshot.voted_for is not None:
            if (
                not isinstance(snapshot.voted_for, str)
                or not snapshot.voted_for.strip()
            ):
                raise ValueError("Invalid persisted vote")

        if not (
            0
            <= snapshot.last_applied
            <= snapshot.commit_index
            <= snapshot.last_log_index
        ):
            raise ValueError("Invalid recovery watermarks")

        if snapshot.last_log_index == 0:
            if snapshot.last_log_term != 0:
                raise ValueError("Empty log must have term zero")
        elif snapshot.last_log_term == 0:
            raise ValueError("Non-empty log must have a positive term")

        if snapshot.last_log_term > snapshot.current_term:
            raise ValueError("Last log term exceeds current term")

        self.current_term = snapshot.current_term
        self.voted_for = snapshot.voted_for
        self.commit_index = snapshot.commit_index
        self.last_applied = snapshot.last_applied
        self.last_log_index = snapshot.last_log_index
        self.last_log_term = snapshot.last_log_term

        self.available = True

    def step_down(self, term: int) -> None:
        """Transition to follower while preserving durable Raft state."""

        if type(term) is not int or not 0 <= term <= 2**63 - 1:
            raise ValueError("Invalid Raft term")

        if not self.available:
            raise RuntimeError("Raft state is unavailable")

        if term < self.current_term:
            return

        if term > self.current_term:
            try:
                self._storage.persist_term_vote(term, None)
            except Exception:
                self.available = False
                self.role = NodeRole.FOLLOWER
                self.leader_id = None
                raise

            self.current_term = term
            self.voted_for = None

        self.role = NodeRole.FOLLOWER
        self.leader_id = None
