"""Leader-side majority commit selection."""

from collections.abc import Mapping

from src.config import NodeConfig
from src.replication.storage import SQLiteStore, StorageError


MAX_RAFT_INTEGER = 2**63 - 1


def select_commit_index(
    config: NodeConfig,
    store: SQLiteStore,
    match_index: Mapping[str, int],
    *,
    current_term: int,
) -> int:
    """Return the highest safely committable index without mutating storage.

    The caller must hold the shared protocol lock and verify active leadership
    and the generation of all peer acknowledgements before calling.
    """
    if (
        type(current_term) is not int
        or not 1 <= current_term <= MAX_RAFT_INTEGER
    ):
        raise StorageError(
            "Invalid leader term for commitment"
        )

    if store._db.in_transaction:
        raise StorageError("Commit selection requires no active transaction")

    snapshot = store.load()

    if (
        snapshot.current_term != current_term
        or snapshot.voted_for != config.node_id
        or not (
            0 <= snapshot.last_applied
            <= snapshot.commit_index
            <= snapshot.last_log_index
            <= MAX_RAFT_INTEGER
        )
        or not 0 <= snapshot.last_log_term <= current_term
        or (
            (snapshot.last_log_index == 0)
            != (snapshot.last_log_term == 0)
        )
    ):
        raise StorageError(
            "Invalid durable leader state for commitment"
        )

    peers = config.peers

    if not isinstance(match_index, Mapping):
        raise StorageError(
            "Invalid peer replication progress"
        )

    if any(
        peer_id not in peers
        for peer_id in match_index
    ):
        raise StorageError(
            "Unexpected peer in replication progress"
        )

    # The leader counts once, through its actual durable log.
    replicated = [snapshot.last_log_index]

    for peer_id in peers:
        index = match_index.get(peer_id, 0)

        if (
            type(index) is not int
            or not 0 <= index <= snapshot.last_log_index
        ):
            raise StorageError(
                "Invalid verified match index"
            )

        replicated.append(index)

    # The quorum-th largest index is the maximum index on a majority.
    replicated.sort(reverse=True)

    candidate = replicated[config.quorum_size - 1]

    if candidate <= snapshot.commit_index:
        return snapshot.commit_index

    candidate_term = store.term_at(candidate)

    if (
        type(candidate_term) is not int
        or not 1 <= candidate_term <= snapshot.last_log_term
    ):
        raise StorageError(
            "Invalid term at majority candidate index"
        )

    # FTB-018 guarantees non-decreasing durable log terms. If this maximum
    # majority index belongs to an older term, every lower index does too.
    if candidate_term != current_term:
        return snapshot.commit_index

    return candidate
