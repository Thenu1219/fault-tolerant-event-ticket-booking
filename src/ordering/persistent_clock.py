"""Persistent Lamport logical clock with restart continuity."""

from collections.abc import Callable
from typing import Protocol

from src.ordering.clock import LamportClock
from src.replication.storage import StorageError


class ClockStorage(Protocol):
    """Durable storage interface required by the logical clock."""

    def load_clock(self) -> int:
        ...

    def persist_clock(self, value: int) -> None:
        ...


class PersistentLamportClock:
    """Maintain a durable Lamport clock.

    The caller must serialize clock operations and use one
    persistent logical clock per node.
    """

    MAX_TIMESTAMP = 2**63 - 1

    def __init__(self, store: ClockStorage) -> None:
        self._store = store
        self._available = False

        restored_value = store.load_clock()

        if type(restored_value) is not int or not (
            0 <= restored_value <= self.MAX_TIMESTAMP
        ):
            raise StorageError(
                "Invalid persisted Lamport timestamp"
            )

        self._clock = LamportClock(
            initial_value=restored_value
        )

        self._available = True

    def _require_available(self) -> None:
        """Reject operations when durable clock state is uncertain."""

        if not self._available:
            raise StorageError(
                "Persistent Lamport clock is unavailable; "
                "recovery is required"
            )

    @property
    def value(self) -> int:
        """Return the current available logical timestamp."""

        self._require_available()

        return self._clock.value

    def _advance(
        self,
        operation: Callable[[], int],
    ) -> int:
        """Advance the existing clock and persist before returning."""

        self._require_available()

        if self._clock.value >= self.MAX_TIMESTAMP:
            raise OverflowError(
                "Lamport timestamp capacity exhausted"
            )

        next_value = operation()

        try:
            self._store.persist_clock(next_value)

        except BaseException:
            self._available = False
            raise

        return next_value

    def tick(self) -> int:
        """Record and persist a local event."""

        return self._advance(self._clock.tick)

    def send(self) -> int:
        """Record and persist an outgoing message event."""

        return self._advance(self._clock.send)

    def receive(self, remote: int) -> int:
        """Observe and persist an incoming logical timestamp."""

        self._require_available()

        if (
            type(remote) is int
            and remote >= self.MAX_TIMESTAMP
        ):
            raise ValueError(
                "Remote timestamp cannot produce "
                "a persistable Lamport timestamp"
            )

        return self._advance(
            lambda: self._clock.receive(remote)
        )
