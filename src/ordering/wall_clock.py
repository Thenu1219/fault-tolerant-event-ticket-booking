
import time
from collections.abc import Callable


class WallClock:
    """Provide an application-level wall clock with simulated skew."""

    def __init__(
        self,
        time_source: Callable[[], float] | None = None,
    ) -> None:
        self._time_source = (
            time.time if time_source is None else time_source
        )
        self._offset_seconds = 0.0
        self._offset_ms = 0

    @property
    def offset_ms(self) -> int:
        """Return the exact last configured offset in milliseconds."""
        return self._offset_ms

    def now(self) -> float:
        """Return Unix wall-clock time with the configured offset."""
        return self._time_source() + self._offset_seconds

    def set_offset(self, ms: int) -> None:
        """Replace the current clock offset in milliseconds."""
        if isinstance(ms, bool) or not isinstance(ms, int):
            raise TypeError("Clock offset must be an integer")

        offset_seconds = ms / 1000
        self._offset_seconds = offset_seconds
        self._offset_ms = ms
