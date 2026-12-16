class LamportClock:
    """Maintain a logical clock for a distributed system node."""

    def __init__(self, initial_value: int = 0) -> None:
        self._validate_timestamp(initial_value)
        self._value = initial_value

    @staticmethod
    def _validate_timestamp(timestamp: int) -> None:
        if isinstance(timestamp, bool) or not isinstance(timestamp, int):
            raise TypeError("Timestamp must be an integer")

        if timestamp < 0:
            raise ValueError("Timestamp must be non-negative")

    @property
    def value(self) -> int:
        return self._value

    def tick(self) -> int:
        self._value += 1
        return self._value

    def send(self) -> int:
        return self.tick()

    def receive(self, remote_timestamp: int) -> int:
        self._validate_timestamp(remote_timestamp)
        self._value = max(self._value, remote_timestamp) + 1
        return self._value