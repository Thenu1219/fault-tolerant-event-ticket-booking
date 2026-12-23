
import time

import pytest

from src.ordering.clock import LamportClock
from src.ordering.wall_clock import WallClock


# WC01
def test_default_wall_clock():
    clock = WallClock(lambda: 100.0)

    assert clock.now() == 100.0


# WC02
def test_positive_offset():
    clock = WallClock(lambda: 100.0)

    clock.set_offset(10000)

    assert clock.now() == 110.0


# WC03
def test_negative_offset():
    clock = WallClock(lambda: 100.0)

    clock.set_offset(-10000)

    assert clock.now() == 90.0


# WC04
def test_reset_offset():
    clock = WallClock(lambda: 100.0)

    clock.set_offset(10000)
    clock.set_offset(0)

    assert clock.now() == 100.0


# WC05
def test_offset_replaces_previous_value():
    clock = WallClock(lambda: 100.0)

    clock.set_offset(10000)
    clock.set_offset(5000)

    assert clock.now() == 105.0


# WC06
def test_independent_wall_clock_instances():
    first = WallClock(lambda: 100.0)
    second = WallClock(lambda: 100.0)

    first.set_offset(10000)

    assert first.now() == 110.0
    assert second.now() == 100.0

    second.set_offset(-5000)

    assert first.now() == 110.0
    assert second.now() == 95.0


# WC07
@pytest.mark.parametrize(
    "offset",
    [
        True,
        False,
        1.5,
        1.0,
        "1000",
        None,
        [],
    ],
)
def test_invalid_offset_preserves_previous_value(offset):
    clock = WallClock(lambda: 100.0)
    clock.set_offset(5000)

    with pytest.raises(TypeError):
        clock.set_offset(offset)

    assert clock.now() == 105.0


# WC08
def test_system_time_isolation(monkeypatch):
    def fake_system_time():
        return 1000.0

    monkeypatch.setattr(time, "time", fake_system_time)

    clock = WallClock()
    clock.set_offset(-10000)

    assert clock.now() == 990.0
    assert time.time() == 1000.0
    assert time.time is fake_system_time


# WC09
def test_monotonic_time_isolation(monkeypatch):
    def fake_monotonic():
        return 50.0

    monkeypatch.setattr(time, "monotonic", fake_monotonic)

    clock = WallClock(lambda: 100.0)
    clock.set_offset(10000)

    assert clock.now() == 110.0
    assert time.monotonic() == 50.0
    assert time.monotonic is fake_monotonic


# WC10
def test_lamport_clock_isolation():
    wall_clock = WallClock(lambda: 100.0)
    logical_clock = LamportClock()

    assert logical_clock.value == 0
    assert logical_clock.tick() == 1

    wall_clock.set_offset(-10000)

    assert wall_clock.now() == 90.0
    assert logical_clock.value == 1

    assert logical_clock.send() == 2
    assert logical_clock.receive(5) == 6

    wall_clock.set_offset(20000)

    assert logical_clock.value == 6


# WC11
def test_causal_ordering_under_clock_skew():
    sender_wall_clock = WallClock(lambda: 100.0)
    receiver_wall_clock = WallClock(lambda: 101.0)

    sender_logical_clock = LamportClock()
    receiver_logical_clock = LamportClock()

    receiver_wall_clock.set_offset(-10000)

    send_wall_timestamp = sender_wall_clock.now()
    send_logical_timestamp = sender_logical_clock.send()

    receive_wall_timestamp = receiver_wall_clock.now()
    receive_logical_timestamp = receiver_logical_clock.receive(
        send_logical_timestamp
    )

    # Physical timestamps incorrectly reverse the event order.
    assert send_wall_timestamp == 100.0
    assert receive_wall_timestamp == 91.0
    assert receive_wall_timestamp < send_wall_timestamp

    # Lamport timestamps preserve the causal event order.
    assert send_logical_timestamp == 1
    assert receive_logical_timestamp == 2
    assert send_logical_timestamp < receive_logical_timestamp


# Additional edge cases

def test_millisecond_precision():
    clock = WallClock(lambda: 100.0)

    clock.set_offset(250)

    assert clock.now() == pytest.approx(100.25)

    clock.set_offset(-125)

    assert clock.now() == pytest.approx(99.875)


def test_unrepresentable_offset_preserves_previous_value():
    clock = WallClock(lambda: 100.0)
    clock.set_offset(1000)

    with pytest.raises(OverflowError):
        clock.set_offset(10 ** 400)

    assert clock.now() == 101.0
