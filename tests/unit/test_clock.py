import pytest

from src.ordering.clock import LamportClock


# LC01 - Default initialization
def test_default_initialization():
    clock = LamportClock()
    assert clock.value == 0


# LC02 - Custom initialization
def test_custom_initialization():
    clock = LamportClock(initial_value=10)
    assert clock.value == 10


# LC03 - Consecutive local events
def test_consecutive_local_events():
    clock = LamportClock()

    assert clock.tick() == 1
    assert clock.tick() == 2
    assert clock.tick() == 3
    assert clock.value == 3


# LC04 - Send event
def test_send_event():
    clock = LamportClock(initial_value=3)

    assert clock.send() == 4
    assert clock.value == 4


# LC05 - Receive higher timestamp
def test_receive_higher_timestamp():
    clock = LamportClock(initial_value=4)

    assert clock.receive(10) == 11
    assert clock.value == 11


# LC06 - Receive lower timestamp
def test_receive_lower_timestamp():
    clock = LamportClock(initial_value=11)

    assert clock.receive(2) == 12
    assert clock.value == 12


# LC07 - Receive equal timestamp
def test_receive_equal_timestamp():
    clock = LamportClock(initial_value=5)

    assert clock.receive(5) == 6
    assert clock.value == 6


# LC08 - Invalid initial values
@pytest.mark.parametrize(
    "timestamp, expected_error",
    [
        (-1, ValueError),
        (1.5, TypeError),
        (1.0, TypeError),
        ("5", TypeError),
        (True, TypeError),
        (False, TypeError),
        (None, TypeError),
    ],
)
def test_invalid_initial_value(timestamp, expected_error):
    with pytest.raises(expected_error):
        LamportClock(initial_value=timestamp)


# LC09 - Invalid remote timestamps
@pytest.mark.parametrize(
    "timestamp, expected_error",
    [
        (-1, ValueError),
        (1.5, TypeError),
        (1.0, TypeError),
        ("5", TypeError),
        (True, TypeError),
        (False, TypeError),
        (None, TypeError),
    ],
)
def test_invalid_remote_timestamp(timestamp, expected_error):
    clock = LamportClock(initial_value=5)

    with pytest.raises(expected_error):
        clock.receive(timestamp)

    assert clock.value == 5


# LC10 - Two-node causal message exchange
def test_two_node_message_exchange():
    node_a = LamportClock()
    node_b = LamportClock()

    assert node_a.tick() == 1
    assert node_b.tick() == 1

    send_timestamp = node_a.send()
    receive_timestamp = node_b.receive(send_timestamp)

    assert send_timestamp == 2
    assert receive_timestamp == 3
    assert send_timestamp < receive_timestamp

    reply_timestamp = node_b.send()
    final_timestamp = node_a.receive(reply_timestamp)

    assert reply_timestamp == 4
    assert final_timestamp == 5
    assert reply_timestamp < final_timestamp


# LC11 - Reading does not increment the clock
def test_read_value_without_increment():
    clock = LamportClock(initial_value=7)

    assert clock.value == 7
    assert clock.value == 7
    assert clock.value == 7


# LC12 - Independent clock instances
def test_independent_clock_instances():
    node_a = LamportClock()
    node_b = LamportClock()

    node_a.tick()
    node_a.tick()

    assert node_a.value == 2
    assert node_b.value == 0

    node_b.tick()

    assert node_a.value == 2
    assert node_b.value == 1