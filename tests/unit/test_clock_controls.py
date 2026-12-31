"""SK01–05: isolated application wall clock and bounded capture."""

from dataclasses import FrozenInstanceError

import pytest

from src.common.schemas import RequestVote, RpcEnvelope
from src.config import NodeConfig
from src.ordering.skew_control import ClockControl, TRACE_LIMIT
from src.ordering.wall_clock import WallClock


@pytest.fixture
def control_config(tmp_path):
    return NodeConfig(node_id="node1", db_path=tmp_path / "node.sqlite3", cluster_members={
        "node1": "http://node1:8000", "node2": "http://node2:8000", "node3": "http://node3:8000",
    })


def message(seq):
    return RpcEnvelope[RequestVote](message_id=f"m-{seq}", sender_id="node1",
        lamport=seq, payload=RequestVote(term=1, candidate_id="node1",
                                        last_log_index=0, last_log_term=0))


@pytest.mark.parametrize("offset", [-60000, -10000, -1, 0, 1, 10000, 60000])
def test_sk01_sk02_offsets(control_config, offset):
    control = ClockControl(control_config, WallClock(lambda: 1000))
    control.configure(1200, False)
    sample = control.configure(offset, True)
    assert sample.offset_ms == offset
    assert sample.application_time_s == pytest.approx(1000 + offset / 1000)
    assert control.clear().application_time_s == 1000


@pytest.mark.parametrize("offset,flag", [(60001, True), (-60001, True), (True, False),
    (None, False), (1.0, False), ("1", True), (0, 1), (0, None), (0, "true")])
def test_sk02_invalid_replacement(control_config, offset, flag):
    control = ClockControl(control_config, WallClock(lambda: 1000))
    old = control.configure(10000, True)
    with pytest.raises(ValueError):
        control.configure(offset, flag)
    assert control.snapshot() == old


def test_sk03_sk04_sk05_capture_ring(control_config):
    control = ClockControl(control_config, WallClock(lambda: 1000))
    other = ClockControl(control_config, WallClock(lambda: 1000))
    assert not control.capture_enabled
    start = control.configure(10000, True)
    for seq in range(1, TRACE_LIMIT + 9):
        control.record_send(message(seq), local_before=seq-1, local_after=seq)
    old = control.trace_snapshot()
    assert start.capture_generation == 1
    assert old.status.total_captured == TRACE_LIMIT + 8
    assert old.status.evicted == 8 and len(old.events) == TRACE_LIMIT
    assert [e.seq for e in old.events] == list(range(9, TRACE_LIMIT + 9))
    assert "payload" not in old.wire()["events"][0]
    with pytest.raises(FrozenInstanceError):
        old.events[0].seq = 1
    wire = old.wire()
    wire["events"][0]["seq"] = 1
    wire["member_ids"].clear()
    assert control.trace_snapshot() == old
    assert control.configure(-10000, True).capture_generation == 1
    assert control.clear().total_captured == TRACE_LIMIT + 8
    control.record_send(message(2000), local_before=1999, local_after=2000)
    assert control.trace_snapshot().events == old.events
    assert other.snapshot().offset_ms == 0 and other.snapshot().total_captured == 0
    assert control.configure(0, True).capture_generation == 2
    assert not control.trace_snapshot().events


def test_sk11_diagnostic_failure_is_visible(control_config):
    value = [1000]
    control = ClockControl(control_config, WallClock(lambda: value[0]))
    control.configure(0, True)
    value[0] = float("nan")
    control.record_send(message(1), local_before=0, local_after=1)
    value[0] = 1000
    status = control.snapshot()
    assert not status.capture_enabled and status.capture_errors == 1
    assert status.total_captured == 0
    assert control.configure(0, True).capture_errors == 0
