"""FI23/FI24: operator must verify full membership and never claim partial success."""
import httpx
import pytest
from scripts.faults import Operator, ControlError, EMPTY
from src.config import NodeConfig
from src.fault_tolerance.faults import FaultController, strict_json

@pytest.fixture
def lab(tmp_path):
    nodes={f"node{i}":f"http://node{i}:8000" for i in range(1,4)}
    controllers={n:FaultController(NodeConfig(node_id=n,cluster_members=nodes,db_path=tmp_path/n)) for n in nodes}
    return nodes,controllers


def test_fi23_fi24_operator(lab):
    nodes,controllers=lab
    def handler(request):
        c=controllers[request.url.host]
        if request.method=="PUT": c.configure(strict_json(request.content))
        elif request.method=="DELETE": c.clear()
        return httpx.Response(200,json=c.snapshot().wire())
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        op=Operator(nodes,client)
        op.partition([["node1","node2"],["node3"]])
        assert all(s["config"]!=EMPTY for s in op.status().values())
        op.heal()
        assert all(s["config"]==EMPTY for s in op.status().values())


def test_fi24_partial_install_cleanup(lab):
    nodes,controllers=lab
    def handler(request):
        c=controllers[request.url.host]
        if request.method=="PUT":
            if request.url.host=="node2":return httpx.Response(503)
            c.configure(strict_json(request.content))
        elif request.method=="DELETE":c.clear()
        return httpx.Response(200,json=c.snapshot().wire())
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ControlError):
            Operator(nodes,client).partition([["node1","node2"],["node3"]])
    assert all(c.snapshot().config.wire()==EMPTY for c in controllers.values())


def test_fi23_wrong_identity_never_mutates(lab):
    nodes,controllers=lab
    methods=[]
    def handler(r):
        methods.append(r.method)
        return httpx.Response(200,json=controllers["node2"].snapshot().wire())
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ControlError):Operator(nodes,client).clear("node1")
    assert methods==["GET"]


@pytest.mark.parametrize("authoritative", [True, False])
def test_fi25_directed_fault_accepts_elected_target_only_on_success(monkeypatch, authoritative):
    """A one-way fault does not disqualify its recipient from leadership."""
    from itertools import count
    from types import SimpleNamespace
    from unittest.mock import Mock

    from scripts import verify_live_faults as verifier

    scenario = verifier.Scenario.__new__(verifier.Scenario)
    scenario.nodes = {n: n for n in ("node1", "node2", "node3")}
    scenario.operator = Mock()
    scenario.operator.request.return_value = {"counters": {}}
    scenario.wait_counter = Mock()
    active = False
    visited = []

    def install(node, config):
        nonlocal active
        assert node == "node1"
        assert config["rules"] == [
            {"peer_id": "node2", "phase": "request", "action": "delay", "delay_ms": 700}
        ]
        active = True

    def clear(node):
        nonlocal active
        assert node == "node1" and active
        active = False

    def status(node):
        assert active
        current = "node1" if not visited else "node2"
        return {"node_id": node, "role": "LEADER" if node == current else "FOLLOWER",
                "term": 1 if not visited else 2}

    def call(node, method, path):
        assert active
        assert method == "GET" and path == "/events/event-1/seats"
        visited.append(node)
        return (200 if node == "node2" and authoritative else 503), {}

    def stable(nodes):
        assert not active
        return {"node_id": "node2"}, {}

    scenario.operator.set.side_effect = install
    scenario.operator.clear.side_effect = clear
    scenario.status = status
    scenario.call = call
    scenario.stable = Mock(side_effect=stable)
    ticks = count()
    monkeypatch.setattr(verifier, "time", SimpleNamespace(
        monotonic=lambda: next(ticks), sleep=lambda _: None))

    if authoritative:
        assert scenario.directed("node1", "node2", "request", "delay", 700)["node_id"] == "node2"
        assert visited == ["node1", "node2"]
        scenario.stable.assert_called_once_with(scenario.nodes)
    else:
        with pytest.raises(AssertionError, match="No authoritative operation during directed fault"):
            scenario.directed("node1", "node2", "request", "delay", 700)
        assert "node2" in visited
        scenario.stable.assert_not_called()
    scenario.wait_counter.assert_called_once_with("node1", "node2", "request", "delay", 0)
    scenario.operator.clear.assert_called_once_with("node1")
    assert not active


@pytest.mark.parametrize("case", [
    "same_index", "advanced_noop", "mixed_then_equal", "persistent_mixed",
    "unexpected_command", "divergent_prefix", "divergent_state",
    "behind_watermark", "commit_apply_gap", "missing_result", "regressed_sample",
])
def test_fi30_durable_comparison_handles_only_safe_noop_advance(monkeypatch, case):
    """Reproduce the index-19/20 observation race without accepting inconsistent data."""
    import copy
    import json
    from unittest.mock import Mock

    from scripts import verify_live_faults as verifier

    noop = json.dumps({"type": "NOOP", "payload": {}, "ordering_key": None})

    def snapshot(index):
        return {"commit": index, "applied": index,
                "prefix": [[i, 47 if i <= 19 else 51, noop] for i in range(1, index + 1)],
                "digest": "same-business-state",
                "bookings": [["event-1", "A01", "pre-cut"]],
                "results": [["pre-cut", "CONFIRMED", 2]]}

    names = ["node1", "node2", "node3"]
    rows = [snapshot(20) for _ in names]
    expected = 20
    if case == "same_index":
        rows = [snapshot(19) for _ in names]
        expected = 19
    elif case == "mixed_then_equal":
        rows = [snapshot(19), snapshot(20), snapshot(20)] + rows
    elif case == "persistent_mixed":
        rows = [snapshot(19), snapshot(20), snapshot(20)] * 3
    elif case == "unexpected_command":
        for row in rows:
            row["prefix"][-1][2] = json.dumps({"type": "BOOK"})
    elif case == "divergent_prefix":
        rows[0]["prefix"][18][1] = 46
    elif case == "divergent_state":
        rows[1]["digest"] = "different-business-state"
    elif case == "behind_watermark":
        rows[0] = snapshot(18)
    elif case == "commit_apply_gap":
        rows[0]["commit"] = 21
    elif case == "missing_result":
        rows[0]["results"] = []
    elif case == "regressed_sample":
        rows = [snapshot(20), snapshot(19), snapshot(20)] + [
            snapshot(19), snapshot(20), snapshot(20)]

    scenario = verifier.Scenario.__new__(verifier.Scenario)
    scenario.lab = Mock()
    scenario.lab.durable.side_effect = rows
    scenario.last_prefix = snapshot(15)["prefix"]
    previous = copy.deepcopy(scenario.last_prefix)
    scenario.results = [("pre-cut", "CONFIRMED", 2)]
    monkeypatch.setattr(verifier, "time", Mock())
    if case in ("same_index", "advanced_noop", "mixed_then_equal"):
        result = scenario.compare(names, 19, 1)
        assert result == snapshot(expected)
        assert scenario.last_prefix == result["prefix"]
        assert scenario.lab.durable.call_count == (6 if case == "mixed_then_equal" else 3)
    else:
        with pytest.raises(AssertionError):
            scenario.compare(names, 19, 1)
        assert scenario.last_prefix == previous
        if case == "persistent_mixed":
            assert scenario.lab.durable.call_count == 9
        elif case == "regressed_sample":
            assert scenario.lab.durable.call_count == 6
        else:
            assert scenario.lab.durable.call_count == 3
