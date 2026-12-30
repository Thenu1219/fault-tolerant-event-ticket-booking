"""FI01–FI07: canonical local policy and rejection boundaries."""
import asyncio
from dataclasses import FrozenInstanceError
import pytest

from src.config import NodeConfig
from src.fault_tolerance.faults import FaultController, FaultConfig, PeerFaultRejected, parse_config, strict_json


@pytest.fixture
def controller(tmp_path):
    return FaultController(NodeConfig(node_id="node1", db_path=tmp_path / "db",
        cluster_members={f"node{i}":f"http://node{i}:8000" for i in range(1, 6)}))


def cfg(groups=None, rules=()):
    return {"partition_groups": groups, "rules": list(rules)}


def test_fi01_fi06_fi07_canonical_immutable(controller):
    before = controller.snapshot()
    assert before.config == FaultConfig() and before.revision == 0
    v = cfg([["node3","node2","node1"],["node5","node4"]])
    controller.configure(v)
    v["partition_groups"][0].clear()
    snapshot = controller.snapshot()
    assert snapshot.revision == 1
    with pytest.raises(FrozenInstanceError):
        snapshot.config.rules = ()
    detached = snapshot.wire()
    detached["config"]["partition_groups"].clear()
    assert controller.snapshot() == snapshot
    controller.configure(cfg([["node4","node5"],["node1","node2","node3"]]))
    assert controller.revision == 1
    with pytest.raises(PeerFaultRejected):
        controller.check_inbound("node5")
    assert controller.snapshot().wire()["counters"]["node5"]["inbound"]["partition"] == 1
    controller.clear()
    controller.clear()
    assert controller.revision == 2
    assert controller.snapshot().config == FaultConfig()
    assert controller.snapshot().counters


@pytest.mark.parametrize("size,grams", [(3, [[1,2],[3]]), (5, [[1,2,3],[4,5]]), (5, [[1],[2,3],[4,5]])])
def test_fi02_every_pair(tmp_path, size, grams):
    nodes = {f"node{i}":f"http://node{i}:8000" for i in range(1,size+1)}
    groups = [[f"node{i}" for i in g] for g in grams]
    for n in nodes:
        c = FaultController(NodeConfig(node_id=n, cluster_members=nodes, db_path=tmp_path/n))
        c.configure(cfg(groups))
        for peer in nodes.keys()-{n}:
            if any(n in g and peer in g for g in groups):
                c.check_inbound(peer)
                c.check_reply(peer,c.revision)
            else:
                for gate in (lambda: c.check_inbound(peer),lambda: c.check_reply(peer,c.revision)):
                    with pytest.raises(PeerFaultRejected):
                        gate()


@pytest.mark.parametrize("groups", [[],[["node1"]],[[]], [["node1"],["node2","node3","node4"]],
    [["node1","node1"],["node2","node3","node4","node5"]],
    [["node1"],["node2","node3","node4","node5","bad"]],
    [["node1"],[]],"wrong", [["node1"],[True,"node3","node4","node5"]]])
def test_fi03_invalid_atomic(controller, groups):
    before = controller.snapshot()
    with pytest.raises(ValueError):
        controller.configure(cfg(groups))
    assert before == controller.snapshot()


@pytest.mark.parametrize("change", [
    {"peer_id":"node1"},{"peer_id":"alien"},{"phase":"inbound"},{"action":"random"},
    {"delay_ms":True},{"delay_ms":1.0},{"delay_ms":"1"},{"delay_ms":0},{"delay_ms":-1},
    {"delay_ms":5001},{"delay_ms":None},{"extra":1},{"action":"drop","delay_ms":3}])
def test_fi04_invalid_rule(controller, change):
    before = controller.snapshot()
    rule = {"peer_id":"node2","phase":"request","action":"delay","delay_ms":50}
    with pytest.raises(ValueError):
        controller.configure(cfg(rules=[{**rule,**change}]))
    assert controller.snapshot()==before


def test_fi04_valid_rules_and_duplicate(controller):
    rules=[{"peer_id":"node2","phase":"request","action":"delay","delay_ms":1},
           {"peer_id":"node2","phase":"response","action":"delay","delay_ms":5000},
           {"peer_id":"node3","phase":"request","action":"drop","delay_ms":None}]
    controller.configure(cfg(rules=rules))
    before = controller.snapshot()
    with pytest.raises(ValueError):
        controller.configure(cfg(rules=rules+[rules[0]]))
    assert controller.snapshot()==before


@pytest.mark.parametrize("raw", [b'{"a":1,"a":2}',b'{"a":{"b":0,"b":1}}',b'{"a":NaN}',b'\xff',b'{"x":Infinity}'])
def test_fi05_strict_json(raw):
    with pytest.raises(ValueError):
        strict_json(raw)
