"""FI05/FI08/FI09/FI19–FI22: admin and inbound runtime boundaries."""
import asyncio

import pytest
from fastapi.testclient import TestClient
from test_internal_api import config, vote, append, persisted

from src.main import create_app
from src.node import NodeRuntime
from src.common.schemas import RpcEnvelope, RequestVote, VoteResponse
from src.fault_tolerance.faults import PeerFaultRejected

PATH="/admin/v1/faults"
CUT={"partition_groups":[["node1","node3"],["node2"]],"rules":[]}


def test_fi08_default(config,monkeypatch):
    monkeypatch.delenv("FTB_ENABLE_FAULTS",raising=False)
    with TestClient(create_app(config)) as client:
        assert client.get(PATH).status_code==404
    monkeypatch.setenv("FTB_ENABLE_FAULTS","true")
    with pytest.raises(ValueError): create_app(config)


def test_fi09_fi19_fi20_admin_and_inbound(config):
    app=create_app(config,enable_faults=True)
    with TestClient(app) as client:
        assert client.get(PATH).json()["revision"]==0
        r=client.put(PATH,json=CUT)
        assert r.status_code==200 and r.headers["cache-control"]=="no-store"
        before=persisted(config)
        for endpoint,body in [("vote",vote()),("append",append())]:
            assert client.post("/internal/v1/"+endpoint,json=body).status_code==503
        assert persisted(config)==before
        assert client.get("/cluster/status").status_code==200
        assert client.post("/internal/v1/vote",json=vote(peer="unknown")).status_code==422
        assert client.post("/internal/v1/vote",json=vote(peer="node3")).status_code==200
        r=client.delete(PATH)
        assert r.status_code==200 and r.json()["revision"]==2
        assert client.delete(PATH).json()["revision"]==2
        assert client.post("/internal/v1/append",json=append()).status_code==200
    with TestClient(create_app(config,enable_faults=True)) as client:
        assert client.get(PATH).json()["revision"]==0


@pytest.mark.parametrize("raw,ct,status",[(b'{"rules":[],"rules":[],"partition_groups":null}',"application/json",422),
    (b'\xff',"application/json",422),(b'{"rules":[],"partition_groups":NaN}',"application/json",422),
    (b'{}',"text/plain",422),(b' '*16385,"application/json",413)])
def test_fi05_invalid_control_preserves_policy(config,raw,ct,status):
    with TestClient(create_app(config,enable_faults=True)) as client:
        before=client.put(PATH,json=CUT).json()
        assert client.put(PATH,content=raw,headers={"content-type":ct}).status_code==status
        assert client.get(PATH).json()==before


def test_fi21_inbound_revision_fence(config):
    async def scenario():
        node=NodeRuntime(config,enable_faults=True)
        await node.start()
        entered,release=asyncio.Event(),asyncio.Event()
        async def dispatch(payload):
            entered.set()
            await release.wait()
            return VoteResponse(term=payload.term,vote_granted=False)
        try:
            envelope=RpcEnvelope[RequestVote].model_validate(vote())
            task=asyncio.create_task(node._receive(envelope,dispatch))
            await entered.wait()
            received=node.clock.value
            node.faults.configure(CUT)
            node.faults.clear()
            release.set()
            with pytest.raises(PeerFaultRejected): await task
            assert node.clock.value==received
            node.check_available()
        finally:
            await node.stop()
    asyncio.run(scenario())


def test_fi19_fi20_denied_does_not_reset_timer(config):
    async def scenario():
        node=NodeRuntime(config,enable_faults=True)
        await node.start()
        try:
            node.faults.configure(CUT)
            old=node.timers._election_generation
            before=persisted(config)
            with pytest.raises(PeerFaultRejected):
                await node.receive_vote(RpcEnvelope[RequestVote].model_validate(vote()))
            from src.common.schemas import AppendEntries
            with pytest.raises(PeerFaultRejected):
                await node.receive_append(RpcEnvelope[AppendEntries].model_validate(append()))
            assert node.timers._election_generation==old
            assert persisted(config)==before
        finally:
            await node.stop()
    asyncio.run(scenario())


def test_fi09_fi22_restart_clears_active_faults_preserves_durable_state(config):
    with TestClient(create_app(config,enable_faults=True)) as client:
        assert client.post("/internal/v1/append",json=append()).status_code==200
        before=persisted(config)
        client.put(PATH,json=CUT)
        assert client.get(PATH).json()["config"]["partition_groups"] is not None
    with TestClient(create_app(config,enable_faults=True)) as client:
        snapshot=client.get(PATH).json()
        assert snapshot["revision"]==0 and snapshot["config"]=={"partition_groups":None,"rules":[]}
        assert snapshot["counters"]=={}
        assert persisted(config)==before
