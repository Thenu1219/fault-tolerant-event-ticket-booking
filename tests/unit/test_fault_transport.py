"""FI10–FI18: probe actual PeerTransport with controlled network boundaries."""
import asyncio
import json
import time

import httpx
import pytest

from test_transport import config, hooks, vote_request, append_request
from src.fault_tolerance.faults import FaultController
from src.fault_tolerance.transport import PeerTransport, TransportConnectionError, TransportTimeoutError, InvalidResponseError


def rule(c, phase, action, delay=None):
    c.configure({"partition_groups":None,"rules":[{"peer_id":"node2","phase":phase,"action":action,"delay_ms":delay}]})


def reply(req, rpc):
    payload = {"term":3,"vote_granted":True} if rpc=="vote" else {"term":3,"success":True,"match_index":0}
    return httpx.Response(200,json={"message_id":"reply","sender_id":"node2","lamport":7,
        "correlation_id":json.loads(req.content)["message_id"],"payload":payload})


@pytest.mark.parametrize("rpc",["vote","append"])
@pytest.mark.parametrize("phase",["request","response"])
def test_fi11_fi13_drop(config,hooks,vote_request,append_request,rpc,phase):
    async def scenario():
        c=FaultController(config)
        rule(c,phase,"drop")
        sent=[]
        async def handler(req):
            sent.append(req)
            return reply(req,rpc)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            with pytest.raises(TransportConnectionError):
                await t.call("node2",rpc,vote_request if rpc=="vote" else append_request)
        assert len(sent)==(phase=="response")
        assert len(hooks.stamp_calls)==1 and not hooks.observe_calls
        assert c.snapshot().wire()["counters"]["node2"][phase]["drop"]==1
    asyncio.run(scenario())


@pytest.mark.parametrize("phase",["request","response"])
@pytest.mark.parametrize("delay",[30,700])
def test_fi12_fi14_fi15_delay(config,hooks,vote_request,phase,delay):
    async def scenario():
        c=FaultController(config)
        rule(c,phase,"delay",delay)
        sent=[]
        async def handler(req):
            sent.append(time.monotonic())
            return reply(req,"vote")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            start=time.monotonic()
            if delay>300:
                with pytest.raises(TransportTimeoutError): await t.call("node2","vote",vote_request)
                assert time.monotonic()-start<1
                assert not hooks.observe_calls
            else:
                assert (await t.call("node2","vote",vote_request)).payload.vote_granted
                assert time.monotonic()-start>=0.025
                assert len(hooks.observe_calls)==1
    asyncio.run(scenario())


def test_fi15_single_total_deadline(config,hooks,vote_request):
    async def scenario():
        c=FaultController(config)
        c.configure({"partition_groups":None,"rules":[
            {"peer_id":"node2","phase":p,"action":"delay","delay_ms":180}
            for p in ("request","response")]})
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:reply(r,"vote"))) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            with pytest.raises(TransportTimeoutError): await t.call("node2","vote",vote_request)
            assert not hooks.observe_calls
    asyncio.run(scenario())


def test_fi16_fi17_fi18_inflight(config,hooks,vote_request):
    async def scenario():
        c=FaultController(config)
        entered,release=asyncio.Event(),asyncio.Event()
        async def handler(req):
            entered.set()
            await release.wait()
            return reply(req,"vote")
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            task=asyncio.create_task(t.call("node2","vote",vote_request))
            await entered.wait()
            c.configure({"partition_groups":[["node1","node3"],["node2"]],"rules":[]})
            c.clear()
            release.set()
            with pytest.raises(TransportConnectionError): await task
            assert not hooks.observe_calls
            await t.call("node2","vote",vote_request)
            assert len(hooks.observe_calls)==1
            c.configure({"partition_groups":[["node1","node3"],["node2"]],"rules":[]})
            with pytest.raises(TransportConnectionError): await t.call("node2","vote",vote_request)
            c.clear()
            rule(c,"request","delay",1000)
            task=asyncio.create_task(t.call("node2","vote",vote_request))
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError): await task
    asyncio.run(scenario())


@pytest.mark.parametrize("phase",["request","response"])
def test_fi17_fence_delayed_attempt_even_after_clear(config,hooks,vote_request,phase):
    async def scenario():
        c=FaultController(config)
        rule(c,phase,"delay",80)
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:reply(r,"vote"))) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            task=asyncio.create_task(t.call("node2","vote",vote_request))
            while not c.snapshot().wire()["counters"].get("node2",{}).get(phase,{}).get("delay"):
                assert not task.done()
                await asyncio.sleep(0)
            c.clear()
            with pytest.raises(TransportConnectionError):
                await task
            assert hooks.observe_calls==[]
            await t.call("node2","vote",vote_request)
            assert len(hooks.observe_calls)==1
    asyncio.run(scenario())


@pytest.mark.parametrize("rpc",["vote","append"])
def test_fi10_no_fault_enabled_roundtrip(config,hooks,vote_request,append_request,rpc):
    async def scenario():
        c=FaultController(config)
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:reply(r,rpc))) as client:
            t=PeerTransport(config,client,hooks.stamp,hooks.observe,faults=c)
            await t.call("node2",rpc,vote_request if rpc=="vote" else append_request)
            assert len(hooks.observe_calls)==len(hooks.stamp_calls)==1
            assert c.snapshot().counters==()
    asyncio.run(scenario())
