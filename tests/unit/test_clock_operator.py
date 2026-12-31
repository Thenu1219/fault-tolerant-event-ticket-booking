"""SK17: operator input, identity, readback and bounds."""

import asyncio

import httpx
import pytest

from scripts.clock_skew import Operator, ControlError, MAX_REPLY_BYTES
from src.ordering.skew_control import ClockControl
from src.ordering.wall_clock import WallClock
from test_clock_controls import control_config


def test_sk17_verified_replacement_and_clear(control_config):
    control = ClockControl(control_config, WallClock(lambda: 1000))
    calls = []
    def response(request):
        calls.append(request.method)
        if request.method == "PUT":
            import json
            control.configure(**json.loads(request.content))
        if request.method == "DELETE":
            control.clear()
        return httpx.Response(200, json=control.snapshot().wire())

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            op = Operator(control_config.cluster_members, client)
            assert (await op.set("node1", 10000, True))["offset_ms"] == 10000
            assert not (await op.clear("node1"))["capture_enabled"]
            assert calls == ["GET", "PUT", "GET", "GET", "DELETE", "GET"]
    asyncio.run(run())


@pytest.mark.parametrize("variant", ["identity", "membership", "bad-type", "http", "large"])
def test_sk17_reject_before_mutation(control_config, variant):
    control = ClockControl(control_config, WallClock(lambda: 1000))
    calls = []
    def response(request):
        calls.append(request.method)
        wire = control.snapshot().wire()
        if variant == "identity":
            wire["node_id"] = "node2"
        elif variant == "membership":
            wire["member_ids"] = ["node1"]
        elif variant == "bad-type":
            wire["offset_ms"] = False
        elif variant == "http":
            return httpx.Response(503)
        elif variant == "large":
            return httpx.Response(200, content=b"x" * (MAX_REPLY_BYTES+1))
        return httpx.Response(200, json=wire)
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            op = Operator(control_config.cluster_members, client)
            with pytest.raises(ControlError):
                await op.set("node1", 10000, True)
            assert calls == ["GET"]
    asyncio.run(run())


def test_sk17_readback_mismatch(control_config):
    control=ClockControl(control_config,WallClock(lambda:1000))
    calls=[]
    def response(request):
        calls.append(request.method)
        # A server that acknowledges PUT without applying it.
        return httpx.Response(200,json=control.snapshot().wire())
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            op=Operator(control_config.cluster_members,client)
            with pytest.raises(ControlError,match="readback mismatch"):
                await op.set("node1",10000,True)
            assert calls==["GET","PUT","GET"]
    asyncio.run(run())


def test_sk17_total_deadline_and_invalid_target(control_config,monkeypatch):
    import scripts.clock_skew as module
    calls=[]
    async def response(request):
        calls.append(request.method)
        await asyncio.sleep(1)
        raise AssertionError("Deadline must cancel slow request")
    monkeypatch.setattr(module,"DEADLINE_S",.02)
    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
            op=Operator(control_config.cluster_members,client)
            with pytest.raises(ControlError):
                await op.set("missing",10000,True)
            with pytest.raises(ValueError):
                await op.set("node1",60001,True)
            assert calls==[]
            with pytest.raises(ControlError):
                await op.set("node1",10000,True)
            assert calls==["GET"]
    asyncio.run(run())
