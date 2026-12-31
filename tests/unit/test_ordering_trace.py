"""SK09–13: real durable hook observations, not fabricated RPC samples."""

import asyncio
from uuid import uuid4

import pytest

from src.common.schemas import AppendEntries, AppendResponse, RequestVote, RpcEnvelope, VoteResponse
from src.node import NodeRuntime
from src.ordering.hooks import InvalidIncomingRpcError
from src.fault_tolerance.faults import PeerFaultRejected
from test_node import config, peer_vote


@pytest.mark.parametrize("payload,correlation", [
    (RequestVote(term=1,candidate_id="node1",last_log_index=0,last_log_term=0),None),
    (VoteResponse(term=1,vote_granted=True),"request-id"),
    (AppendEntries(term=1,leader_id="node1",prev_log_index=0,prev_log_term=0,
                   entries=[],leader_commit=0),None),
    (AppendResponse(term=1,success=True,match_index=0),"request-id"),
])
def test_sk09_durable_hook_recurrence(config, payload, correlation):
    async def run():
        runtime = NodeRuntime(config, enable_faults=True)
        await runtime.start()
        try:
            runtime.clock_control.configure(10000, True)
            before = runtime.clock.value
            message = runtime._stamp(payload, correlation_id=correlation)
            assert message.lamport == before + 1 == runtime.clock.value
            remote = message.model_copy(update={"message_id": str(uuid4()),
                                                 "sender_id": "node2", "lamport": before+5})
            runtime._observe(remote)
            trace = runtime.clock_control.trace_snapshot()
            send, receive = trace.events
            assert send.event == "send_attempt" and receive.event == "receive_accepted"
            assert send.wire_lamport == send.local_after == message.lamport
            assert receive.local_before == send.local_after
            assert receive.local_after == max(receive.local_before, remote.lamport)+1
            assert receive.local_after == runtime.store.load_clock() == runtime.clock.value
            assert send.rpc_type == receive.rpc_type == type(payload).__name__
            assert receive.offset_ms == send.offset_ms == 10000
            assert trace.status.total_captured == 2
        finally:
            await runtime.stop()
    asyncio.run(run())


def test_sk10_fault_and_invalid_receive_not_recorded(config):
    async def run():
        runtime = NodeRuntime(config, enable_faults=True)
        await runtime.start()
        try:
            runtime.clock_control.configure(0, True)
            bad = peer_vote().model_copy(update={"lamport": 2**54})
            with pytest.raises(InvalidIncomingRpcError):
                runtime._observe(bad)
            runtime.faults.configure({"partition_groups": [["node1"], ["node2","node3"]], "rules": []})
            with pytest.raises(PeerFaultRejected):
                await runtime.receive_vote(peer_vote())
            assert not runtime.clock_control.trace_snapshot().events
            runtime.check_available()
        finally:
            await runtime.stop()
    asyncio.run(run())


def test_sk11_diagnostic_failure_preserves_stamp(config, monkeypatch):
    async def run():
        runtime = NodeRuntime(config, enable_faults=True)
        await runtime.start()
        try:
            runtime.clock_control.configure(0, True)
            def fail(*args, **kwargs):
                raise RuntimeError("diagnostic-only failure")
            monkeypatch.setattr(runtime.clock_control, "record_send", fail)
            before = runtime.clock.value
            message = runtime._stamp(RequestVote(term=1, candidate_id="node1",
                                            last_log_index=0,last_log_term=0))
            assert message.lamport == before + 1 == runtime.store.load_clock()
            assert runtime.clock_control.snapshot().capture_errors == 1
            assert not runtime.clock_control.capture_enabled
            runtime.check_available()
        finally:
            await runtime.stop()
    asyncio.run(run())


@pytest.mark.parametrize("phase",["request","response"])
def test_sk12_real_hooks_with_transport_drop(config, phase):
    import httpx

    from src.fault_tolerance.transport import PeerTransport, TransportConnectionError

    async def run():
        caller=NodeRuntime(config,enable_faults=True)
        other_config=config.model_copy(update={"node_id":"node2",
            "db_path":config.db_path.parent/"node2.sqlite3"})
        receiver=NodeRuntime(other_config,enable_faults=True)
        await caller.start()
        try:
            await receiver.start()
            try:
                caller.clock_control.configure(10000,True)
                receiver.clock_control.configure(0,True)
                caller.faults.configure({"partition_groups":None,"rules":[
                    {"peer_id":"node2","phase":phase,"action":"drop"}]})
                delivered=[]
                async def handler(request):
                    delivered.append(request)
                    envelope=RpcEnvelope[RequestVote].model_validate_json(request.content)
                    reply=await receiver.receive_vote(envelope)
                    return httpx.Response(200,json=reply.model_dump(mode="json"))
                async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                    transport=PeerTransport(config,client,caller._stamp,caller._observe,
                                            faults=caller.faults)
                    with pytest.raises(TransportConnectionError):
                        await transport.call("node2","vote",RequestVote(term=1,candidate_id="node1",
                                                              last_log_index=0,last_log_term=0))
                events=caller.clock_control.trace_snapshot().events
                assert len(events)==1 and events[0].event=="send_attempt"
                other=receiver.clock_control.trace_snapshot().events
                if phase=="request":
                    assert not delivered and not other
                else:
                    assert len(delivered)==1
                    assert [e.event for e in other]==["receive_accepted","send_attempt"]
                    assert other[0].message_id==events[0].message_id==other[1].correlation_id
                caller.check_available()
                receiver.check_available()
            finally:
                await receiver.stop()
        finally:
            await caller.stop()
    asyncio.run(run())


def test_sk11_storage_failure_not_converted_to_diagnostic(config,monkeypatch):
    from src.replication.storage import StorageError

    async def run():
        runtime=NodeRuntime(config,enable_faults=True)
        await runtime.start()
        try:
            runtime.clock_control.configure(0,True)
            def fail(_):
                raise StorageError("test durable write failure")
            monkeypatch.setattr(runtime.store,"persist_clock",fail)
            with pytest.raises(StorageError):
                runtime._stamp(RequestVote(term=1,candidate_id="node1",
                                            last_log_index=0,last_log_term=0))
            assert isinstance(runtime.failure,StorageError)
            assert not runtime.clock_control.trace_snapshot().events
        finally:
            await runtime.stop()
    asyncio.run(run())
