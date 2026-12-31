"""SK14–18/SK26: deterministic analysis validation and actual temp storage."""

import asyncio
from copy import deepcopy
import json
from uuid import uuid4

import pytest

from scripts.measure_ordering import queue_trial,summarize,validate_counts,open_db,reopen_clock
from scripts.verify_live_skew import analyze_traces,verify_ordering
from src.ordering.persistent_clock import PersistentLamportClock
from src.replication.storage import SQLiteStore


def fixture_trace():
    """Synthetic comparator-only observations; never presented as live evidence."""
    names=["node1","node2","node3"]
    offsets={"node1":10000,"node2":0,"node3":0}
    traces={n:{"node_id":n,"member_ids":names,"instance_id":str(uuid4()),
               "offset_ms":offsets[n],"application_time_s":1000+offsets[n]/1000,
               "capture_enabled":False,"capture_generation":1,"total_captured":0,
               "evicted":0,"capture_errors":0,"events":[]} for n in names}
    def event(node,kind,sender,msg,correlation,rpc,before,wire,after,wall):
        s=traces[node]
        s["total_captured"]+=1
        s["events"].append(dict(node_id=node,instance_id=s["instance_id"],capture_generation=1,
               seq=s["total_captured"],event=kind,message_id=msg,sender_id=sender,
               correlation_id=correlation,rpc_type=rpc,local_before=before,wire_lamport=wire,
               local_after=after,offset_ms=offsets[node],wall_time_s=wall))
    event("node1","send_attempt","node1","q",None,"AppendEntries",0,1,1,1010)
    event("node2","receive_accepted","node1","q",None,"AppendEntries",0,1,2,1000)
    event("node2","send_attempt","node2","r","q","AppendResponse",2,3,3,1000.1)
    event("node1","receive_accepted","node2","r","q","AppendResponse",1,3,4,1010.1)
    event("node1","send_attempt","node1","q2",None,"AppendEntries",4,5,5,1010.2)
    event("node3","receive_accepted","node1","q2",None,"AppendEntries",0,5,6,1000.2)
    return traces,offsets


def test_sk14_sk18_matching():
    traces,offsets=fixture_trace()
    result=analyze_traces(traces,offsets,target="node1")
    assert result["matched_edges"]==3 and result["complete_chains"]==1
    assert result["wall_inversions"]==2 and result["logical_violations"]==0


@pytest.mark.parametrize("variant",["recurrence","duplicate","correlation","wire","local",
    "generation","eviction","failure","active","insufficient","no_inversion","missing"])
def test_sk15_sk16_reject(variant):
    traces,offsets=fixture_trace()
    a,b=traces["node1"],traces["node2"]
    if variant=="recurrence":
        a["events"][0]["local_after"]=2
    elif variant=="duplicate":
        duplicate=deepcopy(b["events"][0])
        duplicate["seq"]=3
        duplicate["local_before"]=3
        duplicate["local_after"]=4
        b["events"].append(duplicate)
        b["total_captured"]+=1
    elif variant=="correlation":
        a["events"][1]["correlation_id"]="wrong"
    elif variant=="wire":
        b["events"][0]["wire_lamport"]=0
        b["events"][0]["local_after"]=1
    elif variant=="local":
        a["events"][2]["local_before"]=0
        a["events"][2]["local_after"]=1
        a["events"][2]["wire_lamport"]=1
    elif variant=="generation":
        a["events"][0]["capture_generation"]=2
    elif variant=="eviction":
        a["evicted"]=1
    elif variant=="failure":
        a["capture_errors"]=1
    elif variant=="active":
        a["capture_enabled"]=True
    elif variant=="insufficient":
        traces["node3"]["events"]=[]
        traces["node3"]["total_captured"]=0
    elif variant=="no_inversion":
        a["events"][0]["wall_time_s"]=999
        a["events"][2]["wall_time_s"]=999
        b["events"][1]["wall_time_s"]=999
    elif variant=="missing":
        del traces["node3"]
    with pytest.raises(ValueError):
        analyze_traces(traces,offsets,target="node1")


def test_sk15_instance_id_change():
    traces,offsets=fixture_trace()
    generations={n:(t["instance_id"],t["capture_generation"]) for n,t in traces.items()}
    generations["node1"]=(str(uuid4()),1)
    with pytest.raises(ValueError):
        analyze_traces(traces,offsets,target="node1",generations=generations)


def test_sk23_key_order_and_identity():
    body={"request_id":"one","event_id":"event-1","seat_id":"A01","client_id":"c"}
    cmd={"type":"BOOK","payload":body,
         "ordering_key":{"logical_timestamp":4,"request_id":"one","node_id":"node1"}}
    prefix=[[1,1,json.dumps(cmd)]]
    observation=(1,"BOOK",body,"node1",{"original_applied_index":1,"request_id":"one"})
    assert verify_ordering(prefix,["node1","node2","node3"],[observation])==1
    with pytest.raises(AssertionError):
        verify_ordering(prefix+[[2,1,json.dumps(cmd)]],["node1","node2","node3"],[])
    with pytest.raises(AssertionError):
        verify_ordering(prefix,["node1","node2","node3"],
                        [(1,"BOOK",body,"node2",observation[-1])])


def test_sk18_summary_bounds():
    summary=summarize([1000,2000,3000,4000])
    assert summary["count"]==4 and summary["median"]==2.5 and summary["p95"]==4
    assert summary["unit"]=="microseconds" and summary["exploratory_p95"]
    for invalid in ([],[False],[1.0],[-1]):
        with pytest.raises(ValueError):
            summarize(invalid)
    for args in ((99,30),(100,29),(10001,30),(True,30),(100,1001)):
        with pytest.raises(ValueError):
            validate_counts(*args)


@pytest.mark.parametrize("window",[0,.005])
def test_sk26_real_temp_db_and_queue(tmp_path,window):
    path=tmp_path/"queue.sqlite3"
    result=asyncio.run(queue_trial(path,2,1,window,10))
    assert result["summary"]["count"]==2
    assert all(sum(cohorts)==10 for cohorts in result["cohort_drain_sizes"])
    assert result["restored_clock"]==30
    assert reopen_clock(path,30)==30
