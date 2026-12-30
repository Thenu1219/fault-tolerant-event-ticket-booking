"""Repeatable live TCP/Docker fault verification; never reset durable volumes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
from uuid import uuid4

import httpx

from scripts.faults import Operator, EMPTY, PATH, emit
from src.replication.recovery import state_digest

ROOT = Path(__file__).resolve().parents[1]


def evidence(db):
    """Read a single consistent snapshot; no changes to durable state."""
    db.execute("BEGIN")
    try:
        commit, applied = db.execute(
            "SELECT commit_index,last_applied FROM raft_metadata JOIN state_metadata USING(singleton)"
        ).fetchone()
        rows = db.execute(
            "SELECT log_index,term,command_json FROM raft_log WHERE log_index<=? ORDER BY log_index", (applied,)
        ).fetchall()
        assert [r[0] for r in rows] == list(range(1, applied+1))
        return {"commit":commit,"applied":applied,"prefix":[list(r) for r in rows],
                "digest":state_digest(db), "bookings":[list(r) for r in db.execute(
                 "SELECT event_id,seat_id,request_id FROM bookings ORDER BY event_id,seat_id")],
                "results":[list(r) for r in db.execute(
                 "SELECT request_id,outcome_code,applied_index FROM request_results ORDER BY request_id")]}
    finally:
        db.rollback()


class Scenario:
    """Common assertions over actual HTTP and read-only durable observations."""

    def __init__(self, lab):
        self.lab=lab
        self.nodes=lab.members
        self.client=httpx.Client(trust_env=False,timeout=3,follow_redirects=False)
        self.operator=Operator(self.nodes,self.client)
        self.leaders={}
        self.last_prefix=[]
        self.results=[]

    def status(self,n):
        r=self.client.get(self.nodes[n]+"/cluster/status")
        r.raise_for_status()
        s=r.json()
        assert s["node_id"]==n
        if s["role"]=="LEADER":
            previous=self.leaders.setdefault(s["term"],n)
            assert previous==n, ("two observed leaders in one term",previous,s)
        assert self.client.get(self.nodes[n]+"/health").status_code==200
        return s

    def stable(self,names,min_index=1,min_term=1):
        start=time.monotonic()
        last=None
        since=start
        first_observed=False
        while time.monotonic()-start<45:
            try:
                statuses={n:self.status(n) for n in names}
            except httpx.HTTPError:
                last=None
                time.sleep(.15)
                continue
            leaders=[s for s in statuses.values() if s["role"]=="LEADER"]
            good=False
            if len(leaders)==1:
                leader=leaders[0]
                if leader["term"]>=min_term and not first_observed:
                    emit(marker="first_observed_leader",node=leader["node_id"],
                         term=leader["term"],elapsed_s=time.monotonic()-start)
                    first_observed=True
                good=(leader["term"]>=min_term and leader["commit_index"]>=min_index and
                      all(s["term"]==leader["term"] and s["leader_id"]==leader["node_id"]
                          and s["commit_index"]==s["last_applied"]==leader["commit_index"]
                          for s in statuses.values()))
            if good:
                key=leader["node_id"],leader["term"],leader["commit_index"]
                if key!=last:
                    last=key
                    since=time.monotonic()
                elif time.monotonic()-since>=1.9:
                    emit(marker="stable",statuses=statuses,duration_s=time.monotonic()-start)
                    return leader, statuses
            else:
                last=None
            time.sleep(.12)
        raise AssertionError(f"Convergence timeout: {names}, {last}")

    def call(self,n,method,path,body=None):
        start=time.monotonic()
        with httpx.Client(trust_env=False,timeout=8,follow_redirects=False) as c:
            r=c.request(method,self.nodes[n]+"/api/v1"+path,json=body)
        result=r.json()
        emit(node=n,method=method,path=path,status=r.status_code,
             request=body,result=result,duration_s=time.monotonic()-start)
        return r.status_code,result

    def book(self,n,rid,seat):
        return self.call(n,"POST","/bookings",self.payload(rid,seat))

    @staticmethod
    def payload(rid,seat):
        return {"request_id":rid,"client_id":"fault-lab","event_id":"event-1","seat_id":seat}

    def confirmed(self,n,rid,seat):
        status,result=self.book(n,rid,seat)
        assert status in (200,201) and result["outcome"]=="CONFIRMED",(status,result)
        self.results.append((rid,"CONFIRMED",result["original_applied_index"]))
        return result

    def compare(self,names,index,bookings):
        # Status and separate durable snapshots are not an atomic cluster read.
        # A new leader can commit a NOOP while we collect the snapshots.
        # Require an identical, common applied index; allow only NOOP progress
        # beyond the observed watermark, and never accept divergent history.
        names=list(names)
        assert names and index>=len(self.last_prefix)
        requested=index
        observed_prefix=self.last_prefix
        per_node_index={}
        by_index={}
        noop={"ordering_key":None,"payload":{},"type":"NOOP"}
        for attempt in range(1,4):
            rows=[self.lab.durable(n) for n in names]
            emit(marker="durable_snapshot_observation",requested_index=requested,attempt=attempt,
                 indexes={n:{"commit":d["commit"],"applied":d["applied"],"digest":d["digest"]}
                          for n,d in zip(names,rows)})
            for n,d in zip(names,rows):
                applied=d["applied"]
                assert d["commit"]==applied>=requested, ("invalid durable watermark",n,requested,d)
                assert applied>=per_node_index.get(n,requested), ("durable index regressed",n)
                per_node_index[n]=applied
                prefix=d["prefix"]
                assert [r[0] for r in prefix]==list(range(1,applied+1)), ("noncontiguous prefix",n)
                overlap=min(len(observed_prefix),len(prefix))
                assert prefix[:overlap]==observed_prefix[:overlap], ("committed prefix divergence",n)
                assert all(json.loads(r[2])==noop for r in prefix[requested:]), (
                    "unexpected non-NOOP advancement",n,requested,applied)
                if len(prefix)>len(observed_prefix):
                    observed_prefix=prefix
                assert len(d["bookings"])==bookings
                assert len({tuple(r[:2]) for r in d["bookings"]})==bookings
                assert all(list(r) in d["results"] for r in self.results)
                # Business digests are compared only at the same applied index.
                assert d==by_index.setdefault(applied,d), ("same-index durable divergence",n,applied)
            first=rows[0]
            if all(d["applied"]==first["applied"] for d in rows):
                assert all(d==first for d in rows)
                self.last_prefix=first["prefix"]
                emit(marker="durable",nodes=names,index=first["applied"],requested_index=requested,
                     digest=first["digest"],bookings=first["bookings"],results=first["results"])
                return first
            if attempt<3:
                time.sleep(.15)
        raise AssertionError(f"No common durable applied index after three observations: {per_node_index}")

    def wait_counter(self,n,peer,phase,action,before=0):
        start=time.monotonic()
        while time.monotonic()-start<12:
            snapshot=self.operator.request(n)
            value=snapshot["counters"].get(peer,{}).get(phase,{}).get(action,0)
            if value>before:
                return
            time.sleep(.15)
        raise AssertionError(f"No actual fault activity: {n} {peer} {phase} {action}")

    def directed(self,leader,peer,phase,action,delay=None):
        before=self.operator.request(leader)["counters"].get(peer,{}).get(phase,{}).get(action,0)
        self.operator.set(leader,{"partition_groups":None,"rules":[
            {"peer_id":peer,"phase":phase,"action":action,**({"delay_ms":delay} if delay else {})}]})
        self.wait_counter(leader,peer,phase,action,before)
        # Observe the actual quorum operation while the fault is active.
        # The rule covers one direction only; its recipient can legitimately
        # become leader. Poll every member, including that recipient.
        deadline=time.monotonic()+12
        succeeded=False
        try:
            while time.monotonic()<deadline and not succeeded:
                candidates=[self.status(n) for n in self.nodes]
                for candidate in candidates:
                    if candidate["role"]=="LEADER":
                        code,_=self.call(candidate["node_id"],"GET","/events/event-1/seats")
                        if code==200:
                            emit(marker="directed_fault_authoritative", fault_source=leader,
                                 fault_peer=peer, phase=phase, action=action, delay_ms=delay,
                                 observed_leader=candidate["node_id"], observed_term=candidate["term"])
                            succeeded=True
                            break
                if not succeeded:
                    time.sleep(.12)
            assert succeeded, "No authoritative operation during directed fault"
        finally:
            self.operator.clear(leader)
        return self.stable(self.nodes)[0]

    def run(self):
        n=list(self.nodes)
        try:
            leader,statuses=self.stable(n)
            identities=self.lab.identities(n)
            self.confirmed(leader["node_id"],"pre-cut","A01")
            assert self.call(leader["node_id"],"GET","/events/event-1/seats")[0]==200
            leader,statuses=self.stable(n)
            self.compare(n,leader["commit_index"],1)
            # All faults use real heartbeat/replication traffic.
            for phase,action,delay in [("request","delay",35),("response","delay",35),
                                      ("request","delay",700),("response","drop",None)]:
                old=leader["node_id"]
                leader=self.directed(old,next(x for x in n if x!=old),phase,action,delay)
            leader,statuses=self.stable(n)
            self.compare(n,leader["commit_index"],1)
            old=leader["node_id"]
            minority=[old]+[x for x in n if x!=old][:len(n)//2-1]
            majority=[x for x in n if x not in minority]
            before=self.operator.status()
            self.operator.partition([majority,minority])
            barrier=time.monotonic()
            assert self.lab.identities(n)==identities
            new,statuses=self.stable(majority,min_term=leader["term"]+1)
            # Actual cross-cut activity from both groups (not synthetic RPCs).
            for group,other in [(majority,minority),(minority,majority)]:
                started=time.monotonic()
                while True:
                    snapshots=self.operator.status()
                    if any(snapshots[a]["counters"].get(b,{}).get("request",{}).get("partition",0)>
                           before[a]["counters"].get(b,{}).get("request",{}).get("partition",0)
                           for a in group for b in other):
                        break
                    assert time.monotonic()-started<12, "Missing real cross-cut denial"
                    time.sleep(.15)
            self.confirmed(new["node_id"],"majority","A02")
            emit(marker="first_new_committed_booking_after_cut",duration_s=time.monotonic()-barrier)
            assert self.call(new["node_id"],"GET","/events/event-1/seats")[0]==200
            new,statuses=self.stable(majority)
            self.compare(majority,new["commit_index"],2)
            watermarks={x:self.lab.durable(x) for x in minority}
            unknown=[]
            for i,x in enumerate(minority):
                rid=f"minority-{i}"
                unknown.append(rid)
                for method,path,body in [("POST","/bookings",self.payload(rid,"A03")),
                    ("GET","/events/event-1/seats",None),("GET",f"/requests/{rid}",None)]:
                    code,result=self.call(x,method,path,body)
                    assert (code,result.get("code")) in {(503,"NOT_LEADER"),(503,"QUEUE_FULL"),(504,"OUTCOME_UNKNOWN")},(code,result)
                    assert "applied_index" not in result and result["retryable"]
                assert self.call(x,"GET","/events")[0]==200
                fresh=self.lab.durable(x)
                assert fresh==watermarks[x] and all(row[0]!=rid for row in fresh["results"])
                self.status(x)
            with ThreadPoolExecutor(max_workers=2) as pool:
                responses=list(pool.map(lambda rid:self.book(new["node_id"],rid,"A03"),["race-a","race-b"]))
            assert sorted(code for code,_ in responses)==[201,409]
            assert {r["outcome"] for _,r in responses}=={"CONFIRMED","SEAT_ALREADY_BOOKED"}
            for _,r in responses:
                self.results.append((r["request_id"],r["outcome"],r["original_applied_index"]))
            # Full-map CLI may reach majority even when starting at minority.
            env={**os.environ,"FTB_CLIENT_NODES":json.dumps(self.nodes)}
            r=subprocess.run([sys.executable,"-m","client","--start-node",minority[0],
                            "book","--request-id","cli","--client-id","fault-lab",
                            "--event-id","event-1","--seat-id","A04"],cwd=ROOT,env=env,
                            text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=20)
            print(r.stdout,flush=True)
            assert r.returncode==0
            result=json.loads(r.stdout.splitlines()[-1])
            assert result["category"]=="DEFINITIVE" and result["outcome"]=="CONFIRMED" and result["contacted_node"] in majority
            self.results.append(("cli","CONFIRMED",result["response"]["original_applied_index"]))
            new,statuses=self.stable(majority)
            self.compare(majority,new["commit_index"],4)
            for x in minority:
                self.status(x)
                assert self.lab.durable(x)==watermarks[x]
            assert self.lab.identities(n)==identities
            self.operator.heal()
            healed=time.monotonic()
            leader,statuses=self.stable(n,min_index=len(self.last_prefix))
            self.compare(n,leader["commit_index"],4)
            emit(marker="healed_convergence",duration_s=time.monotonic()-healed)
            for rid in unknown:
                code,result=self.book(leader["node_id"],rid,"A03")
                assert code==409 and result["outcome"]=="SEAT_ALREADY_BOOKED"
                self.results.append((rid,"SEAT_ALREADY_BOOKED",result["original_applied_index"]))
                r=self.call(leader["node_id"],"GET",f"/requests/{rid}")
                assert r[0]==200 and r[1]["outcome"]=="SEAT_ALREADY_BOOKED"
            leader,statuses=self.stable(n)
            self.compare(n,leader["commit_index"],4)
            recovering=next(x for x in n if x!=leader["node_id"])
            self.lab.stop(recovering)
            active=[x for x in n if x!=recovering]
            leader,statuses=self.stable(active)
            result=self.confirmed(leader["node_id"],"while-down","A05")
            leader,statuses=self.stable(active,min_index=result["applied_index"])
            self.compare(active,leader["commit_index"],5)
            start=time.monotonic()
            self.lab.start(recovering)
            leader,statuses=self.stable(n,min_index=len(self.last_prefix))
            self.compare(n,leader["commit_index"],5)
            emit(marker="restarted_catchup",duration_s=time.monotonic()-start)
            assert self.operator.status()[recovering]["config"]==EMPTY
            self.confirmed(leader["node_id"],"final","A06")
            leader,statuses=self.stable(n)
            self.compare(n,leader["commit_index"],6)
        finally:
            try:
                self.operator.heal()
            finally:
                self.client.close()


class DockerLab:
    def __init__(self,size,enabled):
        self.name=f"ftb026-{size}-{uuid4().hex[:10]}"
        self.size=size
        self.members={f"node{i}":f"http://127.0.0.1:{8000+i}" for i in range(1,size+1)}
        self.compose=["docker","compose","-p",self.name,"-f",
                      "docker-compose.yml" if size==3 else "docker-compose.five.yml"]
        self.env={**os.environ,"FTB_ENABLE_FAULTS":"1" if enabled else "0"}

    def command(self,*args):
        result=subprocess.run([*self.compose,*args],cwd=ROOT,env=self.env,
                              capture_output=True,text=True,timeout=600,check=True)
        if result.stderr:
            print(result.stderr,flush=True)
        return result.stdout.strip()

    def inspect(self,node):
        cid=self.command("ps","-q",node)
        assert cid
        result=subprocess.run(["docker","inspect",cid],cwd=ROOT,text=True,
                              capture_output=True,check=True,timeout=15)
        return json.loads(result.stdout)[0]

    def identities(self,names):
        out={}
        for n in names:
            info=self.inspect(n)
            assert info["State"]["Running"]
            out[n]=(info["Id"],info["State"]["StartedAt"],info["RestartCount"])
        emit(marker="container_identities",identities=out)
        return out

    def durable(self,n):
        code=("import sqlite3,json; from src.replication.recovery import state_digest;"
              "db=sqlite3.connect('file:/data/node.sqlite3?mode=ro',uri=True);"
              "db.execute('BEGIN');"
              "c=db.execute('SELECT commit_index FROM raft_metadata').fetchone()[0];"
              "a=db.execute('SELECT last_applied FROM state_metadata').fetchone()[0];"
              "print(json.dumps(dict(commit=c,applied=a,prefix=db.execute('SELECT log_index,term,command_json FROM raft_log WHERE log_index<=? ORDER BY log_index',(a,)).fetchall(),digest=state_digest(db),bookings=db.execute('SELECT event_id,seat_id,request_id FROM bookings ORDER BY event_id,seat_id').fetchall(),results=db.execute('SELECT request_id,outcome_code,applied_index FROM request_results ORDER BY request_id').fetchall())));db.close()")
        return json.loads(self.command("exec","-T",n,"python","-c",code))

    def stop(self,n):
        old=self.inspect(n)
        self.command("stop",n)
        result=subprocess.run(["docker","inspect",old["Id"]],capture_output=True,text=True,check=True,timeout=15)
        assert not json.loads(result.stdout)[0]["State"]["Running"]
        port=int(self.members[n].rsplit(":",1)[1])
        deadline=time.monotonic()+5
        while True:
            with socket.socket() as sock:
                sock.settimeout(1)
                if sock.connect_ex(("127.0.0.1",port))!=0:
                    break
            if time.monotonic()>=deadline:
                raise AssertionError("Stopped node port still open")
            time.sleep(.1)
        self._stopped_id=old["Id"]
        self._stopped_mounts=old["Mounts"]
        emit(marker="stopped",node=n)

    def start(self,n):
        self.command("start",n)
        info=self.inspect(n)
        assert info["Id"]==self._stopped_id and info["Mounts"]==self._stopped_mounts

    def up(self):
        self.command("config","--quiet")
        self.command("up","-d","--build")

    def close(self):
        try:
            print(self.command("logs","--no-color"),flush=True)
        finally:
            self.command("down")
            emit(marker="named_volumes_retained",project=self.name)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode",choices=("three","five","both"),default="both")
    args=parser.parse_args(argv)
    subprocess.run(["git","diff","--quiet"],cwd=ROOT,check=True)
    untracked=subprocess.check_output(["git","ls-files","--others","--exclude-standard"],cwd=ROOT)
    if untracked.strip():
        raise RuntimeError("Stage reviewed source before runtime verification; untracked files present")
    for cmd in [["git","rev-parse","HEAD"],["git","write-tree"],
                ["docker","version"],["docker","compose","version"]]:
        subprocess.run(cmd,cwd=ROOT,check=True,timeout=30)
    for size in (3,5) if args.mode=="both" else (3 if args.mode=="three" else 5,):
        for enabled in (False,True):
            lab=DockerLab(size,enabled)
            emit(marker="docker_lab",size=size,enabled=enabled,project=lab.name,
                 heartbeat_ms=150,election_min_ms=750,election_max_ms=1500,rpc_timeout_ms=300)
            for url in lab.members.values():
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1",int(url.rsplit(":",1)[1])))
            try:
                lab.up()
                if not enabled:
                    scenario=Scenario(lab)
                    try:
                        scenario.stable(lab.members)
                        assert all(scenario.client.get(u+PATH).status_code==404 for u in lab.members.values())
                    finally:
                        scenario.client.close()
                else:
                    Scenario(lab).run()
            finally:
                # Only this project is affected. No volume deletion.
                lab.close()
            emit(size=size,enabled=enabled,verification="PASSED")
    print("All requested FTB-026 Docker checks PASSED",flush=True)
    return 0


if __name__=="__main__":
    sys.exit(main())
