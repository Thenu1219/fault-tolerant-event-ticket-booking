"""Run real application clock skew/causal and booking consistency checks."""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import platform
import socket
import subprocess
import sys
import time

import httpx

from scripts.clock_skew import Operator as ClockOperator, PATH as CLOCK_PATH, validate_snapshot
from scripts.faults import EMPTY, emit
from scripts.verify_live_faults import DockerLab, ROOT, Scenario

REQUEST_REPLIES = {"RequestVote": "VoteResponse", "AppendEntries": "AppendResponse"}


def analyze_traces(traces, offsets, *, target=None, generations=None):
    """Count only unambiguous, actual matched cross-node causal edges.

    Every retained event must obey its local recurrence. Exclude edges that
    straddle offset configuration or capture boundaries; never infer delivery
    from a send alone. Require full causal chains, not just matching timestamps.
    """
    if not traces or set(traces) != set(offsets) or target not in (None,*offsets):
        raise ValueError("Missing trace or invalid phase target")
    if generations is not None and set(generations) != set(traces):
        raise ValueError("Missing capture identity")
    sends, receives = {}, {}
    for node, trace in traces.items():
        validate_snapshot(trace,node,offsets,trace=True)
        if (trace["capture_enabled"] or trace["capture_generation"]<=0 or trace["evicted"]
                or trace["capture_errors"] or trace["offset_ms"]!=offsets[node]):
            raise ValueError("Incomplete or unfrozen trace")
        if generations is not None and (
            trace["instance_id"],trace["capture_generation"]) != generations[node]:
            raise ValueError("Capture identity changed")
        previous = -1
        for event in trace["events"]:
            before,after,wire = (event[k] for k in ("local_before","local_after","wire_lamport"))
            if before<previous:
                raise ValueError("Local clock regressed within capture")
            previous=after
            request = event["rpc_type"] in REQUEST_REPLIES
            if request != (event["correlation_id"] is None):
                raise ValueError("Invalid request/reply correlation")
            key=(event["sender_id"],event["message_id"])
            if event["event"]=="send_attempt":
                if event["sender_id"]!=node or not (before+1==after==wire) or key in sends:
                    raise ValueError("Invalid or duplicate send")
                sends[key]=event
            else:
                if event["sender_id"]==node or after!=max(before,wire)+1 or key in receives:
                    raise ValueError("Invalid or ambiguous accepted receive")
                receives[key]=event
    pairs={}
    excluded=0
    inversions=0
    involving=0
    target_inversions=0
    for key in sends.keys() & receives.keys():
        send,receive=sends[key],receives[key]
        if any(send[k]!=receive[k] for k in ("wire_lamport","rpc_type","correlation_id")):
            raise ValueError("Inconsistent wire metadata")
        if send["node_id"]==receive["node_id"] or send["local_after"]>=receive["local_after"]:
            raise ValueError("Causal edge violation")
        if any(event["offset_ms"]!=offsets[event["node_id"]] for event in (send,receive)):
            excluded+=1
            continue
        pairs[key]=(send,receive)
        inversion=send["wall_time_s"]>receive["wall_time_s"]
        inversions+=inversion
        if target in (send["node_id"],receive["node_id"]):
            involving+=1
            target_inversions+=inversion
    chains=0
    target_chains=0
    for reply_send,reply_receive in pairs.values():
        if reply_send["rpc_type"] in REQUEST_REPLIES:
            continue
        request=pairs.get((reply_receive["node_id"],reply_send["correlation_id"]))
        if request is None:
            continue
        request_send,request_receive=request
        if (REQUEST_REPLIES.get(request_send["rpc_type"]) != reply_send["rpc_type"]
                or request_receive["node_id"]!=reply_send["node_id"]
                or not request_send["seq"]<reply_receive["seq"]
                or not request_receive["seq"]<reply_send["seq"]
                or not request_send["local_after"]<request_receive["local_after"]
                       <reply_send["local_after"]<reply_receive["local_after"]):
            raise ValueError("Invalid correlated request/reply chain")
        chains+=1
        target_chains+=target in (request_send["node_id"],request_receive["node_id"])
    result={"matched_edges":len(pairs),"unmatched_sends":len(sends.keys()-receives.keys()),
            "unmatched_receives":len(receives.keys()-sends.keys()),
            "excluded_transition_edges":excluded,"complete_chains":chains,
            "wall_inversions":inversions,"logical_violations":0,
            "target_edges":involving,"target_inversions":target_inversions,
            "target_chains":target_chains,"capture_events":sum(len(t["events"]) for t in traces.values())}
    if len(pairs)<3 or chains<1:
        raise ValueError(f"Insufficient causal observations: {result}")
    if target is not None and not (involving and target_chains and target_inversions):
        raise ValueError(f"Missing target inversion or full causal chain: {result}")
    return result


def verify_ordering(prefix, members, observations):
    """Validate ordered command keys and actual returned indexes."""
    prior={}
    term_leaders={}
    entries={}
    for index,term,raw in prefix:
        command=json.loads(raw)
        entries[index]=(term,command)
        if command["type"]=="NOOP":
            assert command["ordering_key"] is None
            continue
        assert command["type"] in ("BOOK","READ_SEATS","READ_REQUEST")
        key=command["ordering_key"]
        assert key["node_id"] in members and type(key["logical_timestamp"]) is int
        assert key["logical_timestamp"]>0 and key["request_id"]==command["payload"]["request_id"]
        assert term_leaders.setdefault(term,key["node_id"])==key["node_id"], "Multiple leader IDs in one committed term"
        scope=(term,key["node_id"])
        current=(key["logical_timestamp"],key["node_id"],key["request_id"])
        assert scope not in prior or current>prior[scope], "Same-term leader admission order regressed"
        prior[scope]=current
    assert entries and [*entries]==list(range(1,len(entries)+1))
    for observation in observations:
        index,kind,payload,node,result=observation
        term,command=entries[index]
        assert command["type"]==kind and command["payload"]==payload
        # A replayed request can be admitted under a different leader; the
        # key still belongs to the leader that returned this specific index.
        assert command["ordering_key"]["node_id"]==node
        if kind!="READ_SEATS" and result.get("original_applied_index") is not None:
            original=result["original_applied_index"]
            original_command=entries[original][1]
            assert original_command["type"]=="BOOK"
            assert original_command["payload"]["request_id"]==result["request_id"]
    return len(entries)


class SkewScenario(Scenario):
    def __init__(self,lab):
        super().__init__(lab)
        self.observations=[]
        self.expected_seats={}
        self.expected_results={}
        self.names=list(self.nodes)

    async def _batch(self,operation,values=None):
        async with httpx.AsyncClient(trust_env=False,timeout=3,follow_redirects=False) as client:
            operator=ClockOperator(self.nodes,client)
            async def one(n):
                try:
                    if operation=="set":
                        return await operator.set(n,*values[n])
                    if operation=="clear":
                        return await operator.clear(n)
                    if operation=="status":
                        return await operator.status(n)
                    if operation=="trace":
                        return await operator.trace(n)
                    raise ValueError("Unknown clock lab operation")
                except Exception as exc:
                    return exc
            results=await asyncio.gather(*(one(n) for n in self.names))
            errors={n:str(v) for n,v in zip(self.names,results) if isinstance(v,Exception)}
            if errors:
                emit(marker="clock_control_unverified",operation=operation,errors=errors)
                raise RuntimeError(f"Unverified clock nodes: {errors}")
            return dict(zip(self.names,results))

    def batch(self,operation,values=None):
        return asyncio.run(self._batch(operation,values))

    def wall_readback(self,offsets):
        # Co-hosted process/VM clock comparison; bracket real time on the
        # observer, allow a disclosed 1 s host/VM tolerance, not an NTP claim.
        before=time.time()
        statuses=self.batch("status")
        after=time.time()
        assert after>=before, "Observer wall time changed during bracket"
        for n,s in statuses.items():
            assert s["offset_ms"]==offsets[n]
            corrected=s["application_time_s"]-offsets[n]/1000
            assert before-1<=corrected<=after+1, (n,s,before,after)
        emit(marker="wall_readback",before_s=before,after_s=after,
             host_vm_tolerance_s=1,expected_offsets=offsets,statuses=statuses)
        return statuses

    def phase(self,label,offsets,target=None):
        self.batch("set",{n:(offsets[n],False) for n in self.names})
        start=self.batch("set",{n:(offsets[n],True) for n in self.names})
        identities={n:(s["instance_id"],s["capture_generation"]) for n,s in start.items()}
        self.wall_readback(offsets)
        # A bounded heartbeat observation window is separate from potentially
        # slow client work. The configured offset remains active for both.
        time.sleep(1.8)
        frozen=self.batch("set",{n:(offsets[n],False) for n in self.names})
        assert all((s["instance_id"],s["capture_generation"])==identities[n]
                   for n,s in frozen.items())
        traces=self.batch("trace")
        emit(marker="raw_causal_trace",phase=label,traces=traces)
        summary=analyze_traces(traces,offsets,target=target,generations=identities)
        emit(marker="causal_summary",phase=label,**summary)

    def operation(self,method,path,body=None):
        """Retry only via real observed leaders with the original booking ID."""
        deadline=time.monotonic()+25
        while time.monotonic()<deadline:
            for n in self.names:
                try:
                    if self.status(n)["role"]!="LEADER":
                        continue
                    code,result=self.call(n,method,path,body)
                except httpx.HTTPError:
                    continue
                if code in (503,504):
                    continue
                assert code in (200,201,409), (code,result)
                if method=="POST":
                    kind,payload="BOOK",body
                elif path.startswith("/events/"):
                    kind,payload="READ_SEATS",{"request_id":result["invocation_id"],
                                              "event_id":"event-1"}
                else:
                    kind,payload="READ_REQUEST",{"request_id":result["invocation_id"],
                                                 "target_request_id":path.split("/")[-1]}
                # Record actual result and exact returned applied index.
                return code,result,(result["applied_index"],kind,payload,n,result)
            time.sleep(.12)
        raise AssertionError(f"Authoritative operation deadline expired: {method} {path}")

    def accept_booking(self,rid,seat,response,expected=None):
        code,result,observation=response
        assert result["request_id"]==rid
        outcome=result["outcome"]
        assert (code,outcome) in ((201,"CONFIRMED"),(200,"CONFIRMED"),(409,"SEAT_ALREADY_BOOKED"))
        if expected is not None:
            assert outcome==expected
        original=result["original_applied_index"]
        previous=self.expected_results.setdefault(rid,(outcome,original))
        assert previous==(outcome,original)
        if outcome=="CONFIRMED":
            assert self.expected_seats.setdefault(seat,rid)==rid
        elif seat in self.expected_seats:
            assert self.expected_seats[seat]!=rid
        self.observations.append(observation)
        self.results.append((rid,outcome,original))
        return result

    def new_booking(self,rid,seat):
        response=self.operation("POST","/bookings",self.payload(rid,seat))
        return self.accept_booking(rid,seat,response,"CONFIRMED")

    def read_seats(self):
        code,result,observation=self.operation("GET","/events/event-1/seats")
        assert code==200 and result["outcome"]=="OK"
        unavailable={s["seat_id"] for s in result["seats"] if not s["available"]}
        assert unavailable==set(self.expected_seats)
        self.observations.append(observation)

    def lookup(self,rid):
        code,result,observation=self.operation("GET","/requests/"+rid)
        assert code==200
        assert (result["outcome"],result["original_applied_index"])==self.expected_results[rid]
        self.observations.append(observation)

    def checkpoint(self,names):
        leader,statuses=self.stable(names,min_index=len(self.last_prefix))
        durable=self.compare(names,leader["commit_index"],len(self.expected_seats))
        assert sorted(durable["bookings"])==sorted(
            ["event-1",seat,rid] for seat,rid in self.expected_seats.items())
        assert sorted(durable["results"])==sorted(
            [rid,outcome,idx] for rid,(outcome,idx) in self.expected_results.items())
        count=verify_ordering(durable["prefix"],self.nodes,self.observations)
        emit(marker="ordering_log_evidence",index=count,observations=self.observations,
             prefix=durable["prefix"],bookings=durable["bookings"],results=durable["results"])
        return leader,statuses

    def run(self):
        n=self.names
        try:
            leader,_=self.stable(n)
            identities=self.lab.identities(n)
            assert all(s["config"]==EMPTY for s in self.operator.status().values())
            initial=self.batch("trace")
            assert all(s["offset_ms"]==0 and not s["capture_enabled"] and not s["events"]
                       and s["capture_generation"]==0 for s in initial.values())
            target=next(x for x in n if x!=leader["node_id"])
            emit(marker="skew_lab_target",target=target)
            for label,delta,rid,seat in (("baseline",0,"normal","A01"),
                                        ("positive",10000,"positive","A02"),
                                        ("negative",-10000,"negative","A03")):
                offsets={x:delta if x==target else 0 for x in n}
                self.phase(label,offsets,target if delta else None)
                self.new_booking(rid,seat)
                self.read_seats()
                self.wall_readback(offsets)
                self.checkpoint(n)
                assert self.lab.identities(n)==identities
            # Independent client calls under negative skew; no direct protocol
            # manipulation and no changes to the request identity on retry.
            rids=["race-one","race-two"]
            with ThreadPoolExecutor(max_workers=2) as executor:
                jobs=[executor.submit(self.operation,"POST","/bookings",self.payload(rid,"A04"))
                      for rid in rids]
                races=[job.result() for job in jobs]
            assert sorted(r[1]["outcome"] for r in races)==["CONFIRMED","SEAT_ALREADY_BOOKED"]
            for rid,r in zip(rids,races):
                self.accept_booking(rid,"A04",r)
                self.lookup(rid)
            winner=self.expected_seats["A04"]
            replay=self.operation("POST","/bookings",self.payload(winner,"A04"))
            assert replay[0]==200 and replay[1]["replayed"] is True
            self.accept_booking(winner,"A04",replay,"CONFIRMED")
            self.read_seats()
            leader,_=self.checkpoint(n)
            # Existing fault verifier exercises actual directed traffic while
            # the skew is active; clearing peer policy cannot clear clock state.
            old=leader["node_id"]
            peer=next(x for x in n if x!=old)
            old_count=self.operator.request(old)["counters"].get(peer,{}).get("request",{}).get("delay",0)
            policy=self.operator.set(old,{"partition_groups":None,"rules":[
                {"peer_id":peer,"phase":"request","action":"delay","delay_ms":35}]})
            try:
                self.wait_counter(old,peer,"request","delay",old_count)
                self.read_seats()
                assert self.batch("status")[target]["offset_ms"]==-10000
                # Clock reset must not alter active peer policy or revision.
                self.batch("clear")
                active_policy=self.operator.request(old)
                assert active_policy["config"]==policy["config"]
                assert active_policy["revision"]==policy["revision"]
                emit(marker="combined_clock_peer_fault",source=old,peer=peer,
                     policy=active_policy,clock_reset_verified=True)
            finally:
                self.operator.clear(old)
            assert all(s["config"]==EMPTY for s in self.operator.status().values())
            self.wall_readback({x:0 for x in n})
            self.new_booking("after-clear","A05")
            leader,statuses=self.checkpoint(n)
            before_clock=statuses[target]["lamport"]
            old_instance=self.batch("status")[target]["instance_id"]
            self.lab.stop(target)
            active=[x for x in n if x!=target]
            self.stable(active)
            # operation scans all members and tolerates a stopped member.
            self.new_booking("while-down","A06")
            self.checkpoint(active)
            start=time.monotonic()
            self.lab.start(target)
            leader,statuses=self.checkpoint(n)
            self.lab.identities(n)
            restarted=self.batch("trace")[target]
            assert restarted["instance_id"]!=old_instance
            assert restarted["offset_ms"]==0 and not restarted["capture_enabled"]
            assert restarted["capture_generation"]==0 and not restarted["events"]
            assert statuses[target]["lamport"]>=before_clock
            emit(marker="skew_restart_catchup",target=target,duration_s=time.monotonic()-start,
                 previous_clock=before_clock,current_clock=statuses[target]["lamport"],
                 restarted=restarted)
            self.read_seats()
            self.lookup(winner)
            self.checkpoint(n)
        finally:
            try:
                self.batch("clear")
            finally:
                try:
                    self.operator.heal()
                finally:
                    self.client.close()


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode",choices=("three","five","both"),default="both")
    args=parser.parse_args(argv)
    subprocess.run(["git","diff","--quiet"],cwd=ROOT,check=True)
    assert not subprocess.check_output(["git","ls-files","--others","--exclude-standard"],cwd=ROOT).strip()
    for cmd in (["git","rev-parse","HEAD"],["git","write-tree"],["docker","version"],
                ["docker","compose","version"]):
        subprocess.run(cmd,cwd=ROOT,check=True,timeout=30)
    emit(marker="skew_environment",python=sys.version,platform=platform.platform())
    for size in ((3,5) if args.mode=="both" else (3 if args.mode=="three" else 5,)):
        for enabled in (False,True):
            lab=DockerLab(size,enabled)
            lab.name=lab.name.replace("ftb026","ftb027",1)
            lab.compose[3]=lab.name
            emit(marker="skew_docker_lab",size=size,enabled=enabled,project=lab.name,
                 heartbeat_ms=150,election_min_ms=750,election_max_ms=1500,rpc_timeout_ms=300)
            for url in lab.members.values():
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1",int(url.rsplit(":",1)[1])))
            try:
                lab.up()
                if enabled:
                    SkewScenario(lab).run()
                else:
                    scenario=Scenario(lab)
                    try:
                        scenario.stable(lab.members)
                        assert all(scenario.client.get(url+CLOCK_PATH).status_code==404
                                   and scenario.client.get(url+CLOCK_PATH+"/trace").status_code==404
                                   for url in lab.members.values())
                    finally:
                        scenario.client.close()
            finally:
                lab.close()
            emit(size=size,enabled=enabled,verification="PASSED")
    print("All requested FTB-027 Docker checks PASSED",flush=True)
    return 0


if __name__=="__main__":
    sys.exit(main())
