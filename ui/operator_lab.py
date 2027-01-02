"""Local-only experiment runner. No web route invokes this file."""
import argparse
import asyncio
from contextlib import redirect_stdout, redirect_stderr
from dataclasses import asdict
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time
import traceback
from uuid import uuid4

from gateway import BookingClient, ROOT, deployment
from identity import identity, project
from scripts.verify_live_faults import DockerLab
from scripts.verify_live_skew import SkewScenario, analyze_traces
from scripts.verify_live_workload import compare_snapshots, docker_snapshot_code

RUNS = ROOT / "runs"


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def publish():
    report[action] = dict(state=state, file=log.name, observations=notes,
                          utc=datetime.now(timezone.utc).isoformat())
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(report, indent=2))
    temp.replace(path)


def note(text):
    print(text, flush=True)
    notes.append(text)
    publish()


def payload(seat):
    return dict(request_id=str(uuid4()), client_id=str(uuid4()), event_id="event-1",seat_id=seat)


async def race():
    async with BookingClient(lab.members) as client:
        async def available():
            response = await client.seats("event-1")
            require(response.category == "DEFINITIVE" and response.outcome == "OK", "Seat read failed")
            return {s["seat_id"] for s in response.response["seats"] if s["available"]}

        before = await available()
        seat = sorted(before)[0]
        results = await asyncio.gather(client.book(payload(seat)),client.book(payload(seat)))
        for r in results:
            print(json.dumps(asdict(r)))
            note(f"{seat} · {r.request_id} · {r.outcome or r.category} · index {(r.response or {}).get('applied_index')} · {r.elapsed_ms:.1f} ms")
        require(sorted(r.outcome or r.category for r in results)==["CONFIRMED","SEAT_ALREADY_BOOKED"],"Unexpected outcomes")
        after = await available()
        require(after == before-{seat}, "Unexpected seat change")
        winner = next(r for r in results if r.outcome=="CONFIRMED")
        replay = await client.book(winner.payload)
        print(json.dumps(asdict(replay)))
        require(replay.outcome=="CONFIRMED" and replay.response["replayed"] and
                replay.response["original_applied_index"]==winner.response["applied_index"]
                and replay.response["booking_id"]==winner.response["booking_id"]
                and await available()==after,"Replay unverified")
        note(f"Replay true · booking {replay.response['booking_id']} · original index {replay.response['original_applied_index']} · available {len(before)} → {len(after)} → {len(after)}")


def skew():
    target = next(n for n in names if n != leader["node_id"])
    offsets = {n:10000 if n==target else 0 for n in names}
    try:
        case.phase("positive",offsets,target)
        traces = case.batch("trace")
        summary = analyze_traces(traces,offsets,target=target)
        note(f"{target} · +10000 ms application clock · {summary['matched_edges']} matched edges · {summary['complete_chains']} complete chains · {summary['wall_inversions']} wall inversions · {summary['logical_violations']} logical violations")
        note(str({n:case.status(n)["lamport"] for n in names}))
    finally:
        case.batch("clear")
        reset = case.batch("status")
        print(json.dumps(reset))
        require(all(s["offset_ms"]==0 and not s["capture_enabled"] for s in reset.values()),"Reset incomplete")
        note("All offsets zero · capture disabled")


def partition():
    minority = [leader["node_id"]] + [n for n in names if n!=leader["node_id"]][:size//2-1]
    majority = [n for n in names if n not in minority]
    code, seats = case.call(leader["node_id"],"GET","/events/event-1/seats")
    seat = next(s["seat_id"] for s in seats["seats"] if s["available"])
    case.stable(names)
    try:
        case.operator.partition([majority,minority])
        note(f"Full policy readback · minority {minority} · majority {majority}")
        new,_ = case.stable(majority,min_term=leader["term"]+1)
        for n in names:
            s = case.status(n)
            note(f"{n} reachable · {s['role']} · term {s['term']}")
        for n in minority:
            before = lab.durable(n)
            ref = str(uuid4())
            code, body = case.book(n,ref,seat)
            note(f"Direct {n} · {ref} · HTTP {code} {body.get('code')}")
            require((code,body.get("code")) in {(503,"NOT_LEADER"),(503,"QUEUE_FULL"),(504,"OUTCOME_UNKNOWN")}
                    and "applied_index" not in body and lab.durable(n)==before,"Minority evidence inconclusive")
        result = case.confirmed(new["node_id"],str(uuid4()),seat)
        note(f"Majority {new['node_id']} · {result['request_id']} · CONFIRMED {seat} · index {result['applied_index']}")
    finally:
        case.operator.heal()
        note("All nodes read back empty policies")
    stable,_ = case.stable(names,min_index=result["applied_index"])
    snapshots = [json.loads(lab.command("exec","-T",n,"python","-c",docker_snapshot_code())) for n in names]
    print(json.dumps(snapshots))
    compare_snapshots(snapshots,stable["commit_index"])
    note(f"Committed prefix and business state matched through {stable['commit_index']}")


def run():
    global case, leader, names
    if action=="crash":
        from crash_trial import trial
        trial(size,note)
        return
    case = SkewScenario(lab)
    names = list(lab.members)
    try:
        if action != "restore":
            leader,_ = case.stable(names)
        if action=="race":
            asyncio.run(race())
        elif action=="skew":
            skew()
        elif action=="partition":
            partition()
        elif action=="restore":
            case.operator.heal()
            case.batch("clear")
            require(all(s["offset_ms"]==0 and not s["capture_enabled"] for s in case.batch("status").values()),"Bad reset")
            note("Empty policies, zero offsets and capture disabled")
    finally:
        case.client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--lab",required=True,action="store_true")
    parser.add_argument("size",type=int,choices=(3,5))
    parser.add_argument("action",choices=("race","partition","skew","crash","restore"))
    args = parser.parse_args()
    size,action = args.size,args.action
    RUNS.mkdir(exist_ok=True)
    lock = RUNS / "operator.lock"
    with lock.open("x") as f:
        f.write(str(os.getpid()))
    try:
        scope = identity(size,True)
        lab = DockerLab(size,True)
        lab.name = project(size,True)
        lab.compose[3] = lab.name
        lab.compose.extend(["-f",str(ROOT/f"lab{size}.yml")])
        lab.members = deployment(size,True)
        path = RUNS / (scope+".json")
        report = json.loads(path.read_text()) if path.exists() else {}
        log = RUNS / f"{size}-{action}-{uuid4().hex[:10]}.log"
        notes = []
        state = "Running"
        print(log,flush=True)
        with log.open("x",encoding="utf-8") as stream, redirect_stdout(stream), redirect_stderr(stream):
            publish()
            try:
                run()
                state = "Verified"
            except BaseException as exc:
                traceback.print_exc()
                state = "Incomplete" if action in ("skew","crash") else "Failed"
                notes.append(str(exc)[:300])
                raise
            finally:
                publish()
    finally:
        lock.unlink()
