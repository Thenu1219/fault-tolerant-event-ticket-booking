"""CL23–CL27: real TCP, actual CLI processes, durable safety and recovery."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
import sqlite3
import subprocess
import sys
import time

import httpx

from client import BookingClient
from test_live_node import ROOT
from test_live_public import PublicCluster, payload


def observe(record):
    # Actual structured data; no inferred term or clock fields.
    print(json.dumps(record, ensure_ascii=True), flush=True)


def successful(result, outcome, status=None):
    assert result.category == "DEFINITIVE" and result.outcome == outcome, result
    if status is not None:
        assert result.status == status, result
    return result.response


def record_applied(c, result):
    """Correlate the client's result to the actual durable command and term."""
    assert result.category == "DEFINITIVE"
    body = result.response
    if result.operation == "events":
        return
    index = body["applied_index"]
    with closing(sqlite3.connect(c.db_path(result.contacted_node).as_uri()+"?mode=ro",uri=True)) as db:
        term, raw = db.execute("SELECT term,command_json FROM raft_log WHERE log_index=?", (index,)).fetchone()
        assert db.execute("SELECT last_applied FROM state_metadata").fetchone()[0] >= index
    stored = json.loads(raw)
    if result.operation == "book":
        command = {"type":"BOOK","payload":result.payload}
    elif result.operation == "seats":
        command = {"type":"READ_SEATS","payload":{"request_id":body["invocation_id"],"event_id":result.event_id}}
    else:
        command = {"type":"READ_REQUEST","payload":{"request_id":body["invocation_id"],
                                                   "target_request_id":result.request_id}}
    assert stored["type"] == command["type"] and stored["payload"] == command["payload"]
    c.observed.append((command, {"log_index":index,"log_term":term,
        "request_id":command["payload"]["request_id"],"outcome_code":body["outcome"],
        "original_applied_index":body.get("original_applied_index")}))


def row(c, node, rid):
    with closing(sqlite3.connect(c.db_path(node).as_uri()+"?mode=ro",uri=True)) as db:
        return db.execute("SELECT outcome_code,applied_index FROM request_results WHERE request_id=?",(rid,)).fetchone()


class LoseCommittedReply(httpx.AsyncBaseTransport):
    """Actually receive the first valid 201 over TCP, then obscure it from the client."""

    def __init__(self, cluster, booking):
        self.inner = httpx.AsyncHTTPTransport(retries=0,trust_env=False)
        self.cluster, self.booking = cluster, booking
        self.lost = None

    async def handle_async_request(self, request):
        response = await self.inner.handle_async_request(request)
        if self.lost is None and request.method == "POST" and response.status_code == 201:
            try:
                await response.aread()
                body = response.json()
                assert body["request_id"] == self.booking["request_id"] and body["outcome"] == "CONFIRMED"
                assert body["applied_index"] == body["original_applied_index"] and body["replayed"] is False
                node = next(n for n,url in self.cluster.members.items() if url == str(request.url).split("/api/v1/")[0])
                assert row(self.cluster,node,body["request_id"]) == ("CONFIRMED",body["applied_index"])
                self.lost = body
                print("Actual committed reply obscured:",json.dumps(body),flush=True)
            finally:
                await response.aclose()
            raise httpx.ReadError("Test-only lost committed reply",request=request)
        return response

    async def aclose(self):
        await self.inner.aclose()


def cli_book(c, start_node, booking):
    args = [sys.executable,"-u","-m","client","--start-node",start_node,"book"]
    for key,value in booking.items():
        args.extend(["--"+key.replace("_","-"),value])
    env = {**os.environ,"FTB_CLIENT_NODES":json.dumps(c.members)}
    started = time.monotonic()
    reply = subprocess.run(args,cwd=ROOT,env=env,capture_output=True,text=True,
                           encoding="utf-8",timeout=25)
    completed = time.monotonic()
    print(reply.stdout,flush=True)
    assert reply.returncode in (0,1), (reply.returncode,reply.stdout,reply.stderr)
    records = [json.loads(line) for line in reply.stdout.splitlines()]
    assert records[0]["payload"] == booking and records[-1]["payload"] == booking
    assert records[-1]["category"] == "DEFINITIVE"
    assert reply.returncode == (0 if records[-1]["outcome"] == "CONFIRMED" else 1)
    assert all(r["operation_id"] == records[0]["operation_id"] for r in records)
    assert records[1]["contacted_node"] == start_node
    return records[-1],started,completed


def test_cl23_cl24_cl25_cl27_three_node_client(tmp_path):
    c = PublicCluster(tmp_path,3)
    try:
        leader,statuses = c.start_all()
        old = leader.node_id
        follower = next(n for n in c.members if n != old)
        baseline = c.evidence(statuses,expected_bookings=0)
        booking = payload("client-first")
        async def healthy():
            records = []
            def observer(r):
                records.append(r)
                observe(r)
            async with BookingClient(c.members,observer=observer) as client:
                catalog = await client.events(start_node=follower)
                first = await client.book(booking,start_node=follower)
                again = await client.book(booking,start_node=follower)
                seats = await client.seats("event-1",start_node=follower)
                lookup = await client.lookup(booking["request_id"],start_node=follower)
                unusual = await client.lookup(" .. /雪?#% ",start_node=follower)
                dot = await client.lookup("..",start_node=follower)
            assert catalog.category == "DEFINITIVE" and catalog.status == 200
            original = successful(first,"CONFIRMED",201)
            assert successful(again,"CONFIRMED",200)["original_applied_index"] == original["applied_index"]
            assert successful(lookup,"CONFIRMED",200)["original_applied_index"] == original["applied_index"]
            assert {"seat_id":"A01","available":False} in successful(seats,"OK",200)["seats"]
            successful(unusual,"REQUEST_NOT_FOUND",404)
            successful(dot,"REQUEST_NOT_FOUND",404)
            attempts = [r for r in records if r["operation_id"] == first.operation_id and r["record_type"] == "attempt"]
            assert attempts[0]["contacted_node"] == follower and attempts[0]["code"] == "NOT_LEADER"
            assert first.contacted_node == old and len(attempts) >= 2
            for r in (first,again,seats,lookup,unusual,dot):
                record_applied(c,r)
        asyncio.run(healthy())
        # Independent real CLI processes, launched concurrently.
        contenders = [{**payload("race-a","A02"),"client_id":"a"},
                      {**payload("race-b","A02"),"client_id":"b"}]
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(cli_book,c,follower,b) for b in contenders]
            a,b = [f.result() for f in futures]
        assert max(a[1],b[1]) < min(a[2],b[2]), "CLI process intervals must overlap"
        assert {a[0]["outcome"],b[0]["outcome"]} == {"CONFIRMED","SEAT_ALREADY_BOOKED"}
        lost_payload = payload("lost-response","A03")
        wrapper = LoseCommittedReply(c,lost_payload)
        async def lost():
            async with BookingClient(c.members,transport=wrapper,observer=observe) as client:
                return await client.book(lost_payload,start_node=old)
        retry = asyncio.run(lost())
        assert wrapper.lost is not None
        replay = successful(retry,"CONFIRMED",200)
        assert replay["original_applied_index"] == wrapper.lost["applied_index"]
        assert retry.attempt_count >= 2
        record_applied(c,retry)
        leader,statuses = c.wait_converged(min_commit=replay["applied_index"])
        prefix = c.evidence(statuses,baseline,expected_bookings=3)
        assert row(c,leader.node_id,"lost-response") == ("CONFIRMED",replay["original_applied_index"])
        for final,_,_ in (a,b):
            assert row(c,leader.node_id,final["request_id"]) == (final["outcome"],final["response"]["original_applied_index"])
        # Controlled stop immediately before submissions; no assumed crash interleaving.
        old = leader.node_id
        started = time.monotonic()
        c.stop_proven(old)
        after_payload = payload("after-failover","A04")
        async def failover():
            async with BookingClient(c.members,observer=observe) as client:
                return await asyncio.gather(client.book(after_payload,start_node=old),
                                            client.lookup("client-first",start_node=old))
        write,read = asyncio.run(failover())
        assert write.category in ("DEFINITIVE","OUTCOME_UNKNOWN")
        assert read.category in ("DEFINITIVE","UNAVAILABLE")
        print(f"Elapsed stop + client operations: {time.monotonic()-started:.3f}s",flush=True)
        new,_ = c.wait_converged(min_term=leader.term+1,min_commit=len(prefix)+1)
        assert new.node_id != old
        async def settle():
            async with BookingClient(c.members,observer=observe) as client:
                return await client.book(after_payload,start_node=old), await client.lookup("client-first",start_node=old)
        final,found = asyncio.run(settle())
        successful(final,"CONFIRMED")
        successful(found,"CONFIRMED",200)
        if write.category == "DEFINITIVE":
            assert write.outcome == "CONFIRMED"
            assert final.response["original_applied_index"] == write.response["original_applied_index"]
            record_applied(c,write)
        if read.category == "DEFINITIVE":
            successful(read,"CONFIRMED",200)
            record_applied(c,read)
        record_applied(c,final)
        record_applied(c,found)
        _,statuses = c.wait_converged(min_commit=found.response["applied_index"])
        prefix = c.evidence(statuses,prefix,expected_bookings=4)
        c.start(old)
        _,statuses = c.wait_converged(min_commit=len(prefix))
        c.evidence(statuses,prefix,expected_bookings=4)
    except BaseException as exc:
        exc.add_note(c.diagnostic())
        raise
    finally:
        c.close()


def test_cl26_five_node_majority_minority_heal(tmp_path):
    c = PublicCluster(tmp_path,5)
    try:
        leader,statuses = c.start_all()
        prefix = c.evidence(statuses,expected_bookings=0)
        stopped = [n for n in c.members if n != leader.node_id][:2]
        for n in stopped:
            c.stop_proven(n)
        assert len(c.processes) == 3
        leader,_ = c.wait_converged(min_commit=len(prefix))
        async def majority():
            async with BookingClient(c.members,observer=observe) as client:
                return await client.book(payload("majority"),start_node=stopped[0])
        made = asyncio.run(majority())
        successful(made,"CONFIRMED",201)
        record_applied(c,made)
        leader,statuses = c.wait_converged(min_commit=made.response["applied_index"])
        prefix = c.evidence(statuses,prefix,expected_bookings=1)
        c.stop_proven(next(n for n in c.processes if n != leader.node_id))
        assert len(c.processes) == 2
        before = {n:c.snapshot(n) for n in c.processes}
        uncertain = payload("minority","A02")
        async def minority():
            async with BookingClient(c.members,observer=observe) as client:
                catalog = await client.events(start_node=leader.node_id)
                assert catalog.category == "DEFINITIVE"
                return await asyncio.gather(
                    client.book(uncertain,start_node=leader.node_id),
                    client.seats("event-1",start_node=leader.node_id),
                    client.lookup("majority",start_node=leader.node_id))
        results = asyncio.run(minority())
        assert [r.category for r in results] == ["OUTCOME_UNKNOWN","UNAVAILABLE","UNAVAILABLE"]
        assert all(r.response is None and 9000 <= r.elapsed_ms < 15000 for r in results)
        assert results[0].payload == uncertain
        for n,snap in before.items():
            after = c.snapshot(n)
            assert (after.commit_index,after.last_applied) == (snap.commit_index,snap.last_applied)
            assert row(c,n,"minority") is None
        for n in c.members:
            if n not in c.processes:
                c.start(n)
        c.wait_converged(min_commit=len(prefix))
        async def healed():
            async with BookingClient(c.members,observer=observe) as client:
                return await client.book(uncertain),await client.lookup("minority")
        final,found = asyncio.run(healed())
        successful(final,"CONFIRMED")
        successful(found,"CONFIRMED",200)
        assert final.response["original_applied_index"] == found.response["original_applied_index"]
        record_applied(c,final)
        record_applied(c,found)
        _,statuses = c.wait_converged(min_commit=found.response["applied_index"])
        c.evidence(statuses,prefix,expected_bookings=2)
    except BaseException as exc:
        exc.add_note(c.diagnostic())
        raise
    finally:
        c.close()
