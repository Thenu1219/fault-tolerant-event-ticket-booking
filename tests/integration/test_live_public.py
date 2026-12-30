"""PA35–PA44: production HTTP routes, actual TCP and durable majority evidence."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
from urllib.parse import quote, unquote
from uuid import UUID, uuid4

import httpx

from test_live_node import ROOT
from test_live_proposals import BusinessCluster, verified_server_pid, windows_listening_pids

BASE = "/api/v1"
# Identity is attested outside HTTP; the child runs the actual production app.
LAUNCHER = """
import json, os, sys
from pathlib import Path
import uvicorn
from src.config import load_config
config = load_config()
identity = Path(os.environ["FTB_IDENTITY_PATH"])
temporary = identity.with_suffix(".tmp")
temporary.write_text(json.dumps({
    "pid": os.getpid(), "parent_pid": os.getppid(),
    "launch_token": os.environ["FTB_TEST_LAUNCH_TOKEN"],
    "node_id": config.node_id, "members": config.cluster_members,
}), encoding="utf-8")
temporary.replace(identity)
uvicorn.run("src.main:app", host="127.0.0.1", port=int(sys.argv[1]),
            workers=1, access_log=False)
"""


def payload(rid, seat="A01", event="event-1"):
    return {"request_id": rid, "client_id": "client", "event_id": event, "seat_id": seat}


class PublicCluster(BusinessCluster):
    def identity_path(self, name):
        return self.tmp / f"{name}-{self.launch_tokens[name]}.json"

    def _identity(self, name):
        return verified_server_pid(
            json.loads(self.identity_path(name).read_text(encoding="utf-8")),
            self.processes[name].pid, name, self.members,
            self.launch_tokens[name], windows=os.name == "nt",
        )

    def start(self, name):
        assert name not in self.processes
        port = int(self.members[name].rsplit(":", 1)[1])
        if name not in self.started:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                if os.name == "nt":
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                probe.bind(("127.0.0.1", port))
        self.launch_tokens[name] = uuid4().hex
        env = os.environ.copy()
        env.update(FTB_TEST_LAUNCH_TOKEN=self.launch_tokens[name],
                   FTB_IDENTITY_PATH=str(self.identity_path(name)),
                   NODE_ID=name, CLUSTER_MEMBERS=json.dumps(self.members),
                   DB_PATH=str(self.db_path(name)), HEARTBEAT_INTERVAL_MS="150",
                   ELECTION_TIMEOUT_MIN_MS="900", ELECTION_TIMEOUT_MAX_MS="1800",
                   RPC_TIMEOUT_MS="300", PYTHONUNBUFFERED="1")
        with self.logfile(name).open("ab") as output:
            self.processes[name] = subprocess.Popen(
                [sys.executable, "-c", LAUNCHER, str(port)],
                cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT,
            )
        self.started.add(name)

    def wait_converged(self, **kwargs):
        # Verify every process identity before accepting any HTTP status.
        deadline = time.monotonic() + 20
        for name, process in self.processes.items():
            port = int(self.members[name].rsplit(":", 1)[1])
            while True:
                assert process.poll() is None, f"{name} exited"
                if self.identity_path(name).exists():
                    pid = self._identity(name)
                    if os.name != "nt" or pid in windows_listening_pids(port):
                        break
                assert time.monotonic() < deadline, f"Identity/listener not ready: {name}"
                time.sleep(0.05)
        self.verify_identities()
        return super().wait_converged(**kwargs)

    def call(self, name, method, path, body=None):
        started = time.monotonic()
        with httpx.Client(trust_env=False, timeout=8, follow_redirects=False) as client:
            r = client.request(method, self.members[name] + BASE + path, json=body)
        assert r.headers["cache-control"] == "no-store"
        result = r.json()
        print(f"utc={time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())} node={name} {method} {path} status={r.status_code} "
              f"result={result.get('outcome', result.get('code'))} "
              f"request={result.get('request_id')} invocation={result.get('invocation_id')} "
              f"index={result.get('applied_index')} original={result.get('original_applied_index')} "
              f"replayed={result.get('replayed')} latency={time.monotonic()-started:.3f}s", flush=True)
        if "applied_index" in result:
            if method == "POST":
                command = {"type": "BOOK", "payload": body}
            elif path.startswith("/events/"):
                command = {"type": "READ_SEATS", "payload": {
                    "request_id": result["invocation_id"],
                    "event_id": unquote(path[len("/events/"):-len("/seats")]),
                }}
            else:
                command = {"type": "READ_REQUEST", "payload": {
                    "request_id": result["invocation_id"],
                    "target_request_id": unquote(path[len("/requests/"):]),
                }}
            # Read the leader's actual durable term at this returned index;
            # the public API deliberately does not expose log_term.
            with closing(sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
                term, = db.execute("SELECT term FROM raft_log WHERE log_index=?", (result["applied_index"],)).fetchone()
                assert db.execute("SELECT last_applied FROM state_metadata").fetchone()[0] >= result["applied_index"]
            self.observed.append((command, {
                "log_index": result["applied_index"], "log_term": term,
                "request_id": command["payload"]["request_id"], "outcome_code": result["outcome"],
                "original_applied_index": result.get("original_applied_index"),
            }))
        return r.status_code, result

    def book(self, name, body, expected, code):
        status, result = self.call(name, "POST", "/bookings", body)
        assert status in expected and result["outcome"] == code, (status, result)
        assert result["request_id"] == body["request_id"]
        return result

    def seats(self, name, event="event-1", status=200):
        actual, result = self.call(name, "GET", "/events/" + quote(event, safe="") + "/seats")
        assert actual == status
        assert result["event_id"] == event
        assert UUID(result["invocation_id"]).version == 4
        return result

    def lookup(self, name, rid, outcome, status=200):
        actual, result = self.call(name, "GET", "/requests/" + quote(rid, safe=""))
        assert actual == status and result["outcome"] == outcome
        assert result["request_id"] == rid
        assert UUID(result["invocation_id"]).version == 4
        return result

    def isolate_check(self, name, unknown):
        before = self.snapshot(name)
        assert len(self.processes) < len(self.members) // 2 + 1
        assert self.call(name, "GET", "/events")[0] == 200
        for method, path, body in [
            ("POST", "/bookings", unknown),
            ("GET", "/events/event-1/seats", None),
            ("GET", "/requests/" + quote(unknown["request_id"], safe=""), None),
        ]:
            status, result = self.call(name, method, path, body)
            assert (status, result["code"]) in {
                (504, "OUTCOME_UNKNOWN"), (503, "NOT_LEADER"),
                (503, "NODE_UNAVAILABLE"), (503, "QUEUE_FULL"),
            } and result["retryable"] is True
            assert "applied_index" not in result
        after = self.snapshot(name)
        assert (after.commit_index, after.last_applied) == (before.commit_index, before.last_applied)
        with closing(sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
            assert db.execute("SELECT COUNT(*) FROM request_results WHERE request_id=?",
                              (unknown["request_id"],)).fetchone() == (0,)

    def start_all(self):
        for name in self.members:
            self.start(name)
        return self.wait_converged()

    def stop_proven(self, name):
        self.stop(name)
        self.prove_stopped(name)


def test_pa35_pa43_three_node_public_tcp(tmp_path):
    c = PublicCluster(tmp_path, 3)
    try:
        leader, statuses = c.start_all()
        name = leader.node_id
        follower = next(n for n in c.members if n != name)
        assert c.call(follower, "GET", "/events")[0] == 200
        # A follower never generates definitive mutable results.
        before = c.snapshot(follower)
        for method, path, body in [
            ("POST", "/bookings", payload("follower")),
            ("GET", "/events/event-1/seats", None),
            ("GET", "/requests/absent", None),
        ]:
            status, result = c.call(follower, method, path, body)
            assert status == 503 and result["code"] == "NOT_LEADER"
        assert c.snapshot(follower) == before

        # Distinct contenders and simultaneous identical retry.
        jobs = [payload("race-a"), payload("race-b"), payload("race-a")]
        with ThreadPoolExecutor(max_workers=3) as pool:
            replies = list(pool.map(lambda body: c.call(name, "POST", "/bookings", body), jobs))
        a, b, retry = [body for _, body in replies]
        assert {a["outcome"], b["outcome"]} == {"CONFIRMED", "SEAT_ALREADY_BOOKED"}
        first, second = sorted((a, retry), key=lambda body: body["applied_index"])
        assert second["replayed"] and not first["replayed"]
        assert second["original_applied_index"] == first["applied_index"]
        assert sum(status == 201 for status, _ in replies) == 1
        winner = a if a["outcome"] == "CONFIRMED" else b
        loser = b if winner is a else a
        # Independent identical race on a new seat guarantees confirmed replay.
        same = payload("same", "A02")
        with ThreadPoolExecutor(max_workers=2) as pool:
            same_replies = list(pool.map(lambda body: c.call(name, "POST", "/bookings", body), [same, same]))
        assert sorted(status for status, _ in same_replies) == [200, 201]
        assert c.book(name, {**same, "seat_id": "A03"}, {409}, "ID_REUSE")["replayed"] is False
        stored = c.lookup(name, "same", "CONFIRMED")
        assert stored["original_applied_index"] == min(body["applied_index"] for _, body in same_replies)
        assert c.lookup(name, loser["request_id"], "SEAT_ALREADY_BOOKED")["original_applied_index"] == loser["original_applied_index"]
        for event, seat, code in [("missing", "A03", "EVENT_NOT_FOUND"), ("event-1", "missing", "SEAT_NOT_FOUND")]:
            missing = payload(code, seat, event)
            first = c.book(name, missing, {404}, code)
            replay = c.book(name, missing, {404}, code)
            assert replay["replayed"] and replay["original_applied_index"] == first["applied_index"]

        rid = " new/雪 "
        absent = c.lookup(name, rid, "REQUEST_NOT_FOUND", 404)
        assert absent["original_applied_index"] is None
        booked = c.book(name, payload(rid, "A03"), {201}, "CONFIRMED")
        found = c.lookup(name, rid, "CONFIRMED")
        assert absent["applied_index"] < booked["applied_index"] < found["applied_index"]
        assert absent["invocation_id"] != found["invocation_id"]
        read1, read2 = c.seats(name), c.seats(name)
        assert read1["invocation_id"] != read2["invocation_id"]
        assert read1["applied_index"] < read2["applied_index"]
        assert [s["available"] for s in read2["seats"] if s["seat_id"] in ("A01", "A02", "A03")] == [False] * 3
        assert c.seats(name, "missing /雪", 404)["seats"] == []
        leader, statuses = c.wait_converged(min_commit=read2["applied_index"])
        prefix = c.evidence(statuses, expected_bookings=3)

        start = time.monotonic()
        c.stop_proven(name)
        new, _ = c.wait_converged(min_term=leader.term + 1, min_commit=len(prefix) + 1)
        assert new.node_id != name
        print(f"failover stable={time.monotonic()-start:.3f}s", flush=True)
        assert c.lookup(new.node_id, winner["request_id"], "CONFIRMED")["original_applied_index"] == winner["original_applied_index"]
        c.book(new.node_id, payload(winner["request_id"]), {200}, "CONFIRMED")
        after = c.book(new.node_id, payload("after", "A04"), {201}, "CONFIRMED")
        _, statuses = c.wait_converged(min_commit=after["applied_index"])
        prefix = c.evidence(statuses, prefix, expected_bookings=4)
        start = time.monotonic()
        c.start(name)
        leader, statuses = c.wait_converged(min_commit=len(prefix))
        prefix = c.evidence(statuses, prefix, expected_bookings=4)
        print(f"restart catchup stable={time.monotonic()-start:.3f}s", flush=True)

        isolated = leader.node_id
        stopped = [n for n in c.members if n != isolated]
        for n in stopped:
            c.stop_proven(n)
        unknown = payload("unknown", "A05")
        c.isolate_check(isolated, unknown)
        c.start(stopped[0])
        leader, _ = c.wait_converged(min_commit=len(prefix))
        result = c.book(leader.node_id, unknown, {200, 201}, "CONFIRMED")
        c.lookup(leader.node_id, "unknown", "CONFIRMED")
        c.start(stopped[1])
        _, statuses = c.wait_converged(min_commit=result["applied_index"])
        c.evidence(statuses, prefix, expected_bookings=5)
    except BaseException as exc:
        exc.add_note(c.diagnostic())
        raise
    finally:
        c.close()


def test_pa44_five_node_public_tcp(tmp_path):
    c = PublicCluster(tmp_path, 5)
    try:
        leader, statuses = c.start_all()
        prefix = c.evidence(statuses, expected_bookings=0)
        name = leader.node_id
        followers = [n for n in c.members if n != name]
        for n in followers[:2]:
            c.stop_proven(n)
        assert len(c.processes) == 3
        leader, _ = c.wait_converged(min_commit=len(prefix))
        result = c.book(leader.node_id, payload("three"), {201}, "CONFIRMED")
        read = c.seats(leader.node_id)
        assert read["applied_index"] > result["applied_index"]
        leader, statuses = c.wait_converged(min_commit=read["applied_index"])
        prefix = c.evidence(statuses, prefix, expected_bookings=1)
        c.stop_proven(next(n for n in c.processes if n != leader.node_id))
        assert len(c.processes) == 2
        unknown = payload("two", "A02")
        c.isolate_check(leader.node_id, unknown)
        for n in c.members:
            if n not in c.processes:
                c.start(n)
        leader, _ = c.wait_converged(min_commit=len(prefix))
        result = c.book(leader.node_id, unknown, {200, 201}, "CONFIRMED")
        c.lookup(leader.node_id, "two", "CONFIRMED")
        _, statuses = c.wait_converged(min_commit=result["applied_index"])
        c.evidence(statuses, prefix, expected_bookings=2)
    except BaseException as exc:
        exc.add_note(c.diagnostic())
        raise
    finally:
        c.close()
