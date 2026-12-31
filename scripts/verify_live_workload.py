"""Independent history and metric oracle for the isolated FTB-028 workload.

This module does not decide bookings or perform recovery. The runtime runner
must supply actual client observations and consistent read-only DB snapshots.
"""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import hashlib
from importlib.metadata import version
import inspect
import json
import os
from pathlib import Path
import socket
import subprocess
import math
from statistics import median
import sys
import threading
import time
from uuid import UUID, uuid4


EVENT = "event-1"
SEATS = tuple(sorted(f"A{i:02d}" for i in range(1, 101)))
CONFIRMED = "CONFIRMED"
CONFLICT = "SEAT_ALREADY_BOOKED"


class VerificationError(AssertionError):
    """An observed history violates an experiment invariant."""


def require(condition, message):
    if not condition:
        raise VerificationError(message)


def integer(value, minimum=0):
    return type(value) is int and value >= minimum


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False)


def same(left, right):
    # JSON equality, unlike Python equality, distinguishes true from 1.
    return canonical(left) == canonical(right)


def decode(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, "duplicate JSON key")
            result[key] = value
        return result

    def bad_constant(value):
        raise VerificationError(f"invalid JSON constant {value}")

    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=bad_constant)
    except (TypeError, ValueError) as exc:
        raise VerificationError("malformed persisted JSON") from exc


@dataclass(frozen=True)
class BookingPlan:
    request_id: str
    client_id: str
    seat_id: str
    worker: str
    phase: str
    event_id: str = EVENT

    def payload(self):
        return {"request_id": self.request_id, "client_id": self.client_id,
                "event_id": self.event_id, "seat_id": self.seat_id}


def make_plan(run_id):
    """Exactly 40 primary writes, one marker, one fresh probe; no extra seats."""
    require(type(run_id) is str and bool(run_id) and len(run_id) <= 64
            and all(c.isascii() and (c.isalnum() or c in "-_") for c in run_id),
            "invalid run ID")

    def booking(worker, phase, serial, seat):
        return BookingPlan(f"{run_id}-{serial}", f"{run_id}-{worker}",
                           f"A{seat:02d}", worker, phase)

    primary = tuple(booking(f"writer-{w}", "primary", f"p{w}-{wave}",
                            (w + 2 if w < 8 else 10) if wave == 0
                            else 11 + (wave - 1) * 10 + w)
                    for wave in range(4) for w in range(10))
    return (booking("marker", "marker", "marker", 1), *primary,
            booking("probe", "probe", "probe", 41))


def validate_plan(plan):
    require(len(plan) == 42 and all(isinstance(p, BookingPlan) for p in plan),
            "expected marker, forty primary IDs and probe")
    first = plan[0]
    require(first.request_id.endswith("-marker"), "invalid marker ID")
    require(tuple(plan) == make_plan(first.request_id[:-7]),
            "plan differs from approved deterministic workload")
    return {p.request_id: p for p in plan}


@dataclass(frozen=True)
class Observation:
    """One logical client operation, not one transport attempt.

    target is the immutable booking ID, lookup ID, or event ID.
    start_ns/end_ns are from a single observer monotonic clock.
    For definitive operations, body and node are the returned wire response
    and contacted node, not a reconstruction from the durable state.
    """
    operation_id: str
    kind: str
    target: str
    phase: str
    start_ns: int
    end_ns: int
    category: str
    status: int | None
    node: str | None
    body: dict | None
    attempt_count: int
    payload: dict | None = None


def fingerprint(payload):
    business = {k: payload[k] for k in ("client_id", "event_id", "seat_id")}
    return hashlib.sha256(canonical(business).encode("utf-8")).hexdigest()


def result_body(request_id, outcome):
    result = {"request_id": request_id, "outcome": outcome}
    if outcome == CONFIRMED:
        result["booking_id"] = request_id
    return result


def snapshot(db):
    """All oracle fields from one read transaction; no writes or schema changes."""
    from src.replication.recovery import state_digest

    require(not db.in_transaction, "snapshot needs an independent transaction")
    db.execute("BEGIN")
    try:
        commit, applied = db.execute(
            "SELECT commit_index,last_applied FROM raft_metadata "
            "JOIN state_metadata USING(singleton)"
        ).fetchone()
        return {
            "commit": commit, "applied": applied, "digest": state_digest(db),
            "prefix": [list(r) for r in db.execute(
                "SELECT log_index,term,command_json FROM raft_log "
                "WHERE log_index<=? ORDER BY log_index", (applied,))],
            "bookings": [list(r) for r in db.execute(
                "SELECT booking_id,event_id,seat_id,client_id,request_id "
                "FROM bookings ORDER BY booking_id")],
            "results": [list(r) for r in db.execute(
                "SELECT request_id,payload_fingerprint,outcome_code,result_json,applied_index "
                "FROM request_results ORDER BY request_id")],
            "events": [list(r) for r in db.execute(
                "SELECT event_id,name FROM events ORDER BY event_id")],
            "seats": [list(r) for r in db.execute(
                "SELECT event_id,seat_id FROM seats ORDER BY event_id,seat_id")],
        }
    finally:
        db.rollback()


def _prefix(snap):
    require(integer(snap["applied"]) and integer(snap["commit"])
            and snap["commit"] == snap["applied"], "commit/applied watermark mismatch")
    require(len(snap["prefix"]) == snap["applied"], "incomplete committed prefix")
    previous_term = 0
    for index, row in enumerate(snap["prefix"], 1):
        require(len(row) == 3 and integer(row[0], 1) and row[0] == index
                and integer(row[1], 1) and row[1] >= previous_term
                and isinstance(row[2], str), "invalid log index/term")
        previous_term = row[1]
    return snap["prefix"]


def compare_snapshots(snapshots, watermark, prior_prefix=()):
    """Compare already-quiescent snapshots; runner retries observation, not safety failures."""
    require(bool(snapshots) and integer(watermark), "invalid comparison input")
    first = snapshots[0]
    prefix = _prefix(first)
    require(first["applied"] >= watermark >= len(prior_prefix), "watermark regressed")
    require(same(prefix[:len(prior_prefix)], list(prior_prefix)), "prior prefix changed")
    require(all(same(decode(row[2]), {"type": "NOOP", "payload": {}, "ordering_key": None})
                for row in prefix[watermark:]), "unexpected non-NOOP advancement")
    for other in snapshots[1:]:
        _prefix(other)
        require(other["applied"] == first["applied"], "different replica watermarks")
        for key in ("prefix", "digest", "bookings", "results", "events", "seats"):
            require(same(other[key], first[key]), f"replica {key} diverged")
    return first


def _valid_uuid(value):
    try:
        u = UUID(value)
        return u.version == 4 and str(u) == value
    except (TypeError, ValueError, AttributeError):
        return False


def _replay_prefix(plan_by_id, snap, members):
    """Derive expected effects from commands, never from response or DB results."""
    require(same(snap["events"], [[EVENT, "Demo Event"]]), "seed event changed")
    require(same(snap["seats"], [[EVENT, seat] for seat in SEATS]), "seed seats changed")
    owners, results, expected, term_leaders, ordered, invocations = {}, {}, {}, {}, {}, set()
    for index, term, raw in _prefix(snap):
        cmd = decode(raw)
        require(type(cmd) is dict and set(cmd) == {"type", "payload", "ordering_key"},
                "invalid command shape")
        kind, payload, key = cmd["type"], cmd["payload"], cmd["ordering_key"]
        if kind == "NOOP":
            require(payload == {} and key is None, "invalid NOOP")
            continue
        require(type(payload) is dict and type(key) is dict
                and set(key) == {"logical_timestamp", "node_id", "request_id"}
                and integer(key["logical_timestamp"], 1) and type(key["node_id"]) is str and key["node_id"] in members
                and type(key["request_id"]) is str
                and key["request_id"] == payload.get("request_id"), "invalid ordering key")
        node = key["node_id"]
        require(term_leaders.setdefault(term, node) == node, "multiple leaders in one term")
        order = (key["logical_timestamp"], node, key["request_id"])
        require(term not in ordered or order > ordered[term], "ordering key regressed")
        ordered[term] = order
        rid = payload["request_id"]
        if kind == "BOOK":
            require(rid in plan_by_id and same(payload, plan_by_id[rid].payload()),
                    "unexpected booking ID or changed immutable payload")
            require(rid not in invocations, "booking ID reused as read invocation")
            repeated = rid in results
            if not repeated:
                seat = payload["seat_id"]
                outcome = CONFLICT if seat in owners else CONFIRMED
                if outcome == CONFIRMED:
                    owners[seat] = rid
                results[rid] = (outcome, index)
            outcome, original = results[rid]
            body = {**result_body(rid, outcome), "applied_index": index,
                    "original_applied_index": original, "replayed": repeated}
            status = (200 if repeated else 201) if outcome == CONFIRMED else 409
            target = rid
        else:
            require(kind in ("READ_SEATS", "READ_REQUEST"), "unexpected log command")
            require(_valid_uuid(rid) and rid not in invocations and rid not in plan_by_id,
                    "invalid or reused read invocation")
            invocations.add(rid)
            if kind == "READ_SEATS":
                target = EVENT
                require(same(payload, {"request_id": rid, "event_id": target}),
                        "unexpected seat read payload")
                status = 200
                body = {"event_id": target, "outcome": "OK", "applied_index": index,
                        "invocation_id": rid, "seats": [
                            {"seat_id": seat, "available": seat not in owners} for seat in SEATS]}
            else:
                target = payload.get("target_request_id")
                require(type(target) is str and target in plan_by_id and same(payload, {
                    "request_id": rid, "target_request_id": target}), "unexpected lookup payload")
                outcome, original = results.get(target, ("REQUEST_NOT_FOUND", None))
                status = 404 if original is None else 200
                body = {**result_body(target, outcome), "invocation_id": rid,
                        "applied_index": index, "original_applied_index": original}
        expected[index] = (kind, target, node, status, body)

    bookings = sorted([[rid, EVENT, seat, plan_by_id[rid].client_id, rid]
                       for seat, rid in owners.items()])
    durable = sorted([[rid, fingerprint(plan_by_id[rid].payload()), outcome,
                       result_body(rid, outcome), index]
                      for rid, (outcome, index) in results.items()])
    actual = [[rid, fp, outcome, decode(raw), index]
              for rid, fp, outcome, raw, index in snap["results"]]
    require(same(snap["bookings"], bookings), "exact durable bookings differ")
    require(same(actual, durable), "exact durable request results differ")
    return expected, results


def _observations(plan_by_id, observations, expected):
    ids, seen_read_invocations, settled, writes, reads = set(), set(), {}, [], []
    for obs in observations:
        require(type(obs.operation_id) is str and obs.operation_id
                and obs.operation_id not in ids, "duplicate operation identity")
        ids.add(obs.operation_id)
        require(integer(obs.start_ns) and integer(obs.end_ns)
                and obs.end_ns >= obs.start_ns and integer(obs.attempt_count, 1),
                "invalid operation timing or attempts")
        require(obs.kind in ("BOOK", "READ_SEATS", "READ_REQUEST"), "invalid observation kind")
        if obs.kind == "BOOK":
            require(obs.target in plan_by_id
                    and same(obs.payload, plan_by_id[obs.target].payload()),
                    "observed booking payload differs from plan")
        else:
            require(obs.payload is None and (obs.target == EVENT if obs.kind == "READ_SEATS"
                    else obs.target in plan_by_id), "invalid observed read target")
        if obs.category != "DEFINITIVE":
            allowed = "OUTCOME_UNKNOWN" if obs.kind == "BOOK" else "UNAVAILABLE"
            require(obs.category == allowed and obs.body is None, "unexpected client outcome")
            continue
        require(type(obs.body) is dict and integer(obs.status, 100)
                and integer(obs.body.get("applied_index"), 1),
                "missing definitive applied index")
        index = obs.body["applied_index"]
        require(index in expected, "response index not in committed prefix")
        kind, target, node, status, body = expected[index]
        require((obs.kind, obs.target, obs.node, obs.status) == (kind, target, node, status)
                and same(obs.body, body), f"response differs from committed command at {index}")
        if kind == "BOOK":
            writes.append(obs)
        else:
            invocation = body["invocation_id"]
            require(invocation not in seen_read_invocations, "duplicate observed read invocation")
            seen_read_invocations.add(invocation)
            reads.append(obs)
        if kind != "READ_SEATS" and body["outcome"] in (CONFIRMED, CONFLICT):
            value = (body["outcome"], body["original_applied_index"])
            require(settled.setdefault(target, value) == value, "contradictory definitive outcome")
    for read in reads:
        for write in writes:
            if write.end_ns <= read.start_ns:
                require(read.body["applied_index"] > write.body["applied_index"],
                        "fresh committed read precedes completed write")
    return settled


def verify_history(plan, observations, durable, members, *, prior_prefix=(), require_settled=True):
    """Prove finite observed history against exact durable effects at one watermark."""
    by_id = validate_plan(plan)
    require(len(members) in (3, 5) and len(set(members)) == len(members),
            "invalid cluster membership")
    prefix = _prefix(durable)
    require(same(prefix[:len(prior_prefix)], list(prior_prefix)), "prior prefix changed")
    expected, results = _replay_prefix(by_id, durable, members)
    settled = _observations(by_id, observations, expected)
    require(all(results.get(rid) == value for rid, value in settled.items()),
            "settled outcome missing from durable state")
    unresolved = sorted(set(by_id) - set(settled))
    if require_settled:
        require(not unresolved, f"unresolved logical IDs: {unresolved}")
        require(set(results) == set(by_id), "missing planned durable results")
        require(sum(outcome == CONFIRMED for outcome, _ in results.values()) == 41
                and sum(outcome == CONFLICT for outcome, _ in results.values()) == 1,
                "incorrect final contention outcome")
    return {"settled": settled, "unresolved": unresolved, "applied": durable["applied"]}


def latency_summary(samples_ms):
    require(all(type(v) in (int, float) and math.isfinite(v) and v >= 0
                for v in samples_ms), "invalid latency sample")
    values = sorted(samples_ms)
    if not values:
        return {"count": 0, "min_ms": None, "median_ms": None, "max_ms": None,
                "p95_ms": None, "p95_exploratory": None}
    return {"count": len(values), "min_ms": values[0], "median_ms": median(values),
            "max_ms": values[-1], "p95_ms": values[math.ceil(.95 * len(values)) - 1],
            "p95_exploratory": len(values) < 100}


def summarize(plan, observations, settled):
    """Explicit first logical submission versus settled outcomes, not wire retries.

    Call only with observations already validated by verify_history. The runner
    retains per-wire attempt records separately; they are not logical outcomes.

    Primary throughput counts only distinct primary IDs observed confirmed in
    their first logical operation (including transparent transport retries).
    Separate replay/settlement/probe/marker operations never inflate it.
    """
    by_id = validate_plan(plan)
    first = {}
    for obs in observations:
        if obs.kind == "BOOK" and obs.phase in ("marker", "primary", "probe"):
            require(obs.target in by_id and obs.phase == by_id[obs.target].phase
                    and obs.target not in first, "unexpected or duplicate initial submission")
            first[obs.target] = obs
    require(set(first) == set(by_id), "missing initial logical submissions")
    require(set(settled) <= set(by_id), "unexpected settled ID")
    primary = [obs for obs in first.values() if obs.phase == "primary"]
    start = min(obs.start_ns for obs in primary)
    end = max(obs.end_ns for obs in primary)
    require(end > start, "zero primary workload interval")
    counts = {CONFIRMED: 0, CONFLICT: 0, "OUTCOME_UNKNOWN": 0}
    for obs in first.values():
        outcome = obs.body["outcome"] if obs.category == "DEFINITIVE" else obs.category
        require(outcome in counts, "unexpected initial outcome")
        counts[outcome] += 1
    confirmed = sum(obs.category == "DEFINITIVE" and obs.body["outcome"] == CONFIRMED
                    for obs in primary)
    seconds = (end - start) / 1e9
    return {"initial_denominator": len(first), "initial_outcomes": counts,
            "initially_ambiguous": counts["OUTCOME_UNKNOWN"],
            "settled_confirmed": sum(v[0] == CONFIRMED for v in settled.values()),
            "settled_conflicts": sum(v[0] == CONFLICT for v in settled.values()),
            "unresolved": len(by_id) - len(settled),
            "logical_operations": len(observations),
            "client_attempts": sum(obs.attempt_count for obs in observations),
            "extra_attempts": sum(obs.attempt_count - 1 for obs in observations),
            "primary_denominator": len(primary), "primary_confirmed": confirmed,
            "primary_elapsed_s": seconds, "primary_confirmed_per_s": confirmed / seconds,
            "primary_latency": latency_summary([(o.end_ns-o.start_ns)/1e6 for o in primary])}


# C2: observation-only live workload and abrupt crash proof.


@contextmanager
def windows_exit_query(kernel, owned_handle, pid):
    """Bind a query-only handle while the already-attested process is alive.

    The existing harness deliberately opens its termination handle with
    SYNCHRONIZE | PROCESS_TERMINATE. GetExitCodeProcess requires separate
    query rights. Keep both handles bound across the hard kill; do not
    reopen a PID after termination or infer its exit from the launcher.
    """
    import ctypes
    from ctypes import wintypes

    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.CloseHandle.restype = wintypes.BOOL
    get_pid = kernel.GetProcessId
    get_pid.argtypes = [wintypes.HANDLE]
    get_pid.restype = wintypes.DWORD
    get_exit = kernel.GetExitCodeProcess
    get_exit.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    get_exit.restype = wintypes.BOOL

    require(kernel.WaitForSingleObject(owned_handle, 0) == 258,
            "owned process exited before opening exit-query handle")
    query = kernel.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
    if not query:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        actual_pid = get_pid(query)
        if not actual_pid:
            raise ctypes.WinError(ctypes.get_last_error())
        require(actual_pid == pid and kernel.WaitForSingleObject(owned_handle, 0) == 258,
                "query handle is not bound to the live owned process")

        def read():
            code = wintypes.DWORD()
            if not get_exit(query, ctypes.byref(code)):
                raise ctypes.WinError(ctypes.get_last_error())
            return code.value

        require(read() == 259, "owned process is not STILL_ACTIVE before hard kill")
        yield read
    finally:
        if not kernel.CloseHandle(query):
            raise ctypes.WinError(ctypes.get_last_error())


def observer_ns():
    """One high-resolution monotonic observer clock for every lab and thread."""
    return time.perf_counter_ns()


class OverlapMiss(VerificationError):
    """No qualifying live overlap; retain diagnostics, retry only a fresh lab."""


class CandidateExpired(OverlapMiss):
    """A candidate ended before dispatch; no hard-kill command was issued."""


def validate_overlap(operations, attempts, crash):
    """Check recorded evidence, not the timing of a simulated workload."""
    dispatch, returned, stopped = (crash[k] for k in ("dispatch_ns", "return_ns", "stop_ns"))
    require(all(integer(t) for t in (dispatch, returned, stopped))
            and dispatch <= returned <= stopped, "invalid kill timeline")
    exit_codes = {"SIGKILL": -9, "TerminateProcess": 1, "Docker SIGKILL": 137}
    require(crash["method"] in exit_codes
            and crash["exit_code"] == exit_codes[crash["method"]]
            and crash["exit_verified"] is True and crash["port_closed"] is True
            and crash["identity_before"] == crash["identity_stopped"],
            "not a verified abrupt stop of the owned target")
    if crash["method"] == "Docker SIGKILL":
        require(crash.get("oom_killed") is False and valid_docker_time(crash.get("finished_at")),
                "missing Docker SIGKILL exit proof")
        validate_docker_port_proof(crash.get("port_proof"), 8000+int(crash["target"][4:]))
    require(crash["status"]["node_id"] == crash["target"]
            and crash["status"]["role"] == "LEADER"
            and crash["status"]["term"] == crash["term"]
            and 0 <= dispatch-crash["status_ns"] <= 1_000_000_000, "stale or wrong leader observation")
    primary = {key: op for key, op in operations.items() if op["phase"] == "primary"}
    require(len({op["worker"] for op in primary.values()}) == 10, "missing independent writers")
    for op in primary.values():
        require(integer(op["start_ns"]) and integer(op["end_ns"])
                and op["start_ns"] <= op["end_ns"], "invalid active writer interval")
    started = {key for key, op in primary.items() if op["start_ns"] <= dispatch < op["end_ns"]}
    active = set()
    eligible = []
    after = []
    for attempt in attempts:
        key = attempt["logical_id"]
        if key not in primary:
            continue
        op = primary[key]
        entered, sent, headers, terminal = (attempt[k] for k in (
            "entered_ns", "body_sent_ns", "headers_ns", "terminal_ns"))
        require(integer(entered) and integer(terminal)
                and op["start_ns"] <= entered <= terminal <= op["end_ns"],
                "attempt outside logical operation")
        require(sent is None or entered <= sent <= terminal, "invalid body-send timestamp")
        require(headers is None or entered <= headers <= terminal, "invalid header timestamp")
        if sent is not None and headers is not None:
            require(sent <= headers, "headers before request body")
        require(attempt["method"] == "POST" and attempt["payload"] == op["payload"],
                "attempt identity does not match independent writer")
        if sent is not None and sent <= dispatch and key in started:
            active.add(key)
        if sent is not None and key in started and attempt["node"] == crash["target"] and (
                sent <= dispatch < terminal and (headers is None or dispatch < headers)):
            eligible.append(key)
        if sent is not None and sent > stopped:
            after.append(key)
    spanning = {key for key in active if primary[key]["end_ns"] > stopped}
    if len({primary[key]["worker"] for key in active}) < 2 or not eligible:
        raise OverlapMiss("no two active independent writers and target body-sent overlap at dispatch")
    if not spanning or not after:
        raise OverlapMiss("primary workload did not span verified stop with later network activity")
    return {"active_writers": sorted({primary[key]["worker"] for key in active}),
            "target_body_sent_operations": sorted(set(eligible)),
            "spanning_operations": sorted(spanning),
            "post_stop_network_operations": sorted(set(after))}


class LiveTrace:
    """Thread-safe observer timeline shared by async writers and the control thread."""

    def __init__(self, run_id, members):
        self.run_id = run_id
        self.members = dict(members)
        self.condition = threading.Condition()
        self.current = ContextVar("workload_logical_id")
        self.operations = {}
        self.attempts = []
        self.client_records = []
        self.started_ns = observer_ns()

    def emit(self, marker, **fields):
        with self.condition:
            print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(),
                              "run_id": self.run_id, "marker": marker,
                              "observer_ns": observer_ns(), **fields}, ensure_ascii=True),
                  flush=True)

    def begin(self, worker, phase, kind, target, payload):
        with self.condition:
            key = uuid4().hex
            self.operations[key] = {"worker": worker, "phase": phase, "kind": kind,
                                    "target": target, "payload": deepcopy(payload),
                                    "start_ns": observer_ns(), "end_ns": None}
            self.emit("logical_start", logical_id=key, **self.operations[key])
            return key

    def end(self, key):
        with self.condition:
            self.operations[key]["end_ns"] = observer_ns()
            self.condition.notify_all()
            return dict(self.operations[key])

    def client_record(self, record):
        key = self.current.get()
        with self.condition:
            self.client_records.append({"logical_id": key, **record})
            self.emit("client_record", logical_id=key, record=record)

    def enter(self, request):
        key = self.current.get()
        with self.condition:
            op = self.operations[key]
            url = str(request.url)
            node = next((n for n, origin in self.members.items()
                         if url.startswith(origin + "/api/v1/")), None)
            require(node is not None, "transport reached unconfigured origin")
            payload = decode(request.content) if request.method == "POST" else None
            require(payload == op["payload"], "transport payload differs from logical operation")
            if request.method == "POST":
                require(url == self.members[node] + "/api/v1/bookings", "unexpected POST endpoint")
            seq = len(self.attempts)
            attempt = {"logical_id": key, "sequence": seq, "worker": op["worker"],
                       "node": node, "url": url, "method": request.method, "payload": payload,
                       "entered_ns": observer_ns(), "body_sent_ns": None,
                       "headers_ns": None, "terminal_ns": None}
            self.attempts.append(attempt)
            self.emit("wire_enter", **attempt)
            return attempt

    def event(self, attempt, name):
        with self.condition:
            now = observer_ns()
            if name == "http11.send_request_body.complete":
                require(attempt["body_sent_ns"] is None, "duplicate body-sent event")
                attempt["body_sent_ns"] = now
            elif name == "http11.receive_response_headers.complete":
                require(attempt["headers_ns"] is None, "duplicate response-header event")
                attempt["headers_ns"] = now
            else:
                return
            self.emit("wire_trace", sequence=attempt["sequence"], event=name, at_ns=now)
            self.condition.notify_all()

    def terminal(self, attempt, error):
        with self.condition:
            attempt["terminal_ns"] = observer_ns()
            self.emit("wire_terminal", sequence=attempt["sequence"],
                      at_ns=attempt["terminal_ns"], error=error)
            self.condition.notify_all()

    def _candidate(self, target, now):
        active = {key for key, op in self.operations.items()
                  if op["phase"] == "primary" and op["end_ns"] is None}
        sent_active = {a["logical_id"] for a in self.attempts if a["logical_id"] in active
                       and a["body_sent_ns"] is not None and a["body_sent_ns"] <= now}
        workers = {self.operations[key]["worker"] for key in sent_active}
        pending = [a for a in self.attempts if a["logical_id"] in active
                   and a["node"] == target and a["method"] == "POST"
                   and a["body_sent_ns"] is not None and a["body_sent_ns"] <= now
                   and a["headers_ns"] is None and a["terminal_ns"] is None]
        return workers, pending

    def wait_candidate(self, target, timeout=20):
        deadline = time.monotonic()+timeout
        with self.condition:
            while True:
                workers, pending = self._candidate(target, observer_ns())
                if len(workers) >= 2 and pending:
                    return
                if time.monotonic() >= deadline:
                    raise OverlapMiss("no genuine body-sent candidate before control deadline")
                self.condition.wait(timeout=min(.05, max(0, deadline-time.monotonic())))

    def dispatch(self, target, status, status_ns):
        with self.condition:
            now = observer_ns()
            workers, pending = self._candidate(target, now)
            if len(workers) < 2 or not pending:
                raise CandidateExpired("qualifying activity ended before kill dispatch")
            if not (status["node_id"] == target and status["role"] == "LEADER"
                    and 0 <= now-status_ns <= 1_000_000_000):
                raise OverlapMiss("leadership changed or observation expired before dispatch")
            # No printing or blocking I/O between the timestamp and kill adapter invocation.
            return now

    def metrics(self):
        first_wire = {}
        for record in self.client_records:
            if record["record_type"] == "attempt" and record["attempt_number"] == 1:
                first_wire[record["logical_id"]] = {
                    "status": record["status"], "outcome": record.get("outcome"),
                    "error": record["error"],
                }
        initial = {key for key, op in self.operations.items()
                   if op["phase"] in ("primary", "probe", "marker")}
        require(initial <= set(first_wire), "missing first wire attempt records")
        buckets = {}
        for key in initial:
            record = first_wire[key]
            category = record["outcome"] or record["error"] or str(record["status"])
            buckets[category] = buckets.get(category, 0) + 1
        return {"first_wire_denominator": len(initial), "first_wire_observations": buckets}


def tracing_transport(trace):
    """Delegate unchanged requests to real HTTPX transport; do not fabricate sends."""
    import httpx

    class Transport(httpx.AsyncBaseTransport):
        def __init__(self):
            self.inner = httpx.AsyncHTTPTransport(retries=0, trust_env=False)

        async def handle_async_request(self, request):
            attempt = trace.enter(request)
            previous = request.extensions.get("trace")

            async def callback(name, info):
                trace.event(attempt, name)
                if previous is not None:
                    await previous(name, info)

            request.extensions["trace"] = callback
            error = None
            try:
                return await self.inner.handle_async_request(request)
            except BaseException as exc:
                error = type(exc).__name__
                raise
            finally:
                trace.terminal(attempt, error)
                if previous is None:
                    request.extensions.pop("trace", None)
                else:
                    request.extensions["trace"] = previous

        async def aclose(self):
            await self.inner.aclose()

    return Transport()


class StatusHistory:
    def __init__(self, trace):
        self.trace = trace
        self.lock = threading.Lock()
        self.leaders = {}
        self.terms = {}
        self.samples = []

    def record(self, node, status, at_ns):
        require(status["node_id"] == node and integer(status["term"]), "invalid status identity/term")
        with self.lock:
            require(status["term"] >= self.terms.get(node, 0), "observed node term regression")
            self.terms[node] = status["term"]
            if status["role"] == "LEADER":
                require(status["term"] > 0, "leader in term zero")
                require(self.leaders.setdefault(status["term"], node) == node, "two observed leaders in one term")
            self.samples.append((at_ns, deepcopy(status)))
            self.trace.emit("status_sample", at_ns=at_ns, status=status)

    def replacement(self, old, term, dispatch):
        with self.lock:
            found = [(at, status) for at, status in self.samples
                     if at >= dispatch and status["role"] == "LEADER"
                     and status["node_id"] != old and status["term"] > term]
            return min(found, key=lambda item: item[0]) if found else None


async def wait_after_stop(stop_ns):
    """Observe a strictly later clock tick before initiating the fresh probe."""
    require(integer(stop_ns), "invalid stop timestamp")
    # Even a high-resolution clock can report equality for sequential events.
    # Yield only on equality; never rewrite the stop/operation timestamps.
    # A finite number of yields also bounds failure if the clock stalls.
    for _ in range(100):
        now = observer_ns()
        require(now >= stop_ns, "observer clock regressed after stop proof")
        if now > stop_ns:
            return now
        await asyncio.sleep(.001)
    raise VerificationError("observer clock did not advance after stop proof")


class WorkloadScenario:
    """Same runner for real TCP and (C3) scoped Docker lab adapters."""

    def __init__(self, lab, condition="crash"):
        require(condition in ("control", "crash"), "invalid condition")
        self.lab = lab
        self.members = dict(lab.members)
        self.condition = condition
        self.run_id = uuid4().hex
        self.plan = make_plan(self.run_id)
        self.trace = LiveTrace(self.run_id, self.members)
        self.status_history = StatusHistory(self.trace)
        self.observations = []

    def status(self, node):
        import httpx
        try:
            with httpx.Client(trust_env=False, timeout=.6, follow_redirects=False) as client:
                response = client.get(self.members[node]+"/cluster/status")
                response.raise_for_status()
                status = response.json()
            at = observer_ns()
            self.status_history.record(node, status, at)
            return status, at
        except httpx.HTTPError as exc:
            self.trace.emit("status_unavailable", node=node, error=type(exc).__name__)
            return None

    def statuses(self, names):
        with ThreadPoolExecutor(max_workers=len(names)) as pool:
            rows = list(pool.map(self.status, names))
        return {n: row[0] for n, row in zip(names, rows) if row is not None}

    def stable(self, names, min_index=1, min_term=1):
        deadline = time.monotonic()+45
        previous, since = None, None
        while time.monotonic() < deadline:
            statuses = self.statuses(names)
            leaders = [s for s in statuses.values() if s["role"] == "LEADER"]
            if len(statuses) == len(names) and len(leaders) == 1:
                leader = leaders[0]
                index, term = leader["commit_index"], leader["term"]
                if (index >= min_index and term >= min_term
                        and all(s["term"] == term and s["leader_id"] == leader["node_id"]
                                and s["last_applied"] == s["commit_index"] == s["last_log_index"] == index
                                for s in statuses.values())):
                    key = (leader["node_id"], term, index)
                    if previous != key:
                        previous, since = key, time.monotonic()
                    elif time.monotonic()-since >= 1.9:
                        self.trace.emit("stable", statuses=statuses)
                        return leader, statuses
                    time.sleep(.12)
                    continue
            previous, since = None, None
            time.sleep(.12)
        raise VerificationError("stable cluster observation timed out")

    def checkpoint(self, names, prior=(), *, min_term=1, complete=True):
        min_index = max([len(prior), 1]+[o.body["applied_index"] for o in self.observations
                                      if o.category == "DEFINITIVE"])
        for _ in range(3):
            leader, statuses = self.stable(names, min_index, min_term)
            watermark = leader["commit_index"]
            snapshots = [self.lab.workload_snapshot(n) for n in names]
            self.trace.emit("durable_snapshots", names=list(names), watermark=watermark,
                            snapshots=snapshots)
            # Different observed watermarks can only be a benign NOOP advance.
            if len({s["applied"] for s in snapshots}) != 1 or any(
                    s["commit"] != s["applied"] for s in snapshots):
                for snap in snapshots:
                    require(integer(snap["commit"]) and integer(snap["applied"])
                            and snap["commit"] >= snap["applied"], "invalid durable watermark")
                    # Validate the already applied portion independently, but
                    # do not accept a comparison while a new NOOP is unapplied.
                    applied_view = {**snap, "commit": snap["applied"]}
                    compare_snapshots([applied_view], watermark, prior)
                    verify_history(self.plan, self.observations, applied_view, self.members,
                                   prior_prefix=prior, require_settled=complete)
                shortest = min(snapshots, key=lambda s: s["applied"])
                require(all(same(s["prefix"][:shortest["applied"]], shortest["prefix"])
                            for s in snapshots), "divergent prefix during snapshot acquisition")
                continue
            snap = compare_snapshots(snapshots, watermark, prior)
            verified = verify_history(self.plan, self.observations, snap, self.members,
                                      prior_prefix=prior, require_settled=complete)
            return snap, verified, statuses
        raise VerificationError("no common durable watermark")

    async def operation(self, client, worker, phase, kind, target, *, payload=None,
                        start_node=None, budget=10.0):
        key = self.trace.begin(worker, phase, kind, target, payload)
        token = self.trace.current.set(key)
        try:
            if kind == "BOOK":
                result = await client.book(payload, start_node=start_node, budget=budget)
            elif kind == "READ_REQUEST":
                result = await client.lookup(target, start_node=start_node, budget=budget)
            else:
                result = await client.seats(target, start_node=start_node, budget=budget)
        finally:
            op = self.trace.end(key)
            self.trace.current.reset(token)
        observation = Observation(result.operation_id, kind, target, phase, op["start_ns"],
                                  op["end_ns"], result.category, result.status, result.contacted_node,
                                  result.response, result.attempt_count, payload)
        self.observations.append(observation)
        self.trace.emit("logical_result", logical_id=key, observation=asdict(observation))
        return observation

    async def book(self, client, item, *, phase=None, start_node=None, budget=10.0):
        return await self.operation(client, item.worker, phase or item.phase, "BOOK",
                                    item.request_id, payload=item.payload(),
                                    start_node=start_node, budget=budget)

    def crash(self, target, term, armed):
        # The adapter completes expensive ownership checks before the writer
        # tasks are released. Only the exact owned target remains armed.
        def before():
            armed()
            deadline = time.monotonic()+20
            while True:
                remaining = deadline-time.monotonic()
                if remaining <= 0:
                    raise OverlapMiss("no qualifying dispatch before control deadline")
                self.trace.wait_candidate(target, timeout=remaining)
                result = self.status(target)
                if result is None or result[0]["term"] != term or result[0]["role"] != "LEADER":
                    raise OverlapMiss("target leadership changed before dispatch")
                status, at = result
                if time.monotonic() >= deadline:
                    raise OverlapMiss("no qualifying dispatch before control deadline")
                try:
                    dispatch = self.trace.dispatch(target, status, at)
                except CandidateExpired:
                    # No kill has been issued. Observe the next natural
                    # candidate under the original single dispatch deadline.
                    self.trace.emit("candidate_expired_before_dispatch", target=target, term=term)
                    continue
                return {"dispatch_ns": dispatch, "status": status, "status_ns": at,
                        "target": target, "term": term}
        result = self.lab.hard_kill(target, before)
        self.trace.emit("hard_crash", **result)
        return result

    async def poll_survivors(self, names, stop):
        while not stop.is_set():
            await asyncio.to_thread(self.statuses, names)
            try:
                await asyncio.wait_for(stop.wait(), timeout=.12)
            except TimeoutError:
                pass

    async def settle(self, client, leader):
        deadline = time.monotonic()+60
        initial = {o.target: o for o in self.observations
                   if o.kind == "BOOK" and o.phase in ("primary", "marker", "probe")}
        require(set(initial) == {p.request_id for p in self.plan}, "initial operations incomplete")
        for p in self.plan:
            if initial[p.request_id].category == "DEFINITIVE":
                continue
            while True:
                remaining = deadline-time.monotonic()
                require(remaining > 0, f"unresolved {p.request_id}")
                read = await self.operation(client, "settlement", "settlement", "READ_REQUEST",
                                            p.request_id, start_node=leader, budget=min(10, remaining))
                if read.category == "DEFINITIVE" and read.body["outcome"] in (CONFIRMED, CONFLICT):
                    break
                remaining = deadline-time.monotonic()
                require(remaining > 0, f"unresolved {p.request_id}")
                retry = await self.book(client, p, phase="settlement", start_node=leader,
                                        budget=min(10, remaining))
                if retry.category == "DEFINITIVE":
                    break

    async def checks(self, client, leader, phase):
        from itertools import chain
        # Actual authoritative read after all writes, and exact-ID replay probes.
        seat = await self.operation(client, "checks", phase, "READ_SEATS", EVENT, start_node=leader)
        require(seat.category == "DEFINITIVE", "fresh seat read unavailable")
        contenders = [p for p in self.plan if p.seat_id == "A10"]
        for p in chain(self.plan[:1], contenders):
            lookup = await self.operation(client, "checks", phase, "READ_REQUEST",
                                          p.request_id, start_node=leader)
            require(lookup.category == "DEFINITIVE" and lookup.body["outcome"] in (CONFIRMED, CONFLICT),
                    "settled lookup unavailable or absent")
        for p in (self.plan[0], contenders[0]):
            replay = await self.book(client, p, phase="replay", start_node=leader)
            require(replay.category == "DEFINITIVE" and replay.body["replayed"] is True,
                    "same-ID replay did not return a committed replay")

    async def run(self):
        from client.retry import BookingClient
        self.trace.emit("run_metadata", python=sys.version, dependencies={
            name: version(name) for name in ("httpx", "httpcore", "fastapi", "uvicorn")},
            size=len(self.members), condition=self.condition, members=self.members,
            observer_clock="perf_counter_ns",
            observer_clock_resolution_s=time.get_clock_info("perf_counter").resolution,
            plan=[asdict(p) for p in self.plan])
        names = tuple(self.members)
        leader, _ = await asyncio.to_thread(self.stable, names)
        old, old_term = leader["node_id"], leader["term"]
        identity_before = await asyncio.to_thread(self.lab.identities, names)
        self.trace.emit("initial_identities", identities=identity_before)
        async with AsyncExitStack() as stack:
            admin = await stack.enter_async_context(BookingClient(
                self.members, observer=self.trace.client_record, transport=tracing_transport(self.trace)))
            marker = await self.book(admin, self.plan[0], start_node=old)
            require(marker.category == "DEFINITIVE" and marker.body["outcome"] == CONFIRMED,
                    "pre-crash marker not confirmed")
            baseline, _, before = await asyncio.to_thread(self.checkpoint, names, complete=False)
            old = next(n for n,s in before.items() if s["role"] == "LEADER")
            old_term = before[old]["term"]
            contexts = [await stack.enter_async_context(BookingClient(
                self.members, observer=self.trace.client_record, transport=tracing_transport(self.trace)))
                for _ in range(10)]
            async def writer(w):
                for p in self.plan:
                    if p.worker == f"writer-{w}":
                        await self.book(contexts[w], p, start_node=old)
            # Pre-arm blocking controller before scheduling independent writers.
            crash_result = None
            control = None
            survivors = tuple(n for n in names if n != old)
            stop_poll = asyncio.Event()
            poll = None
            tasks = []
            armed_wait = None
            try:
                if self.condition == "crash":
                    loop = asyncio.get_running_loop()
                    armed = asyncio.Event()
                    control = asyncio.create_task(asyncio.to_thread(
                        self.crash, old, old_term, lambda: loop.call_soon_threadsafe(armed.set)))
                    armed_wait = asyncio.create_task(armed.wait())
                    done, _ = await asyncio.wait((control, armed_wait), timeout=30,
                                                 return_when=asyncio.FIRST_COMPLETED)
                    if control in done:
                        # Propagate ownership/arming failure before issuing writes.
                        await control
                        raise VerificationError("crash controller completed before workload")
                    require(armed_wait in done and armed.is_set(), "crash controller did not pre-arm")
                    self.trace.emit("crash_controller_armed", target=old, term=old_term)
                    poll = asyncio.create_task(self.poll_survivors(survivors, stop_poll))
                tasks = [asyncio.create_task(writer(w)) for w in range(10)]
                if control is not None:
                    crash_result = await asyncio.shield(control)
                    deadline = time.monotonic()+45
                    replacement = None
                    while replacement is None:
                        replacement = self.status_history.replacement(old, old_term, crash_result["dispatch_ns"])
                        require(time.monotonic() < deadline, "replacement leader not observed")
                        if replacement is None:
                            await asyncio.sleep(.05)
                    at, new = replacement
                    probe_node = new["node_id"]
                    self.trace.emit("first_observed_replacement", at_ns=at, status=new,
                                    since_dispatch_s=(at-crash_result["dispatch_ns"])/1e9,
                                    since_stop_s=(at-crash_result["stop_ns"])/1e9)
                else:
                    # Same fresh probe at the first observed primary body-send phase.
                    await asyncio.to_thread(self.trace.wait_candidate, old)
                    probe_node = old
                if crash_result is not None:
                    observed_ns = await wait_after_stop(crash_result["stop_ns"])
                    self.trace.emit("fresh_probe_clock_barrier", stop_ns=crash_result["stop_ns"],
                                    observed_ns=observed_ns)
                probe = await self.book(admin, self.plan[-1], start_node=probe_node)
                require(probe.category == "DEFINITIVE" and probe.body["outcome"] == CONFIRMED,
                        "fresh availability probe not confirmed")
                if crash_result is not None:
                    require(probe.start_ns > crash_result["stop_ns"], "probe did not start after stop proof")
                    await asyncio.to_thread(self.lab.assert_down, old)
                    self.trace.emit("fresh_probe", observation=asdict(probe),
                                    stop_to_confirmation_s=(probe.end_ns-crash_result["stop_ns"])/1e9,
                                    dispatch_to_confirmation_s=(probe.end_ns-crash_result["dispatch_ns"])/1e9)
                await asyncio.gather(*tasks)
            finally:
                # Drain all bounded client work before closing transports. Never
                # leave a blocking crash command running into lab cleanup.
                task_results = await asyncio.gather(*tasks, return_exceptions=True)
                if armed_wait is not None:
                    armed_wait.cancel()
                    await asyncio.gather(armed_wait, return_exceptions=True)
                if control is not None:
                    await asyncio.gather(control, return_exceptions=True)
                stop_poll.set()
                if poll is not None:
                    await poll
                for task_result in task_results:
                    if isinstance(task_result, BaseException):
                        raise task_result
            if crash_result is not None:
                overlap = validate_overlap(self.trace.operations, self.trace.attempts, crash_result)
                self.trace.emit("verified_overlap", **overlap)
                fresh = [o for o in self.observations if o.kind == "BOOK"
                         and o.phase in ("primary", "probe") and o.start_ns > crash_result["stop_ns"]
                         and o.category == "DEFINITIVE" and o.body["outcome"] == CONFIRMED]
                require(bool(fresh), "no fresh post-stop confirmed booking")
                first = min(fresh, key=lambda o: o.end_ns)
                self.trace.emit("fresh_availability", observation=asdict(first),
                                stop_to_confirmation_s=(first.end_ns-crash_result["stop_ns"])/1e9,
                                dispatch_to_confirmation_s=(first.end_ns-crash_result["dispatch_ns"])/1e9,
                                reference="first observed fresh confirmation")
                live = survivors
                min_term = old_term+1
            else:
                live, min_term = names, old_term
            leader, _ = await asyncio.to_thread(self.stable, live, 1, min_term)
            await self.settle(admin, leader["node_id"])
            await self.checks(admin, leader["node_id"], "post_workload")
            prior, verified, _ = await asyncio.to_thread(self.checkpoint, live, baseline["prefix"],
                                                        min_term=min_term)
            if crash_result is not None:
                await asyncio.to_thread(self.lab.assert_down, old)
                restart_ns = observer_ns()
                await asyncio.to_thread(self.lab.restart_owned, old, crash_result)
                before_restart_prefix = prior["prefix"]
                prior, verified, after = await asyncio.to_thread(self.checkpoint, names,
                                                                 before_restart_prefix, min_term=min_term)
                require(after[old]["lamport"] >= crash_result["status"]["lamport"],
                        "recovered logical clock regressed")
                self.trace.emit("restart_catchup", node=old,
                                elapsed_s=(observer_ns()-restart_ns)/1e9, statuses=after)
                leader = next(n for n,s in after.items() if s["role"] == "LEADER")
                await self.checks(admin, leader, "post_restart")
                prior, verified, _ = await asyncio.to_thread(self.checkpoint, names, prior["prefix"],
                                                            min_term=min_term)
            summary = summarize(self.plan, self.observations, verified["settled"])
            self.trace.emit("workload_summary", **summary, **self.trace.metrics())
            self.trace.emit("verification", condition=self.condition, size=len(names),
                            verification="PASSED", final_index=prior["applied"])
            return summary


ROOT = Path(__file__).resolve().parents[1]


def valid_docker_time(value):
    if not isinstance(value, str) or not value:
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.year > 1 and parsed.tzinfo is not None
    except ValueError:
        return False


def docker_identity(info, project, node, size, *, running):
    """Validate exact Compose ownership and expected persisted data identity."""
    state = info["State"]
    labels = info["Config"]["Labels"]
    require(labels.get("com.docker.compose.project") == project
            and labels.get("com.docker.compose.service") == node,
            "Docker container not owned by this trial")
    cid = info["Id"]
    require(isinstance(cid, str) and len(cid) == 64
            and all(c in "0123456789abcdef" for c in cid), "invalid container ID")
    require(state["Running"] is running and not state["Restarting"] and not state["Dead"]
            and valid_docker_time(state["StartedAt"]) and integer(info["RestartCount"]),
            "unexpected Docker process state")
    mounts = info["Mounts"]
    require(len(mounts) == 1 and mounts[0]["Type"] == "volume"
            and mounts[0]["Name"] == f"{project}_{node}-data"
            and mounts[0]["Destination"] == "/data" and mounts[0]["RW"] is True,
            "unexpected Docker durable volume")
    env = dict(item.split("=", 1) for item in info["Config"]["Env"] if "=" in item)
    expected = {f"node{i}": f"http://node{i}:8000" for i in range(1, size+1)}
    require(env.get("NODE_ID") == node and env.get("DB_PATH") == "/data/node.sqlite3"
            and env.get("FTB_ENABLE_FAULTS") == "0"
            and decode(env.get("CLUSTER_MEMBERS", "")) == expected,
            "unexpected Docker node configuration")
    port = str(8000+int(node[4:]))
    require(info["HostConfig"]["PortBindings"] == {
        "8000/tcp": [{"HostIp": "127.0.0.1", "HostPort": port}]},
        "unexpected Docker port mapping")
    return {"id": cid, "started_at": state["StartedAt"], "restart_count": info["RestartCount"],
            "mounts": deepcopy(mounts)}


def docker_stop_proof(info, identity, project, node, size):
    stopped = docker_identity(info, project, node, size, running=False)
    state = info["State"]
    require(stopped == identity and state["ExitCode"] == 137
            and state["OOMKilled"] is False and valid_docker_time(state["FinishedAt"]),
            "Docker SIGKILL termination was not verified")
    return stopped


def docker_unpublished_ports(info):
    """Inspect must show no live publication, not merely a configured binding."""
    state = info["State"]
    ports = info["NetworkSettings"]["Ports"]
    require(state["Status"] == "exited" and state["Pid"] == 0
            and isinstance(ports, dict) and all(v is None or v == [] for v in ports.values()),
            "stopped Docker container still has a process or published port")
    return deepcopy(ports)


def windows_tcp_observation(output, port):
    """Parse both IPv4 and IPv6 TCP rows; fail closed on unrecognized output."""
    states = {"LISTENING", "ESTABLISHED", "SYN_SENT", "SYN_RECEIVED", "FIN_WAIT_1",
              "FIN_WAIT_2", "CLOSE_WAIT", "CLOSING", "LAST_ACK", "TIME_WAIT",
              "CLOSED", "DELETE_TCB", "BOUND"}
    rows = []
    listening = 0
    for line in output.splitlines():
        fields = line.split()
        if not fields or fields[0].upper() != "TCP":
            continue
        require(len(fields) == 5 and fields[3] in states
                and fields[4].isdigit() and fields[1].rsplit(":", 1)[-1].isdigit(),
                "unrecognized Windows TCP table row")
        local_port = int(fields[1].rsplit(":", 1)[-1])
        if fields[3] == "LISTENING":
            listening += 1
        if local_port == port:
            rows.append(fields)
    # A live cluster and Windows services should supply known listener rows;
    # an empty/truncated/unrecognized command result is not closure evidence.
    require(listening > 0, "Windows TCP table contains no recognized listeners")
    return {"listener_count": listening, "port_rows": rows}


def validate_docker_port_proof(proof, port):
    require(isinstance(proof, dict) and proof.get("port") == port
            and isinstance(proof.get("published_ports"), dict)
            and all(v is None or v == [] for v in proof["published_ports"].values()),
            "missing Docker port publication proof")
    if proof.get("connection") == "refused":
        return
    require(proof.get("connection") == "timeout" and proof.get("host") == "windows",
            "TCP timeout without independent Windows port proof")
    tcp = proof.get("tcp_table")
    require(isinstance(tcp, dict) and integer(tcp.get("listener_count"), 1)
            and isinstance(tcp.get("port_rows"), list)
            and all(isinstance(r, list) and len(r) == 5
                    and r[0] == "TCP" and r[1].rsplit(":", 1)[-1] == str(port)
                    and r[3] in {"ESTABLISHED", "SYN_SENT", "SYN_RECEIVED", "FIN_WAIT_1",
                                 "FIN_WAIT_2", "CLOSE_WAIT", "CLOSING", "LAST_ACK",
                                 "TIME_WAIT", "CLOSED", "DELETE_TCB", "BOUND"}
                    for r in tcp["port_rows"]),
            "Windows TCP table does not establish absence of target listener")


def docker_restart_proof(info, identity, project, node, size):
    restarted = docker_identity(info, project, node, size, running=True)
    require(restarted["id"] == identity["id"] and restarted["mounts"] == identity["mounts"]
            and restarted["started_at"] != identity["started_at"],
            "Docker restart did not reuse exact container and durable volume")
    return restarted


def docker_snapshot_code():
    # Production image contains src, not the host-side scripts directory.
    # Execute the same oracle snapshot function in an independent read-only DB.
    return ("import sqlite3,json\n" + "\n".join(inspect.getsource(obj) for obj in
            (VerificationError, require, snapshot)) +
            "\ndb=sqlite3.connect('file:/data/node.sqlite3?mode=ro',uri=True)\n"
            "try:\n    print(json.dumps(snapshot(db)))\nfinally:\n    db.close()\n")


class DockerWorkloadLab:
    """Own one fresh Compose project; never remove any named volume."""

    def __init__(self, size):
        from scripts.verify_live_faults import DockerLab
        self.base = DockerLab(size, False)
        self.name = f"ftb028-{size}-{uuid4().hex}"
        self.base.name = self.name
        self.base.compose[3] = self.name
        self.members = self.base.members
        self.size = size
        self.owned = {}
        self.stopped = {}

    def preflight(self):
        for url in self.members.values():
            with socket.socket() as sock:
                if os.name == "nt":
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                sock.bind(("127.0.0.1", int(url.rsplit(":", 1)[1])))

    def command(self, *args, timeout=30):
        result = subprocess.run([*self.base.compose, *args], cwd=ROOT, env=self.base.env,
                                capture_output=True, text=True, timeout=timeout, check=True)
        if result.stderr:
            print(result.stderr, flush=True)
        return result.stdout.strip()

    def inspect_id(self, cid):
        result = subprocess.run(["docker", "inspect", "--type=container", cid], cwd=ROOT,
                                capture_output=True, text=True, timeout=15, check=True)
        rows = decode(result.stdout)
        require(isinstance(rows, list) and len(rows) == 1, "ambiguous Docker inspect result")
        return rows[0]

    def up(self):
        self.base.up()
        for n in self.members:
            info = self.base.inspect(n)
            self.owned[n] = docker_identity(info, self.name, n, self.size, running=True)
        require(len({x["id"] for x in self.owned.values()}) == self.size,
                "duplicate Docker container identity")

    def live_identity(self, node):
        expected = self.owned[node]
        current = docker_identity(self.inspect_id(expected["id"]), self.name,
                                  node, self.size, running=True)
        require(current == expected, "Docker identity changed unexpectedly")
        return current

    def identities(self, names):
        return {n: self.live_identity(n) for n in names}

    def workload_snapshot(self, node):
        self.live_identity(node)
        result = decode(self.command("exec", "-T", node, "python", "-c", docker_snapshot_code()))
        self.live_identity(node)
        return result

    def _verified_stopped_port(self, node, identity):
        """Obtain the actual exit identity and independent port proof together."""
        port = int(self.members[node].rsplit(":", 1)[1])
        deadline = time.monotonic()+5
        # A timeout is only a trigger for independent Windows evidence, not
        # proof of closure. Keep the overall observation deadline unchanged.
        connect_timeout = .1 if os.name == "nt" else .5
        while time.monotonic() < deadline:
            proof = {"port": port, "connect_timeout_ms": int(connect_timeout*1000)}
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=connect_timeout):
                    pass
            except ConnectionRefusedError:
                proof["connection"] = "refused"
            except TimeoutError:
                if os.name == "nt":
                    # Docker Desktop on Windows can time out rather than
                    # refuse an unpublished port. Timeout alone proves nothing.
                    output = subprocess.check_output(["netstat", "-ano"], text=True, timeout=3)
                    tcp = windows_tcp_observation(output, port)
                    if not any(row[3] == "LISTENING" for row in tcp["port_rows"]):
                        proof.update(connection="timeout", host="windows", tcp_table=tcp)
            if "connection" in proof:
                # The final inspect supplies BOTH the exact stopped identity
                # and live publication/PID proof, after the host observation.
                info = self.inspect_id(identity["id"])
                stopped = docker_stop_proof(info, identity, self.name, node, self.size)
                proof["published_ports"] = docker_unpublished_ports(info)
                validate_docker_port_proof(proof, port)
                verified_ns = observer_ns()
                print(json.dumps({"marker": "docker_port_closed", "project": self.name,
                                  "node": node, "proof": proof, "verified_ns": verified_ns}), flush=True)
                return proof, info, stopped, verified_ns
            time.sleep(.1)
        raise VerificationError("Docker stopped port not confirmed closed")

    def port_closed(self, node, identity):
        proof, _, _, _ = self._verified_stopped_port(node, identity)
        return proof

    def hard_kill(self, node, before):
        identity = self.live_identity(node)
        # Resolve the full owned container ID before arming the writers.
        # Avoid a second Compose service lookup on the dispatch path.
        command = ["docker", "kill", "--signal", "SIGKILL", identity["id"]]
        result = before()
        killed = subprocess.run(command, cwd=ROOT, env=self.base.env,
                                capture_output=True, text=True, timeout=15, check=True)
        returned = observer_ns()
        port_proof, info, stopped, verified_ns = self._verified_stopped_port(node, identity)
        self.stopped[node] = stopped
        if killed.stderr:
            print(killed.stderr, flush=True)
        return {**result, "return_ns": returned, "stop_ns": verified_ns,
                "method": "Docker SIGKILL", "exit_code": info["State"]["ExitCode"],
                "exit_verified": True, "port_closed": True, "port_proof": port_proof,
                "identity_before": identity, "identity_stopped": stopped,
                "finished_at": info["State"]["FinishedAt"], "oom_killed": info["State"]["OOMKilled"]}

    def assert_down(self, node):
        self.port_closed(node, self.stopped[node])

    def restart_owned(self, node, crash):
        self.assert_down(node)
        identity = self.stopped[node]
        require(crash["identity_stopped"] == identity, "wrong Docker restart target")
        require(self.command("ps", "-a", "-q", node) == identity["id"],
                "Compose service no longer identifies stopped container")
        self.command("start", node)
        restarted = docker_restart_proof(self.inspect_id(identity["id"]), identity,
                                         self.name, node, self.size)
        self.owned[node] = restarted
        del self.stopped[node]
        print(json.dumps({"marker": "docker_restart_identity", "project": self.name,
                          "node": node, "previous": identity, "current": restarted}), flush=True)

    def close(self):
        self.base.close()


def docker_cases(mode, condition, repeat):
    require(mode in ("three", "five", "both") and condition in ("control", "crash", "both")
            and integer(repeat, 1) and repeat <= 10, "invalid Docker workload selection")
    sizes = (3, 5) if mode == "both" else (3 if mode == "three" else 5,)
    conditions = ("control", "crash") if condition == "both" else (condition,)
    return [(size, kind, sample) for size in sizes for sample in range(1, repeat+1)
            for kind in conditions]


def docker_trial(size, condition, sample, metadata):
    """Retry only a genuinely missed overlap; never discard evidence."""
    for trial in range(1, 4):
        lab = DockerWorkloadLab(size)
        scenario = WorkloadScenario(lab, condition)
        scenario.trace.emit("docker_trial", project=lab.name, size=size, condition=condition,
                            sample=sample, trial=trial, **metadata)
        lab.preflight()
        try:
            try:
                lab.up()
                asyncio.run(scenario.run())
                require(lab.identities(tuple(lab.members)) == lab.owned,
                        "final Docker ownership mismatch")
            except BaseException as exc:
                scenario.trace.emit("trial_failed", retryable_overlap=isinstance(exc, OverlapMiss),
                                    error=str(exc), trial=trial)
                raise
            finally:
                lab.close()
        except OverlapMiss:
            if trial == 3:
                raise
            continue
        scenario.trace.emit("docker_trial_complete", size=size, condition=condition,
                            sample=sample, trial=trial, verification="PASSED", project=lab.name)
        return


def main(argv=None):
    parser = argparse.ArgumentParser(description="FTB-028 isolated Docker workload verification")
    parser.add_argument("--mode", choices=("three", "five", "both"), default="both")
    parser.add_argument("--condition", choices=("control", "crash", "both"), default="both")
    parser.add_argument("--repeat", type=int, choices=range(1, 11), default=1)
    args = parser.parse_args(argv)
    subprocess.run(["git", "diff", "--quiet"], cwd=ROOT, check=True)
    require(not subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard"],
                                        cwd=ROOT).strip(), "untracked files; stage reviewed source first")
    def read(*cmd):
        return subprocess.check_output(cmd, cwd=ROOT, text=True, timeout=30).strip()
    metadata = {"git_sha": read("git", "rev-parse", "HEAD"),
                "git_tree": read("git", "write-tree"),
                "docker_version": read("docker", "version"),
                "compose_version": read("docker", "compose", "version"),
                "heartbeat_ms": 150, "election_min_ms": 750,
                "election_max_ms": 1500, "rpc_timeout_ms": 300,
                "fault_controls_enabled": False}
    for size, condition, sample in docker_cases(args.mode, args.condition, args.repeat):
        docker_trial(size, condition, sample, metadata)
    require(read("git", "write-tree") == metadata["git_tree"], "candidate tree changed during verification")
    subprocess.run(["git", "diff", "--quiet"], cwd=ROOT, check=True)
    print("All requested FTB-028 Docker checks PASSED", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
