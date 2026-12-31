"""FTB-030: bounded follower backlog, encoded suffix cost and recovery observations.

No production instrumentation, retries of client operations, or DB writes other
than real public requests. All durations use one host observer's perf counter.
"""
import argparse
from datetime import datetime, timezone
from importlib.metadata import version
import json
import os
import platform
import socket
import subprocess
import sys
import time
from uuid import UUID, uuid4

import httpx

from scripts.verify_live_workload import (
    DockerWorkloadLab, EVENT, SEATS, ROOT, StatusHistory, VerificationError,
    compare_snapshots, fingerprint, integer, latency_summary, observer_ns,
    require, result_body, same, validate_docker_port_proof, windows_tcp_observation,
)
from src.common.schemas import AppendEntries, Command, CommandType, LogEntry, NodeStatus, RpcEnvelope
from src.common.wire_validation import strict_json_object
from src.consensus.append import _validate_append_request
from src.replication.commands import validate_command
from src.ordering.hooks import RpcOrderingHooks

GAPS = (10, 50, 100)
POLL_S = .15
DEADLINE_S = 45
STABLE_S = 1.9
STATUS_TIMEOUT_S = .6
CLIENT_TIMEOUT_S = 5
TIMING_KEYS = ("heartbeat_interval_ms", "election_timeout_min_ms",
               "election_timeout_max_ms", "rpc_timeout_ms")
PACKAGES = ("fastapi", "uvicorn", "httpx", "pydantic", "pytest")
BUSINESS = ("digest", "bookings", "results", "events", "seats")


def select_cases(mode, gap):
    require(type(mode) is str and mode in ("three", "five", "both"), "invalid cluster mode")
    require(gap == "all" or (type(gap) is int and gap in GAPS), "invalid target gap")
    sizes = (3, 5) if mode == "both" else (3 if mode == "three" else 5,)
    return [(size, n) for size in sizes for n in (GAPS if gap == "all" else (gap,))]


def elapsed_ms(start_ns, end_ns):
    require(integer(start_ns) and integer(end_ns) and end_ns >= start_ns,
            "invalid or inverted observer timestamps")
    return (end_ns - start_ns) / 1e6


def _uuid4(value):
    try:
        return UUID(value).version == 4 and str(UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


def _command(raw):
    require(set(strict_json_object(raw)) == {"type", "payload", "ordering_key"},
            "invalid persisted command shape")
    command = Command.model_validate_json(raw, strict=True, extra="forbid")
    validate_command(command)
    return command


def _checked_prefix(prefix):
    """Check all observed rows, including their original typed JSON."""
    entries = []
    last_term = 0
    for index, row in enumerate(prefix, 1):
        require(isinstance(row, (list, tuple)) and len(row) == 3
                and integer(row[0], 1) and row[0] == index
                and integer(row[1], 1) and row[1] >= last_term
                and isinstance(row[2], str), "noncontiguous or invalid observed history")
        command = _command(row[2])
        entries.append(LogEntry(index=index, term=row[1], command=command))
        last_term = row[1]
    return entries


def _validate_commands(prefix, expected, members):
    """Map every non-NOOP to a genuine observed operation; never invent rows."""
    seen, invocations, ordering, leaders = set(), set(), {}, {}
    noops = []
    for entry in _checked_prefix(prefix):
        command = entry.command
        if command.type == CommandType.NOOP:
            require(command.ordering_key is None and not command.payload, "invalid NOOP")
            noops.append(entry.index)
            continue
        require(entry.index in expected, "unobserved or unexpected committed command")
        kind, node, payload = expected[entry.index]
        require(command.type.value == kind and same(command.payload, payload),
                "committed command differs from observed operation")
        key = command.ordering_key
        require(key is not None and key.node_id == node and node in members
                and key.request_id == payload["request_id"]
                and integer(key.logical_timestamp, 1), "invalid observed ordering key")
        require(key.request_id not in invocations, "duplicate committed invocation")
        invocations.add(key.request_id)
        order = (key.logical_timestamp, node, key.request_id)
        require(entry.term not in ordering or order > ordering[entry.term],
                "ordering key regressed within term")
        require(leaders.setdefault(entry.term, node) == node, "conflicting committed leaders")
        ordering[entry.term] = order
        seen.add(entry.index)
    require(seen == set(expected), "observed operation absent from durable history")
    return noops


def _seeds(snapshot):
    require(same(snapshot["events"], [[EVENT, "Demo Event"]])
            and same(snapshot["seats"], [[EVENT, seat] for seat in SEATS]),
            "seed event or seat catalogue changed")


def validate_initial(snap):
    compare_snapshots([snap], snap["applied"])
    _seeds(snap)
    require(not snap["bookings"] and not snap["results"], "cluster not fresh")
    _validate_commands(snap["prefix"], {}, ())


def _obs(observation, status, members):
    require(type(observation) is dict and type(observation.get("status")) is int
            and observation["status"] == status and observation.get("node") in members
            and type(observation.get("body")) is dict, "failed or unknown client operation")
    elapsed_ms(observation.get("start_ns"), observation.get("end_ns"))
    return observation["body"]


def _read(observation, previous, members, *, booked):
    body = _obs(observation, 200, members)
    index, invocation = body.get("applied_index"), body.get("invocation_id")
    require(integer(index, 1) and index > previous and _uuid4(invocation),
            "invalid read index or invocation")
    require(same(body, {"event_id": EVENT, "outcome": "OK", "applied_index": index,
                        "invocation_id": invocation, "seats": [
                            {"seat_id": seat, "available": not (booked and seat == "A01")}
                            for seat in SEATS]}), "unexpected seat availability/read outcome")
    return index, ("READ_SEATS", observation["node"], {"request_id": invocation, "event_id": EVENT})


def validate_marker(initial, marked, availability, booking, marker, members):
    validate_initial(initial)
    compare_snapshots([marked], marked["applied"], initial["prefix"])
    _seeds(marked)
    read_index, read = _read(availability, initial["applied"], members, booked=False)
    body = _obs(booking, 201, members)
    elapsed_ms(availability["end_ns"], booking["start_ns"])
    idx = body.get("applied_index")
    rid = marker["request_id"]
    require(integer(idx, 1) and idx > read_index and same(body, {
        **result_body(rid, "CONFIRMED"), "applied_index": idx,
        "original_applied_index": idx, "replayed": False,
    }), "marker booking not definitively confirmed")
    require(type(rid) is str and bool(rid) and type(marker["client_id"]) is str
            and bool(marker["client_id"]) and same(marker, {"request_id": rid, "client_id": marker["client_id"],
                          "event_id": EVENT, "seat_id": "A01"}), "invalid marker payload")
    require(same(marked["bookings"], [[rid, EVENT, "A01", marker["client_id"], rid]]),
            "marker booking missing or extra booking effect")
    require(len(marked["results"]) == 1, "marker request result missing or duplicated")
    row = marked["results"][0]
    require(len(row) == 5 and same([row[0], row[1], row[2], row[4]],
            [rid, fingerprint(marker), "CONFIRMED", idx])
            and same(strict_json_object(row[3]), result_body(rid, "CONFIRMED")),
            "durable marker request result differs")
    expected = {read_index: read, idx: ("BOOK", booking["node"], marker)}
    _validate_commands(marked["prefix"], expected, members)
    return expected


def validate_gap(before, majority_after, read_results, target_gap, expected, members):
    """Verify actual gap, committed read identities, and unchanged business state.

    Extra valid NOOPs are exposed as incomparable rather than treated as reads.
    """
    require(type(target_gap) is int and target_gap in GAPS
            and len(read_results) == target_gap, "incorrect read denominator")
    compare_snapshots([before], before["applied"])
    compare_snapshots([majority_after], majority_after["applied"], before["prefix"])
    _validate_commands(before["prefix"], expected, members)
    require(all(same(before[k], majority_after[k]) for k in BUSINESS),
            "business state changed during ordered reads")
    prior = before["applied"]
    operations = dict(expected)
    seen = {payload["request_id"] for _, _, payload in expected.values()}
    prior_end = None
    for result in read_results:
        if prior_end is not None:
            elapsed_ms(prior_end, result.get("start_ns"))
        index, op = _read(result, prior, members, booked=True)
        invocation = op[2]["request_id"]
        require(invocation not in seen and index not in operations,
                "duplicate observed read invocation/index")
        seen.add(invocation)
        operations[index] = op
        prior = index
        prior_end = result["end_ns"]
    noops = _validate_commands(majority_after["prefix"], operations, members)
    w0, w1 = before["applied"], majority_after["applied"]
    actual = w1 - w0
    extra = [i for i in noops if i > w0]
    require(actual == target_gap + len(extra), "unexplained history gap")
    return {"w0": w0, "w1": w1, "actual_gap": actual, "read_count": len(read_results),
            "extra_noop_indices": extra, "comparable": actual == target_gap}


def validate_recovery(before, majority_after, recovered_snapshots, target_index, size):
    require(type(size) is int and size in (3, 5) and len(recovered_snapshots) == size,
            "incomplete recovered membership")
    require(majority_after["applied"] == target_index and integer(target_index, 1),
            "recovery target does not match majority watermark")
    compare_snapshots([majority_after], target_index, before["prefix"])
    result = compare_snapshots(recovered_snapshots, target_index, majority_after["prefix"])
    require(all(same(result[k], before[k]) and same(result[k], majority_after[k]) for k in BUSINESS),
            "business state or marker changed on recovery")
    return result


def estimate_append_body_bytes(prefix, low, high, term, leader_id, lamport):
    """Offline estimate only: exact serializer, synthetic envelope metadata."""
    require(integer(low) and integer(high) and low <= high <= len(prefix)
            and integer(term, 1) and type(leader_id) is str and bool(leader_id.strip())
            and integer(lamport) and lamport <= RpcOrderingHooks.MAX_RPC_TIMESTAMP,
            "invalid estimate boundary or metadata")
    entries = _checked_prefix(prefix)
    require(high == len(entries) and (not entries or entries[-1].term <= term),
            "estimate requires the observed committed prefix and term")
    prev_term = entries[low-1].term if low else 0
    message_id = "estimate-" + uuid4().hex

    def encode(rows):
        payload = AppendEntries(term=term, leader_id=leader_id, prev_log_index=low,
                                prev_log_term=prev_term, entries=rows, leader_commit=high)
        _validate_append_request(payload)
        env = RpcEnvelope[AppendEntries](message_id=message_id,
                                         sender_id=leader_id, lamport=lamport, payload=payload)
        request = httpx.Request("POST", "http://estimate.invalid/internal/v1/append",
                                json=env.model_dump(mode="json"))
        return len(request.content)

    count = high - low
    suffix, heartbeat = encode(entries[low:high]), encode([])
    return {"kind": "synthetic_encoded_json_body_estimate_not_traffic",
            "entries": count, "suffix_body_bytes": suffix, "heartbeat_body_bytes": heartbeat,
            "body_bytes_per_entry": suffix/count if count else None,
            "incremental_bytes_per_entry": (suffix-heartbeat)/count if count else None,
            "prev_log_index": low, "prev_log_term": prev_term, "leader_commit": high,
            "term": term, "leader_id": leader_id, "lamport": lamport, "message_id": message_id}


def restart_metrics(dispatch, returned, reachable, caught_up, stable):
    # First reachable/caught-up observations are taken only AFTER restart_owned
    # returns. Equality is a measured tick, never synthesized for absence.
    elapsed_ms(dispatch, returned)
    elapsed_ms(returned, reachable)
    elapsed_ms(reachable, caught_up)
    elapsed_ms(caught_up, stable)
    return {"restart_dispatch_ns": dispatch, "restart_return_ns": returned,
            "first_reachable_ns": reachable, "first_caught_up_ns": caught_up,
            "stable_ns": stable, "restart_call_ms": elapsed_ms(dispatch, returned),
            "dispatch_to_first_reachable_ms": elapsed_ms(dispatch, reachable),
            "dispatch_to_first_caught_up_ms": elapsed_ms(dispatch, caught_up),
            "return_to_first_caught_up_ms": elapsed_ms(returned, caught_up),
            "dispatch_to_stable_ms": elapsed_ms(dispatch, stable),
            "caught_up_on_first_reachable_observation": reachable == caught_up,
            "interpretation": "end_to_end_observed_upper_bound_includes_start_and_polling"}


class Evidence:
    def __init__(self, run_id):
        self.run_id = run_id

    def emit(self, marker, **fields):
        print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(), "run_id": self.run_id,
                          "marker": marker, "observer_ns": observer_ns(), **fields},
                         ensure_ascii=True, allow_nan=False), flush=True)


def new_lab(size):
    lab = DockerWorkloadLab(size)
    lab.name = f"ftb030-{size}-{uuid4().hex}"
    lab.base.name = lab.name
    lab.base.compose[3] = lab.name
    return lab


def _read_command(*args, timeout=30):
    return subprocess.check_output(args, cwd=ROOT, text=True, timeout=timeout).strip()


def host_memory_bytes():
    if os.name == "nt":
        return int(_read_command("powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
                                 "(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory"))
    if hasattr(os, "sysconf"):
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    raise VerificationError("host memory observation unavailable")


def metadata():
    subprocess.run(["git", "diff", "--quiet"], cwd=ROOT, check=True)
    require(not _read_command("git", "ls-files", "--others", "--exclude-standard"),
            "stage reviewed source first; untracked files present")
    subprocess.run(["git", "diff", "--cached", "--check"], cwd=ROOT, check=True)
    info = json.loads(_read_command("docker", "info", "--format", "{{json .}}"))
    require(info["OSType"] == "linux", "Linux Docker engine required")
    return {"git_sha": _read_command("git", "rev-parse", "HEAD"),
            "git_tree": _read_command("git", "write-tree"),
            "python": platform.python_version(), "packages": {p: version(p) for p in PACKAGES},
            "host_os": platform.platform(), "host_arch": platform.machine(),
            "host_logical_cpus": os.cpu_count(), "host_memory_bytes": host_memory_bytes(),
            "docker_engine_cpus": info["NCPU"],
            "docker_engine_memory_bytes": info["MemTotal"], "docker_engine_os": info["OSType"],
            "docker_version": _read_command("docker", "version"),
            "compose_version": _read_command("docker", "compose", "version"),
            "status_timeout_s": STATUS_TIMEOUT_S, "client_timeout_s": CLIENT_TIMEOUT_S,
            "poll_sleep_s": POLL_S, "stable_window_s": STABLE_S, "deadline_s": DEADLINE_S}


def _deployment(lab):
    """Read actual rendered service config and resolved settings (no secrets)."""
    rendered = strict_json_object(lab.command("config", "--format", "json"))
    require(set(rendered["services"]) == set(lab.members), "rendered membership differs")
    rows = {}
    code = ("import json,sys,importlib.metadata as m; from src.config import load_config;"
            "c=load_config();print(json.dumps(dict(node_id=c.node_id,cluster_members=c.cluster_members,"
            "timings={k:getattr(c,k) for k in " + repr(TIMING_KEYS) + "},"
            "python=sys.version.split()[0],packages={p:m.version(p) for p in " + repr(PACKAGES) + "})))")
    for node in lab.members:
        service = rendered["services"][node]
        env = service["environment"]
        require(env["NODE_ID"] == node and str(env["FTB_ENABLE_FAULTS"]) == "0",
                "rendered fault settings or node identity differ")
        identity = lab.live_identity(node)
        info = lab.inspect_id(identity["id"])
        settings = strict_json_object(lab.command("exec", "-T", node, "python", "-c", code))
        require(settings["node_id"] == node and settings["cluster_members"] == {n: f"http://{n}:8000" for n in lab.members}
                and all(integer(settings["timings"][k], 1) for k in TIMING_KEYS),
                "resolved configuration differs")
        require(type(info["Image"]) is str and bool(info["Image"]), "missing image identity")
        rows[node] = {"image_id": info["Image"], "configured_image": info["Config"]["Image"],
                      "identity": identity, "fault_controls_enabled": False, **settings}
    first = next(iter(rows.values()))
    require(all(same(row[k], first[k]) for row in rows.values()
                for k in ("image_id", "cluster_members", "timings", "packages", "python")),
            "nodes do not share equivalent image/settings")
    return rows


def _cleanup(lab):
    lab.close()
    require(not lab.command("ps", "-a", "-q"), "owned containers remain after cleanup")
    ports = [int(url.rsplit(":", 1)[1]) for url in lab.members.values()]
    if os.name == "nt":
        deadline = time.monotonic() + 5
        while True:
            tcp = subprocess.check_output(["netstat", "-ano"], text=True, timeout=3)
            observations = [windows_tcp_observation(tcp, port) for port in ports]
            if not any(row[3] == "LISTENING" for proof in observations for row in proof["port_rows"]):
                break
            require(time.monotonic() < deadline, "listener remains after cleanup")
            time.sleep(.1)
    else:
        for port in ports:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=.5):
                    raise VerificationError("listener remains after cleanup")
            except ConnectionRefusedError:
                pass
    return {"owned_containers_removed": True, "listener_ports_checked": ports,
            "named_volumes_retained": True}


def verify_stop(lab, target, leader, identity, proof):
    require(target in lab.members and target != leader and proof["method"] == "Docker SIGKILL"
            and proof["exit_code"] == 137 and proof["exit_verified"] is True
            and proof["port_closed"] is True and proof["oom_killed"] is False
            and same(proof["identity_before"], identity)
            and same(proof["identity_stopped"], identity),
            "follower stop or identity not verified")
    validate_docker_port_proof(proof["port_proof"], int(lab.members[target].rsplit(":", 1)[1]))
    elapsed_ms(proof["return_ns"], proof["stop_ns"])


def verify_restart(lab, node, identity, restarted):
    require(node in lab.members and same(restarted["id"], identity["id"])
            and same(restarted["mounts"], identity["mounts"])
            and restarted["started_at"] != identity["started_at"],
            "restart did not preserve owned container/volume identity")


class RecoveryTrial:
    def __init__(self, lab, gap, trace, client):
        self.lab, self.gap, self.trace, self.client = lab, gap, trace, client
        self.names = tuple(lab.members)
        self.history = StatusHistory(trace)
        self.status_attempts = 0

    def status(self, node):
        self.status_attempts += 1
        try:
            response = self.client.get(self.lab.members[node] + "/cluster/status",
                                       timeout=STATUS_TIMEOUT_S)
            at = observer_ns()
            response.raise_for_status()
        except httpx.HTTPError as exc:
            self.trace.emit("status_unavailable", node=node, error=type(exc).__name__)
            return None
        strict_json_object(response.content)
        status = NodeStatus.model_validate_json(response.content, strict=True,
                                                extra="forbid").model_dump(mode="json")
        require(status["node_id"] == node and
                (status["leader_id"] is None or status["leader_id"] in self.names),
                "unexpected status membership")
        self.history.record(node, status, at)
        return status, at

    def sweep(self, names, visit=None):
        statuses = {}
        for node in names:
            observed = self.status(node)
            if observed is not None:
                statuses[node], at = observed
                if visit is not None:
                    visit(node, statuses[node], at)
        return statuses

    @staticmethod
    def leader(statuses, names, *, quiescent, min_index):
        leaders = [s for s in statuses.values() if s["role"] == "LEADER"]
        if len(statuses) != len(names) or len(leaders) != 1:
            return None
        leader = leaders[0]
        if leader["term"] < 1 or leader["commit_index"] < min_index:
            return None
        if not all(s["term"] == leader["term"] and s["leader_id"] == leader["node_id"]
                   and s["role"] == ("LEADER" if n == leader["node_id"] else "FOLLOWER")
                   for n, s in statuses.items()):
            return None
        if quiescent and not all(s["last_applied"] == s["commit_index"] == s["last_log_index"]
                                == leader["commit_index"] for s in statuses.values()):
            return None
        return leader

    def wait_cluster(self, names, min_index=1, *, stable=True, visit=None):
        deadline = time.monotonic() + DEADLINE_S
        previous, since = None, None
        while time.monotonic() < deadline:
            statuses = self.sweep(names, visit)
            at = observer_ns()
            if time.monotonic() >= deadline:
                break
            leader = self.leader(statuses, names, quiescent=stable, min_index=min_index)
            if leader is not None:
                key = (leader["node_id"], leader["term"], leader["commit_index"])
                if not stable:
                    return leader, statuses, at
                if previous != key:
                    previous, since = key, at
                elif elapsed_ms(since, at) >= STABLE_S * 1000:
                    self.trace.emit("stable", at_ns=at, statuses=statuses)
                    return leader, statuses, at
            else:
                previous, since = None, None
            time.sleep(POLL_S)
        raise VerificationError("bounded cluster observation timed out")

    def checkpoint(self, names, prior=(), min_index=1, *, visit=None):
        leader, statuses, stable_at = self.wait_cluster(names, min_index, visit=visit)
        snaps = [self.lab.workload_snapshot(node) for node in names]
        self.trace.emit("durable_snapshots", names=list(names), snapshots=snaps,
                        reported_watermark=leader["commit_index"])
        snapshot = compare_snapshots(snaps, leader["commit_index"], prior)
        return leader, statuses, stable_at, snapshot, snaps

    def request(self, node, phase, *, marker=None):
        path = "/api/v1/events/event-1/seats" if marker is None else "/api/v1/bookings"
        start = observer_ns()
        try:
            if marker is None:
                response = self.client.get(self.lab.members[node] + path, timeout=CLIENT_TIMEOUT_S)
            else:
                response = self.client.post(self.lab.members[node] + path, json=marker,
                                            timeout=CLIENT_TIMEOUT_S)
            end = observer_ns()
            observed = {"node": node, "status": response.status_code,
                        "start_ns": start, "end_ns": end, "body": strict_json_object(response.content)}
        except (httpx.HTTPError, ValueError) as exc:
            self.trace.emit("client_failed", phase=phase, node=node, start_ns=start,
                            end_ns=observer_ns(), error=type(exc).__name__, attempts=1)
            raise
        self.trace.emit("client_observation", phase=phase, attempts=1, observation=observed)
        return observed

    def run(self):
        leader, _, _, initial, _ = self.checkpoint(self.names)
        validate_initial(initial)
        availability = self.request(leader["node_id"], "before_marker")
        idx, _ = _read(availability, initial["applied"], self.names, booked=False)
        marker = {"request_id": self.trace.run_id + "-marker", "client_id": self.trace.run_id,
                  "event_id": EVENT, "seat_id": "A01"}
        booking = self.request(leader["node_id"], "marker", marker=marker)
        body = _obs(booking, 201, self.names)
        require(integer(body.get("applied_index"), 1) and body["applied_index"] > idx,
                "marker index invalid")
        leader0, statuses0, _, before, _ = self.checkpoint(
            self.names, initial["prefix"], body["applied_index"])
        expected = validate_marker(initial, before, availability, booking, marker, self.names)
        target = next(n for n in self.names if n != leader0["node_id"])
        require(statuses0[target]["role"] == "FOLLOWER", "target not a follower")
        healthy = tuple(n for n in self.names if n != target)
        require(len(healthy) >= len(self.names)//2+1, "majority not available")
        identity = self.lab.live_identity(target)
        sample_start = len(self.history.samples)
        self.trace.emit("follower_selected", node=target, leader=leader0, identity=identity,
                        watermark=before["applied"], marker_request=marker)
        # Last status check before the owned hard kill; no active-write claim.
        current, _, _ = self.wait_cluster(self.names, before["applied"], stable=False)
        require(current["node_id"] == leader0["node_id"] and current["term"] == leader0["term"]
                and current["commit_index"] == before["applied"], "cluster changed before stop")
        proof = self.lab.hard_kill(target, lambda: {"dispatch_ns": observer_ns()})
        verify_stop(self.lab, target, current["node_id"], identity, proof)
        elapsed_ms(proof["dispatch_ns"], proof["return_ns"])
        self.trace.emit("follower_stopped", node=target, stop=proof)
        results = []
        previous = before["applied"]
        for _ in range(self.gap):
            current, _, _ = self.wait_cluster(healthy, previous, stable=False)
            observed = self.request(current["node_id"], "gap_read")
            previous, _ = _read(observed, previous, self.names, booked=True)
            results.append(observed)
        leader1, _, _, majority, _ = self.checkpoint(healthy, before["prefix"], previous)
        gap = validate_gap(before, majority, results, self.gap, expected, self.names)
        self.trace.emit("gap_verified", **gap, leader=leader1,
                        read_latency=latency_summary([elapsed_ms(o["start_ns"], o["end_ns"]) for o in results]))
        costs = estimate_append_body_bytes(majority["prefix"], gap["w0"], gap["w1"],
                                           leader1["term"], leader1["node_id"], leader1["lamport"])
        self.trace.emit("payload_estimate", **costs)
        self.lab.assert_down(target)
        dispatch = observer_ns()
        self.trace.emit("restart_dispatch", node=target, at_ns=dispatch)
        self.lab.restart_owned(target, proof)
        returned = observer_ns()
        restarted = self.lab.live_identity(target)
        verify_restart(self.lab, target, identity, restarted)
        self.trace.emit("restart_return", node=target, at_ns=returned, identity=restarted)
        reachable = caught = None
        count = 0
        attempt_start = self.status_attempts

        def visit(node, status, at):
            nonlocal reachable, caught, count
            count += 1
            if node == target:
                if reachable is None:
                    reachable = at
                    self.trace.emit("first_reachable", node=node, at_ns=at, status=status)
                if caught is None and status["last_applied"] >= gap["w1"]:
                    caught = at
                    self.trace.emit("first_caught_up", node=node, at_ns=at, status=status)

        leader2, _, stable_at, final, snaps = self.checkpoint(
            (target, *healthy), majority["prefix"], gap["w1"], visit=visit)
        validate_recovery(before, majority, snaps, gap["w1"], len(self.names))
        metrics = restart_metrics(dispatch, returned, reachable, caught, stable_at)
        reasons = []
        if not gap["comparable"]:
            reasons.append("extra_NOOP_in_gap")
        if final["applied"] != gap["w1"]:
            reasons.append("extra_NOOP_after_restart")
        observations = [status for _, status in self.history.samples[sample_start:]]
        if (any(s["term"] != leader0["term"] or s["role"] == "CANDIDATE"
                or s["leader_id"] not in (None, leader0["node_id"]) for s in observations)
                or leader1["term"] != leader0["term"] or leader2["term"] != leader0["term"]
                or leader1["node_id"] != leader0["node_id"] or leader2["node_id"] != leader0["node_id"]):
            reasons.append("observed_term_or_leader_change")
        require(self.lab.identities(self.names) == self.lab.owned, "final ownership mismatch")
        return {**gap, "size": len(self.names), "target_gap": self.gap, "target": target,
                "leader_before": leader0, "leader_before_restart": leader1, "leader_final": leader2,
                "observed_terms": sorted({s["term"] for s in observations}),
                "observed_leaders": sorted({s["leader_id"] for s in observations if s["leader_id"]}),
                "final_watermark": final["applied"], "marker_preserved": True,
                "prefix_preserved": True, "durable_digest": final["digest"],
                "read_errors": 0, "read_latency": latency_summary([
                    elapsed_ms(o["start_ns"], o["end_ns"]) for o in results]),
                "payload_estimate": costs, "restart": metrics, "restart_status_success_count": count,
                "restart_status_attempt_count": self.status_attempts - attempt_start,
                "poll_sleep_s": POLL_S, "safety_verified": True,
                "comparable": not reasons, "incomparability_reasons": reasons}


def measure_trial(size, gap, meta, *, lab_factory=new_lab, trial_factory=RecoveryTrial):
    require(type(size) is int and type(gap) is int and (size, gap) in select_cases("both", "all"), "invalid experiment case")
    lab = lab_factory(size)
    trace = Evidence(uuid4().hex)
    trace.emit("recovery_trial", project=lab.name, size=size, target_gap=gap, **meta)
    # Failed preflight has not created anything; do not touch another project.
    try:
        lab.preflight()
    except BaseException as exc:
        trace.emit("trial_failed", phase="preflight", error=type(exc).__name__, detail=str(exc))
        raise
    try:
        lab.up()
        deployment = _deployment(lab)
        trace.emit("deployment", nodes=deployment)
        first = next(iter(deployment.values()))
        require(first["timings"] == dict(zip(TIMING_KEYS, (150, 750, 1500, 300))),
                "resolved timings differ from approved defaults")
        with httpx.Client(trust_env=False, follow_redirects=False,
                          transport=httpx.HTTPTransport(retries=0, trust_env=False)) as client:
            result = trial_factory(lab, gap, trace, client).run()
    except BaseException as exc:
        trace.emit("trial_failed", error=type(exc).__name__, detail=str(exc))
        raise
    finally:
        try:
            cleanup = _cleanup(lab)
            trace.emit("cleanup_verified", **cleanup)
        except BaseException as exc:
            trace.emit("cleanup_failed", error=type(exc).__name__, detail=str(exc))
            raise
    trace.emit("recovery_summary", project=lab.name, git_tree=meta["git_tree"],
               **result, image_id=first["image_id"], timings=first["timings"],
               image_python=first["python"], image_packages=first["packages"],
               cleanup=cleanup, verification="PASSED" if result["comparable"] else "INCOMPARABLE")
    require(result["comparable"], "required trial incomparable; retain safety and timing evidence")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("three", "five", "both"), default="both")
    parser.add_argument("--gap", choices=("10", "50", "100", "all"), default="all")
    args = parser.parse_args(argv)
    meta = metadata()
    cases = select_cases(args.mode, args.gap if args.gap == "all" else int(args.gap))
    for size, gap in cases:
        measure_trial(size, gap, meta)
    require(_read_command("git", "write-tree") == meta["git_tree"],
            "candidate tree changed during measurement")
    subprocess.run(["git", "diff", "--quiet"], cwd=ROOT, check=True)
    require(not _read_command("git", "ls-files", "--others", "--exclude-standard"),
            "untracked source appeared during measurement")
    print(f"All requested FTB-030 recovery cases PASSED ({len(cases)} cases)", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
