"""FTB-022: real TCP business commands in independent Uvicorn processes.

The only submit endpoint in this file is a loopback test harness. It is
created only by the child test process, never by src.main:app. Real Raft
nodes, SQLite state machines, clocks and production peer RPCs are used.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict
import json
import os
from pathlib import Path
import socket
import sqlite3
import struct
import subprocess
import sys
import time
import uuid

import httpx
import pytest

from src.common.schemas import Command
from src.config import load_config
from src.consensus.proposal import NotLeaderError, ProposalOutcomeUnknown
from src.main import create_app
from src.node import NodeUnavailable
from src.ordering.queue import QueueFullError
from src.replication.recovery import state_digest
from src.replication.storage import SQLiteStore

# Reuse the unchanged live-node test's checked port allocation, convergence
# polling, and per-term leader observation. BusinessCluster owns cleanup
# because a Windows virtual-environment launcher can have a separate PID.
from test_live_node import Cluster, ROOT


def make_test_app():
    app = create_app(load_config())

    @app.get("/_test/identity")
    async def identity():
        return {
            "pid": os.getpid(),
            "parent_pid": os.getppid(),
            "launch_token": os.environ["FTB_TEST_LAUNCH_TOKEN"],
            "node_id": app.state.runtime.config.node_id,
            "members": app.state.runtime.config.cluster_members,
        }

    @app.post("/_test/submit")
    async def submit(body: dict):
        command = Command.model_validate_json(json.dumps(body["command"]), strict=True, extra="forbid")
        try:
            result = await app.state.runtime.submit(command, timeout=body["timeout"])
            return {"kind": "applied", "result": asdict(result)}
        except (NotLeaderError, NodeUnavailable, QueueFullError, ProposalOutcomeUnknown) as error:
            # Test-only observation, not a production HTTP contract.
            return {"kind": type(error).__name__}

    return app


def verified_server_pid(identity, launcher_pid, name, members, token, *, windows):
    """Attest the exact launch, including a Windows venv redirector child."""
    assert identity["node_id"] == name
    assert identity["members"] == members
    assert identity["launch_token"] == token
    pid, parent_pid = identity["pid"], identity["parent_pid"]
    assert type(pid) is int and pid > 0
    assert type(parent_pid) is int and parent_pid > 0
    # On Windows, venv python.exe can redirect to the underlying interpreter.
    # Do not accept an unrelated PID, stale server, or arbitrary descendant.
    assert pid == launcher_pid or (windows and parent_pid == launcher_pid), (
        f"Unowned server: launcher={launcher_pid}, server={pid}, parent={parent_pid}"
    )
    return pid


def listener_pids_from_table(data, port):
    """Decode the IPv4 MIB_TCPTABLE_OWNER_PID (DWORD count, six DWORD rows)."""
    count, = struct.unpack_from("<I", data)
    row = struct.Struct("<6I")
    assert len(data) >= 4 + count * row.size, "Truncated TCP listener table"
    return {
        pid for state, _, local_port, _, _, pid in
        row.iter_unpack(data[4:4 + count * row.size])
        if state == 2 and socket.ntohs(local_port & 0xFFFF) == port
    }


def windows_listening_pids(port):
    """Use the kernel's IPv4 LISTEN table; a connect timeout proves nothing."""
    import ctypes
    from ctypes import wintypes

    get_table = ctypes.WinDLL("iphlpapi").GetExtendedTcpTable
    get_table.argtypes = [
        ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD), wintypes.BOOL,
        wintypes.ULONG, ctypes.c_int, wintypes.ULONG,
    ]
    get_table.restype = wintypes.DWORD
    size = wintypes.DWORD()
    buffer = None
    # TCP_TABLE_OWNER_PID_LISTENER=3, ERROR_INSUFFICIENT_BUFFER=122.
    # The table can grow between the sizing call and the data call.
    for _ in range(5):
        status = get_table(buffer, ctypes.byref(size), False, socket.AF_INET, 3, 0)
        if status == 0 and buffer is not None:
            return listener_pids_from_table(buffer.raw, port)
        if status != 122 or size.value < 4:
            raise OSError(f"GetExtendedTcpTable failed: {status}")
        buffer = ctypes.create_string_buffer(size.value)
    raise RuntimeError("TCP listener table changed too often")


def wait_port_closed(port, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.name == "nt":
            if not windows_listening_pids(port):
                return True
        else:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    pass
            except ConnectionRefusedError:
                return True
            except TimeoutError:
                pass
        time.sleep(0.05)
    return False


class WindowsServerHandle:
    """Hold the verified server's process object, not a potentially reused PID."""

    def __init__(self, pid):
        import ctypes
        from ctypes import wintypes

        self.ctypes = ctypes
        self.kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        api = self.kernel
        api.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        api.OpenProcess.restype = wintypes.HANDLE
        api.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        api.WaitForSingleObject.restype = wintypes.DWORD
        api.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
        api.TerminateProcess.restype = wintypes.BOOL
        api.CloseHandle.argtypes = [wintypes.HANDLE]
        api.CloseHandle.restype = wintypes.BOOL
        # SYNCHRONIZE | PROCESS_TERMINATE; no broad process access.
        self.handle = api.OpenProcess(0x00100001, False, pid)
        if not self.handle:
            raise ctypes.WinError(ctypes.get_last_error())

    def terminate_and_wait(self):
        api = self.kernel
        status = api.WaitForSingleObject(self.handle, 0)
        if status == 0:
            return
        if status != 258:  # WAIT_TIMEOUT: process is still alive.
            raise self.ctypes.WinError(self.ctypes.get_last_error())
        if not api.TerminateProcess(self.handle, 1):
            error = self.ctypes.get_last_error()
            # A concurrent exit is harmless only if the handle is signaled.
            if api.WaitForSingleObject(self.handle, 0) != 0:
                raise self.ctypes.WinError(error)
        if api.WaitForSingleObject(self.handle, 10000) != 0:
            raise RuntimeError("Verified Windows server did not exit")

    def close(self):
        if self.handle:
            if not self.kernel.CloseHandle(self.handle):
                raise self.ctypes.WinError(self.ctypes.get_last_error())
            self.handle = None


class BusinessCluster(Cluster):
    def __init__(self, tmp, size):
        super().__init__(tmp, size)
        self.observed = []
        self.launch_tokens = {}
        self.server_pids = {}
        self.server_handles = {}

    def _identity(self, name):
        response = self.client.get(self.members[name] + "/_test/identity")
        assert response.status_code == 200
        return verified_server_pid(
            response.json(), self.processes[name].pid, name, self.members,
            self.launch_tokens[name], windows=os.name == "nt",
        )

    def _wait_port_closed(self, name, timeout=5):
        port = int(self.members[name].rsplit(":", 1)[1])
        return wait_port_closed(port, timeout)

    @staticmethod
    def _kill_windows_tree(pid):
        # Only call with a live owned Popen PID or a freshly attested server
        # PID. Never terminate all Python processes or a whole image name.
        taskkill = Path(os.environ["SystemRoot"]) / "System32" / "taskkill.exe"
        return subprocess.run(
            [str(taskkill), "/PID", str(pid), "/T", "/F"],
            capture_output=True, text=True, timeout=10,
        )

    def stop(self, name):
        process = self.processes[name]
        server_pid = self.server_pids.get(name)
        if os.name == "nt":
            handle = self.server_handles.get(name)
            if handle is not None:
                # Kill the attested actual server, not just the venv launcher.
                # The held process handle remains bound even across PID reuse.
                handle.terminate_and_wait()
            elif process.poll() is None:
                # Startup/identity failure: only target our still-live launcher
                # tree. Never try to identify a dead endpoint over HTTP.
                try:
                    result = self._kill_windows_tree(process.pid)
                except (OSError, subprocess.TimeoutExpired):
                    result = None
                if (result is None or result.returncode != 0) and process.poll() is None:
                    process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        else:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        assert process.poll() is not None
        assert self._wait_port_closed(name), f"{name} still has a TCP listener after stop"
        handle = self.server_handles.pop(name, None)
        if handle is not None:
            handle.close()
        del self.processes[name]
        self.launch_tokens.pop(name)
        self.server_pids.pop(name, None)
        print(f"stopped node={name} launcher_pid={process.pid} "
              f"server_pid={server_pid} exit={process.returncode} port_closed=True", flush=True)

    def close(self):
        # Do not pre-terminate launchers using Cluster.close(): that can
        # prevent Windows from identifying the still-running process tree.
        errors = []
        try:
            for name in list(self.processes):
                try:
                    self.stop(name)
                except Exception as exc:
                    errors.append(exc)
        finally:
            for handle in self.server_handles.values():
                try:
                    handle.close()
                except Exception as exc:
                    errors.append(exc)
            self.server_handles.clear()
            self.client.close()
        if errors:
            raise ExceptionGroup("Business cluster cleanup failed", errors)

    def start(self, name):
        assert name not in self.processes
        port = int(self.members[name].rsplit(":", 1)[1])
        if name not in self.started:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                if os.name == "nt":
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                probe.bind(("127.0.0.1", port))
        env = os.environ.copy()
        token = uuid.uuid4().hex
        env.update(FTB_TEST_LAUNCH_TOKEN=token, NODE_ID=name, CLUSTER_MEMBERS=json.dumps(self.members),
                   DB_PATH=str(self.db_path(name)), HEARTBEAT_INTERVAL_MS="150",
                   ELECTION_TIMEOUT_MIN_MS="900", ELECTION_TIMEOUT_MAX_MS="1800",
                   RPC_TIMEOUT_MS="300", PYTHONUNBUFFERED="1")
        # Uvicorn imports the harness factory from this test directory.
        with self.logfile(name).open("ab") as output:
            self.processes[name] = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "test_live_proposals:make_test_app",
                 "--factory", "--app-dir", str(Path(__file__).resolve().parent),
                 "--host", "127.0.0.1", "--port", str(port), "--workers", "1",
                 "--no-access-log"],
                cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT,
            )
        self.launch_tokens[name] = token
        self.started.add(name)

    def verify_identities(self):
        pids = set()
        for name, process in self.processes.items():
            assert process.poll() is None
            pid = self._identity(name)
            previous = self.server_pids.setdefault(name, pid)
            assert previous == pid, f"Server PID changed without restart: {name}"
            if os.name == "nt" and name not in self.server_handles:
                port = int(self.members[name].rsplit(":", 1)[1])
                assert pid in windows_listening_pids(port), "Identity does not own its TCP listener"
                self.server_handles[name] = WindowsServerHandle(pid)
            assert pid not in pids, "Two node endpoints report the same server process"
            pids.add(pid)
        assert len(pids) == len(self.processes)

    def submit(self, name, command, timeout=3.0):
        start = time.monotonic()
        with httpx.Client(trust_env=False, timeout=timeout + 3) as client:
            response = client.post(self.members[name] + "/_test/submit",
                                   json={"command": command, "timeout": timeout})
        assert response.status_code == 200, response.text
        value = response.json()
        result = value.get("result", {})
        print(f"node={name} request={command['payload']['request_id']} "
              f"kind={value['kind']} result={result.get('outcome_code')} "
              f"index={result.get('log_index')} term={result.get('log_term')} "
              f"observer_latency={time.monotonic()-start:.3f}s", flush=True)
        if value["kind"] == "applied":
            assert result["request_id"] == command["payload"]["request_id"]
            self.observed.append((command, result))
        return value

    def applied(self, name, command, expected):
        result = self.submit(name, command)
        assert result["kind"] == "applied", result
        assert result["result"]["outcome_code"] == expected
        return result["result"]

    def snapshot(self, name):
        with closing(sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            snapshot = SQLiteStore(db).load()
            db.rollback()
            return snapshot

    def evidence(self, statuses, previous=(), expected_bookings=None):
        self.verify_identities()
        prefixes, digests, bookings, durable_results = [], [], [], []
        for name, status in statuses.items():
            with closing(sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
                db.execute("BEGIN")
                store = SQLiteStore(db)
                snap = store.load()
                assert snap.last_applied == snap.commit_index == status.commit_index
                assert snap.current_term == status.term
                assert store.load_clock() >= status.lamport
                prefix = tuple(db.execute(
                    "SELECT log_index,term,command_json FROM raft_log "
                    "WHERE log_index<=? ORDER BY log_index", (snap.commit_index,)
                ).fetchall())
                assert [x[0] for x in prefix] == list(range(1, snap.commit_index + 1))
                assert prefix[:len(previous)] == previous
                for index, term, raw in prefix:
                    command = json.loads(raw)
                    if command["type"] != "NOOP":
                        key = command["ordering_key"]
                        assert key["request_id"] == command["payload"]["request_id"]
                        assert key["node_id"] in self.members
                        assert key["logical_timestamp"] > 0
                prefixes.append(prefix)
                digests.append(state_digest(db))
                bookings.append(db.execute(
                    "SELECT event_id,seat_id,request_id FROM bookings ORDER BY seat_id"
                ).fetchall())
                durable_results.append(db.execute(
                    "SELECT request_id,outcome_code,applied_index FROM request_results ORDER BY request_id"
                ).fetchall())
                db.rollback()
        assert all(p == prefixes[0] for p in prefixes)
        assert len(set(digests)) == 1
        assert all(b == bookings[0] for b in bookings)
        assert all(r == durable_results[0] for r in durable_results)
        for command, result in self.observed:
            index = result["log_index"]
            assert 1 <= index <= len(prefixes[0])
            stored_index, stored_term, raw = prefixes[0][index - 1]
            stored = json.loads(raw)
            assert (stored_index, stored_term) == (index, result["log_term"])
            assert stored["type"] == command["type"] and stored["payload"] == command["payload"]
            if command["type"] == "BOOK" and result["outcome_code"] != "ID_REUSE":
                assert (result["request_id"], result["outcome_code"],
                        result["original_applied_index"]) in durable_results[0]
        assert len({row[:2] for row in bookings[0]}) == len(bookings[0])
        if expected_bookings is not None:
            assert len(bookings[0]) == expected_bookings, bookings[0]
        print(f"durable evidence nodes={sorted(statuses)} applied={len(prefixes[0])} "
              f"digest={digests[0]} bookings={bookings[0]} request_results={durable_results[0]}",
              flush=True)
        return prefixes[0]

    def prove_stopped(self, name):
        assert name not in self.processes
        with pytest.raises(httpx.RequestError):
            self.client.get(self.members[name] + "/cluster/status")

    def minority(self, name, command):
        # Called only after enough original members are confirmed stopped.
        before = self.snapshot(name)
        assert len(self.processes) < len(self.members) // 2 + 1
        reply = self.submit(name, command, timeout=0.8)
        assert reply["kind"] in {
            "ProposalOutcomeUnknown", "NotLeaderError", "NodeUnavailable", "QueueFullError",
        }, reply
        read = self.submit(name, read_seats("minority-read"), timeout=0.8)
        assert read["kind"] in {
            "ProposalOutcomeUnknown", "NotLeaderError", "NodeUnavailable", "QueueFullError",
        }, read
        after = self.snapshot(name)
        assert after.commit_index == before.commit_index
        assert after.last_applied == before.last_applied
        with closing(sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
            assert db.execute("SELECT COUNT(*) FROM request_results WHERE request_id=?",
                              (command["payload"]["request_id"],)).fetchone() == (0,)
            assert db.execute("SELECT COUNT(*) FROM bookings WHERE request_id=?",
                              (command["payload"]["request_id"],)).fetchone() == (0,)
        print(f"minority barrier active={sorted(self.processes)} "
              f"commit={before.commit_index}->{after.commit_index} "
              f"tail={before.last_log_index}->{after.last_log_index}", flush=True)


def book(rid, seat):
    return {"type": "BOOK", "payload": {
        "request_id": rid, "client_id": "tcp-client", "event_id": "event-1", "seat_id": seat,
    }}


def read_seats(rid):
    return {"type": "READ_SEATS", "payload": {"request_id": rid, "event_id": "event-1"}}


def read_request(rid, target):
    return {"type": "READ_REQUEST", "payload": {"request_id": rid, "target_request_id": target}}


def launch(cluster):
    start = time.monotonic()
    for name in cluster.members:
        cluster.start(name)
    leader, statuses = cluster.wait_converged()
    print(f"initial leader={leader.node_id} term={leader.term} "
          f"stable_convergence={time.monotonic()-start:.3f}s", flush=True)
    cluster.verify_identities()
    return leader, statuses


@pytest.mark.parametrize(
    "windows,changes,accepted",
    [
        (False, {}, True),
        (True, {}, True),
        (True, {"pid": 200, "parent_pid": 100}, True),
        (False, {"pid": 200, "parent_pid": 100}, False),
        (True, {"pid": 200, "parent_pid": 99}, False),
        (True, {"launch_token": "previous-launch"}, False),
        (True, {"node_id": "node2"}, False),
        (True, {"members": {"node1": "http://127.0.0.1:8001"}}, False),
        (True, {"pid": True, "parent_pid": 100}, False),
    ],
    ids=["linux-direct", "windows-direct", "windows-redirector", "linux-unrelated-child",
         "windows-wrong-parent", "stale-launch", "wrong-node", "wrong-membership", "invalid-pid"],
)
def test_identity_contract(windows, changes, accepted):
    members = {"node1": "http://127.0.0.1:8001", "node2": "http://127.0.0.1:8002"}
    identity = {"pid": 100, "parent_pid": 42, "launch_token": "fresh",
                "node_id": "node1", "members": members}
    identity.update(changes)
    if accepted:
        assert verified_server_pid(identity, 100, "node1", members, "fresh", windows=windows) == identity["pid"]
    else:
        with pytest.raises(AssertionError):
            verified_server_pid(identity, 100, "node1", members, "fresh", windows=windows)



def test_listener_table_decodes_network_order_and_ignores_other_rows():
    port = 45678
    rows = [
        (2, 0, socket.htons(port), 0, 0, 123),
        (2, 0, socket.htons(port), 0, 0, 456),
        (5, 0, socket.htons(port), 0, 0, 789),
        (2, 0, socket.htons(port + 1), 0, 0, 999),
    ]
    data = struct.pack("<I", len(rows)) + b"".join(struct.pack("<6I", *r) for r in rows)
    assert listener_pids_from_table(data, port) == {123, 456}
    assert listener_pids_from_table(data, port - 1) == set()


def test_listener_table_rejects_truncated_snapshot():
    with pytest.raises(AssertionError, match="Truncated"):
        listener_pids_from_table(struct.pack("<I", 1), 45678)


def test_port_closed_probe_uses_real_listener():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        if os.name == "nt":
            assert os.getpid() in windows_listening_pids(port)
        assert not wait_port_closed(port, timeout=0.2)
    assert wait_port_closed(port)


@pytest.mark.skipif(os.name != "nt", reason="Requires real Windows process handles")
def test_windows_process_handle_terminates_owned_process():
    # Base Python avoids a second redirector for this narrow OS-level check.
    process = subprocess.Popen([sys._base_executable, "-c", "import time; time.sleep(60)"])
    handle = None
    try:
        handle = WindowsServerHandle(process.pid)
        handle.terminate_and_wait()
        assert process.wait(timeout=5) == 1
        handle.terminate_and_wait()  # Repeated calls must accept an exited handle.
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
        if handle is not None:
            handle.close()


def test_ps38_ps39_ps40_ps41_ps42_three_node_business_tcp(tmp_path):
    cluster = BusinessCluster(tmp_path, 3)
    try:
        leader, statuses = launch(cluster)
        name = leader.node_id
        follower = next(n for n in cluster.members if n != name)
        assert cluster.submit(follower, book("follower", "A02"))["kind"] == "NotLeaderError"

        commands = [book("race-a", "A01"), book("race-b", "A01"), book("race-a", "A01")]
        with ThreadPoolExecutor(max_workers=len(commands)) as pool:
            calls = [pool.submit(cluster.submit, name, command) for command in commands]
            replies = [call.result(timeout=8) for call in calls]
        assert all(r["kind"] == "applied" for r in replies)
        a, b, retry = [r["result"] for r in replies]
        assert {a["outcome_code"], b["outcome_code"]} == {"CONFIRMED", "SEAT_ALREADY_BOOKED"}
        assert retry["outcome_code"] == a["outcome_code"]
        original, repeated = sorted((a, retry), key=lambda r: r["log_index"])
        assert repeated["replayed"] and repeated["original_applied_index"] == original["log_index"]
        assert repeated["result_data"] == original["result_data"]
        assert len({r["result"]["log_index"] for r in replies}) == 3
        winner = a if a["outcome_code"] == "CONFIRMED" else b
        read = cluster.applied(name, read_seats("healthy-read"), "OK")
        assert read["result_data"]["seats"][0] == {"seat_id": "A01", "available": False}
        lookup = cluster.applied(name, read_request("healthy-lookup", winner["request_id"]), "CONFIRMED")
        assert lookup["result_data"]["request_id"] == winner["request_id"]
        leader, statuses = cluster.wait_converged(min_commit=lookup["log_index"])
        prefix = cluster.evidence(statuses, expected_bookings=1)

        # Lose the committed leader, not a hypothetical replica.
        start = time.monotonic()
        cluster.stop(name)
        cluster.prove_stopped(name)
        new, statuses = cluster.wait_converged(min_term=leader.term + 1, min_commit=len(prefix) + 1)
        assert new.node_id != name
        print(f"stop/failover stable={time.monotonic()-start:.3f}s "
              f"old={name} new={new.node_id} term={new.term}", flush=True)
        lookup = cluster.applied(new.node_id, read_request("post-failover", winner["request_id"]), "CONFIRMED")
        second = cluster.applied(new.node_id, book("after-failover", "A02"), "CONFIRMED")
        _, statuses = cluster.wait_converged(min_commit=second["log_index"])
        prefix = cluster.evidence(statuses, prefix, expected_bookings=2)
        start = time.monotonic()
        cluster.start(name)
        leader, statuses = cluster.wait_converged(min_commit=len(prefix))
        prefix = cluster.evidence(statuses, prefix, expected_bookings=2)
        print(f"old leader restart/catch-up stable={time.monotonic()-start:.3f}s", flush=True)

        # Make an isolated old leader; confirm process-stop barriers first.
        isolated = leader.node_id
        stopped = [n for n in cluster.members if n != isolated]
        for peer in stopped:
            cluster.stop(peer)
            cluster.prove_stopped(peer)
        unknown = book("retry-after-isolation", "A03")
        cluster.minority(isolated, unknown)

        # Heal one peer to restore real majority, then retry the exact ID.
        start = time.monotonic()
        cluster.start(stopped[0])
        leader, _ = cluster.wait_converged(min_commit=len(prefix))
        result = cluster.applied(leader.node_id, unknown, "CONFIRMED")
        cluster.start(stopped[1])
        _, statuses = cluster.wait_converged(min_commit=result["log_index"])
        cluster.evidence(statuses, prefix, expected_bookings=3)
        print(f"majority heal and retry stable={time.monotonic()-start:.3f}s", flush=True)
    except BaseException as exc:
        exc.add_note(cluster.diagnostic())
        raise
    finally:
        cluster.close()


def test_ps43_five_node_majority_then_minority_and_heal(tmp_path):
    cluster = BusinessCluster(tmp_path, 5)
    try:
        leader, statuses = launch(cluster)
        prefix = cluster.evidence(statuses, expected_bookings=0)
        name = leader.node_id
        followers = [n for n in cluster.members if n != name]
        for peer in followers[:2]:
            cluster.stop(peer)
            cluster.prove_stopped(peer)
        assert len(cluster.processes) == 3
        leader, _ = cluster.wait_converged(min_commit=len(prefix))
        result = cluster.applied(leader.node_id, book("three-of-five", "A01"), "CONFIRMED")
        read = cluster.applied(leader.node_id, read_seats("three-read"), "OK")
        assert read["result_data"]["seats"][0]["available"] is False
        leader, statuses = cluster.wait_converged(min_commit=read["log_index"])
        prefix = cluster.evidence(statuses, prefix, expected_bookings=1)

        # Remove one more follower while keeping the current leader alive.
        peer = next(n for n in cluster.processes if n != leader.node_id)
        cluster.stop(peer)
        cluster.prove_stopped(peer)
        assert len(cluster.processes) == 2
        unknown = book("two-of-five", "A02")
        cluster.minority(leader.node_id, unknown)

        start = time.monotonic()
        for member in cluster.members:
            if member not in cluster.processes:
                cluster.start(member)
        leader, _ = cluster.wait_converged(min_commit=len(prefix))
        result = cluster.applied(leader.node_id, unknown, "CONFIRMED")
        _, statuses = cluster.wait_converged(min_commit=result["log_index"])
        cluster.evidence(statuses, prefix, expected_bookings=2)
        print(f"five-node heal/retry stable={time.monotonic()-start:.3f}s", flush=True)
    except BaseException as exc:
        exc.add_note(cluster.diagnostic())
        raise
    finally:
        cluster.close()
