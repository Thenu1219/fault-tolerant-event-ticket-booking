"""Real TCP/Uvicorn cluster, separate processes and file-backed SQLite DBs.

No Docker dependency for pytest. Docker acceptance is a separate required
verification. The three-node test stops the observed leader, checks a new
committed NOOP, and rejoins its original DB. No client booking API is used.
"""

import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time

import httpx
import pytest

from src.common.schemas import NodeStatus
from src.replication.recovery import state_digest
from src.replication.storage import SQLiteStore


ROOT = Path(__file__).resolve().parents[2]


def reserve_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sockets.append(sock)
            if os.name == "nt":
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            sock.bind(("127.0.0.1", 0))
            sock.listen()
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


class Cluster:
    def __init__(self, tmp, size):
        self.tmp = tmp
        self.members = {f"node{i+1}": f"http://127.0.0.1:{port}"
                        for i, port in enumerate(reserve_ports(size))}
        self.processes = {}
        self.started = set()
        self.client = httpx.Client(trust_env=False, timeout=0.6)
        self.leaders_by_term = {}

    def db_path(self, name):
        return self.tmp / f"{name}.sqlite3"

    def logfile(self, name):
        return self.tmp / f"{name}.log"

    def start(self, name):
        assert name not in self.processes
        # Collision detection before spawn; Uvicorn's exit is also checked
        # while polling, so a different process cannot stand in for a node.
        port = int(self.members[name].rsplit(":", 1)[1])
        # On restart, existing TCP TIME_WAIT sockets can reject an exclusive
        # probe even though Uvicorn can bind the same listening address.
        if name not in self.started:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
                if os.name == "nt":
                    probe.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
                probe.bind(("127.0.0.1", port))
        env = os.environ.copy()
        env.update(NODE_ID=name, CLUSTER_MEMBERS=json.dumps(self.members),
                   DB_PATH=str(self.db_path(name)), HEARTBEAT_INTERVAL_MS="150",
                   ELECTION_TIMEOUT_MIN_MS="900", ELECTION_TIMEOUT_MAX_MS="1800",
                   RPC_TIMEOUT_MS="300", PYTHONUNBUFFERED="1")
        with self.logfile(name).open("ab") as output:
            self.processes[name] = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "src.main:app", "--host", "127.0.0.1",
                 "--port", str(port), "--workers", "1", "--no-access-log"],
                cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT,
            )

        self.started.add(name)

    def stop(self, name):
        process = self.processes[name]
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        else:
            process.wait()
        del self.processes[name]

    def close(self):
        # Signal all remaining processes first, then wait for all of them.
        try:
            for process in self.processes.values():
                if process.poll() is None:
                    process.terminate()
            for name in list(self.processes):
                self.stop(name)
        finally:
            self.client.close()

    def diagnostic(self):
        return "\n".join(f"--- {name} ---\n{self.logfile(name).read_text(errors='replace')[-5000:]}"
                         for name in self.members if self.logfile(name).exists())

    def wait_converged(self, *, min_term=1, min_commit=1, timeout=30):
        deadline = time.monotonic() + timeout
        stable_since = None
        stable_key = None
        last = {}
        while time.monotonic() < deadline:
            statuses = {}
            for name, process in self.processes.items():
                assert process.poll() is None, f"{name} exited ({process.returncode})"
                try:
                    response = self.client.get(self.members[name] + "/cluster/status")
                except httpx.RequestError:
                    continue
                if response.status_code != 200:
                    continue
                status = NodeStatus.model_validate_json(response.content, strict=True, extra="forbid")
                assert status.node_id == name
                if status.role.value == "LEADER":
                    previous = self.leaders_by_term.setdefault(status.term, name)
                    assert previous == name, f"Observed two leaders in term {status.term}"
                statuses[name] = status
            last = statuses
            elected = [s for s in statuses.values() if s.role.value == "LEADER"]
            if len(statuses) == len(self.processes) and len(elected) == 1:
                leader = elected[0]
                if (leader.term >= min_term and leader.commit_index >= min_commit and
                    all(s.lamport > 0 and s.term == leader.term and s.leader_id == leader.node_id and
                        s.last_applied == s.commit_index == s.last_log_index == leader.commit_index and
                        (s.node_id == leader.node_id or s.role.value == "FOLLOWER")
                        for s in statuses.values())):
                    key = leader.node_id, leader.term, leader.commit_index
                    if key != stable_key:
                        stable_key, stable_since = key, time.monotonic()
                    elif time.monotonic() - stable_since >= 1.9:
                        return leader, statuses
                else:
                    stable_key, stable_since = None, None
            else:
                stable_key, stable_since = None, None
            time.sleep(0.12)
        pytest.fail(f"Cluster did not converge before deadline; last status: {last}")

    def verify_prefix(self, statuses, previous=()):
        all_rows, digests = [], []
        for name, status in statuses.items():
            db = sqlite3.connect(self.db_path(name).as_uri() + "?mode=ro", uri=True)
            try:
                db.execute("BEGIN")
                snapshot = SQLiteStore(db).load()
                assert snapshot.commit_index == snapshot.last_applied == status.commit_index
                assert snapshot.current_term == status.term
                assert SQLiteStore(db).load_clock() >= status.lamport
                rows = db.execute("SELECT log_index,term,command_json FROM raft_log WHERE log_index <= ? ORDER BY log_index", (snapshot.commit_index,)).fetchall()
                assert [r[0] for r in rows] == list(range(1, snapshot.commit_index + 1))
                assert tuple(rows[:len(previous)]) == tuple(previous)
                assert rows[-1][1] == status.term
                assert all(json.loads(row[2])["type"] == "NOOP" for row in rows)
                assert len({row[1] for row in rows}) == len(rows)  # one start NOOP per committed term
                all_rows.append(rows)
                digests.append(state_digest(db))
                db.rollback()
            finally:
                db.close()
        assert all(rows == all_rows[0] for rows in all_rows)
        assert len(set(digests)) == 1
        return tuple(all_rows[0])


@pytest.mark.parametrize("size", [3, 5])
def test_ln21_ln22_ln23_ln24_real_tcp_cluster(tmp_path, size):
    # If local listeners are forbidden, this test fails clearly instead of
    # silently marking actual network integration as passed.
    cluster = Cluster(tmp_path, size)
    try:
        for name in cluster.members:
            cluster.start(name)
        leader, statuses = cluster.wait_converged()
        prefix = cluster.verify_prefix(statuses)
        if size == 3:
            name = leader.node_id
            print(f"Initial leader={name}, term={leader.term}, committed={leader.commit_index}")
            start = time.monotonic()
            cluster.stop(name)
            # The stopped endpoint must actually be unreachable.
            with pytest.raises(httpx.RequestError):
                cluster.client.get(cluster.members[name] + "/cluster/status")
            new, statuses = cluster.wait_converged(min_term=leader.term + 1, min_commit=leader.commit_index + 1)
            assert new.node_id != name
            prefix = cluster.verify_prefix(statuses, prefix)
            print(f"Replacement leader={new.node_id}, term={new.term}, committed={new.commit_index}, elapsed={time.monotonic()-start:.3f}s (stable observation)")
            start = time.monotonic()
            cluster.start(name)
            final, statuses = cluster.wait_converged(min_term=new.term, min_commit=new.commit_index)
            cluster.verify_prefix(statuses, prefix)
            assert name in statuses
            print(f"Restart converged term={final.term}, committed={final.commit_index}, elapsed={time.monotonic()-start:.3f}s (stable observation)")
        else:
            print(f"Five-node smoke leader={leader.node_id}, term={leader.term}, committed={leader.commit_index}")
    except BaseException as exc:
        exc.add_note(cluster.diagnostic())
        raise
    finally:
        cluster.close()
