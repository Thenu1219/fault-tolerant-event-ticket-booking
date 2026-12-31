"""FTB-028: real public TCP workload; exact owned server hard termination."""

import asyncio
from contextlib import closing
import ctypes
import os
import sqlite3
import subprocess

import pytest

from scripts.verify_live_workload import (
    OverlapMiss, WorkloadScenario, observer_ns, require, snapshot, windows_exit_query,
)
from test_live_faults import Lab
from test_live_proposals import windows_listening_pids
from test_live_node import ROOT


class WorkloadLab(Lab):
    """Reuse existing launcher and verified Windows server handle, not arbitrary PIDs."""

    def workload_snapshot(self, node):
        with closing(sqlite3.connect(self.db_path(node).as_uri()+"?mode=ro", uri=True)) as db:
            return snapshot(db)

    def storage_identity(self, node):
        path = self.db_path(node)
        stat = path.stat()
        return (str(path.resolve()), stat.st_dev, stat.st_ino)

    def hard_kill(self, node, before):
        self.verify_identities()
        process = self.processes[node]
        pid = self._identity(node)
        token = self.launch_tokens[node]
        port = int(self.members[node].rsplit(":", 1)[1])
        identity = [process.pid, pid, token]
        storage = self.storage_identity(node)
        require(process.poll() is None and self.server_pids[node] == pid, "unowned or exited server")
        if os.name == "nt":
            handle = self.server_handles[node]
            require(pid in windows_listening_pids(port)
                    and handle.kernel.WaitForSingleObject(handle.handle, 0) == 258,
                    "verified Windows server is not a live listener")
            with windows_exit_query(handle.kernel, handle.handle, pid) as read_exit:
                proof = before()
                require(process.poll() is None
                        and handle.kernel.WaitForSingleObject(handle.handle, 0) == 258,
                        "armed Windows target exited before termination")
                # Use the existing attested termination handle. The separate
                # query-only handle remains open, even if the process exits.
                if not handle.kernel.TerminateProcess(handle.handle, 1):
                    raise ctypes.WinError(ctypes.get_last_error())
                returned = observer_ns()
                require(handle.kernel.WaitForSingleObject(handle.handle, 10000) == 0,
                        "hard-killed server did not exit")
                exit_code = read_exit()
                require(exit_code == 1, f"unexpected Windows server termination code: {exit_code}")
            process.wait(timeout=10)
            method = "TerminateProcess"
        else:
            require(pid == process.pid, "non-Windows server PID mismatch")
            proof = before()
            require(process.poll() is None, "armed server exited before termination")
            process.kill()
            returned = observer_ns()
            exit_code = process.wait(timeout=10)
            require(exit_code == -9, "server did not exit from SIGKILL")
            method = "SIGKILL"
        require(self._wait_port_closed(node), "hard-killed server still has a listener")
        require(self.storage_identity(node) == storage, "storage identity changed during stop")
        if os.name == "nt":
            self.server_handles[node].close()
            del self.server_handles[node]
        del self.processes[node]
        del self.server_pids[node]
        del self.launch_tokens[node]
        self.prove_stopped(node)
        return {**proof, "return_ns": returned, "stop_ns": observer_ns(),
                "method": method, "exit_code": exit_code, "exit_verified": True,
                "launcher_exit": process.returncode, "port_closed": True,
                "identity_before": identity, "identity_stopped": identity,
                "storage_identity": storage}

    def assert_down(self, node):
        require(node not in self.processes, "old leader was restarted too early")
        require(self._wait_port_closed(node, timeout=1), "old leader listener reopened")
        self.prove_stopped(node)

    def restart_owned(self, node, crash):
        self.assert_down(node)
        require(self.storage_identity(node) == crash["storage_identity"],
                "restart would use different storage")
        self.start(node)
        self.wait_converged(min_term=crash["term"]+1)
        identity = self.identities([node])[node]
        require(identity[2] != crash["identity_before"][2]
                and self.storage_identity(node) == crash["storage_identity"],
                "restart did not preserve storage with a fresh launch identity")
        print(f"restart node={node} identity={identity} storage={self.storage_identity(node)}",
              flush=True)


@pytest.mark.parametrize("size", [3, 5])
def test_aw13_aw14_active_write_tcp(tmp_path, monkeypatch, size):
    monkeypatch.delenv("FTB_ENABLE_FAULTS", raising=False)
    for attempt in range(1, 4):
        run_path = tmp_path / f"trial-{attempt}"
        run_path.mkdir()
        lab = WorkloadLab(run_path, size)
        scenario = WorkloadScenario(lab)
        try:
            scenario.trace.emit("tcp_trial", size=size, trial=attempt, storage=str(run_path),
                                heartbeat_ms=150, election_min_ms=900, election_max_ms=1800,
                                rpc_timeout_ms=300,
                                head=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                                tree=subprocess.check_output(["git", "write-tree"], cwd=ROOT, text=True).strip())
            lab.start_all()
            asyncio.run(scenario.run())
            return
        except OverlapMiss as exc:
            scenario.trace.emit("trial_failed", retryable_overlap=True, error=str(exc))
            if attempt == 3:
                raise
        except BaseException as exc:
            scenario.trace.emit("trial_failed", retryable_overlap=False, error=str(exc))
            exc.add_note(lab.diagnostic())
            raise
        finally:
            try:
                lab.close()
            finally:
                for node in lab.members:
                    logfile = lab.logfile(node)
                    if logfile.exists():
                        print(f"--- {logfile} ---\n{logfile.read_text(errors='replace')}", flush=True)
