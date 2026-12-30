"""Live assembly, recovery and lifecycle safety (LN01-LN04, LN16-LN20)."""

import asyncio
import sqlite3
from contextlib import closing

import httpx
import pytest
from fastapi.testclient import TestClient

from src.common.schemas import Command, CommandType, LogEntry, NodeRole, RequestVote, RpcEnvelope
from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.main import create_app
from src.node import NodeRuntime, NodeUnavailable
from src.ordering.hooks import RpcOrderingHooks
from src.replication.schema import DatabaseIdentity, initialize
from src.replication.storage import SQLiteStore, StorageError


@pytest.fixture
def config(tmp_path):
    return NodeConfig(
        node_id="node1", cluster_members={
            "node1": "http://node1:8000", "node2": "http://node2:8000",
            "node3": "http://node3:8000",
        }, db_path=tmp_path / "db" / "node.sqlite3",
        election_timeout_min_ms=60_000, election_timeout_max_ms=61_000,
    )


def noop(index, term):
    return LogEntry(index=index, term=term, command=Command(type=CommandType.NOOP, payload={}))


def book(index, term, seat):
    return LogEntry(index=index, term=term, command=Command(
        type=CommandType.BOOK, payload={"request_id": f"r{index}", "client_id": "c",
                                        "event_id": "event-1", "seat_id": seat},
    ))


def peer_vote(term=1):
    return RpcEnvelope[RequestVote](message_id="m", sender_id="node2", lamport=0,
        payload=RequestVote(term=term, candidate_id="node2", last_log_index=0, last_log_term=0))


async def until(predicate, timeout=2):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.005)


def assert_disposed(runtime):
    if runtime.client is not None:
        assert runtime.client.is_closed
    if runtime.db is not None:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            runtime.db.execute("SELECT 1")
    if runtime.timers is not None:
        assert runtime.timers.closed
        assert not runtime.timers._tasks
    assert not runtime._handlers and not runtime._callbacks
    assert runtime._supervisor is None or runtime._supervisor.done()


def test_ln01_import_and_unstarted_app(config):
    app = create_app(config)
    client = TestClient(app)  # intentionally no lifespan for the existing liveness contract
    assert not config.db_path.exists()
    assert client.get("/health").json() == {"status": "ok"}
    assert client.get("/cluster/status").status_code == 503
    for name in ("vote", "append"):
        assert client.post(f"/internal/v1/{name}", json={}).status_code == 503
    assert not config.db_path.exists()
    paths = app.openapi()["paths"]
    assert {path for path in paths if path.startswith("/api/v1")} == {
        "/api/v1/events",
        "/api/v1/events/{event_id}/seats",
        "/api/v1/bookings",
        "/api/v1/requests/{request_id}",
    }
    assert not any(path.startswith("/admin/") for path in paths)


def test_ln02_fresh_assembly_and_arm_once(config, monkeypatch):
    arm = ElectionController.arm_election
    calls = []

    async def checked(self):
        assert self._state.available
        assert self._state.role is NodeRole.FOLLOWER
        assert self._storage.load().last_applied == 0
        calls.append(self)
        return await arm(self)

    monkeypatch.setattr(ElectionController, "arm_election", checked)

    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            assert calls == [node.election]
            assert node.election._lock is node.append._lock is node.protocol_lock
            assert node.election._state is node.append._state is node.state
            assert node.election._storage is node.append._storage is node.store
            assert node.store._db is node.machine._db is node.db
            assert node.machine._store._db is node.db
            assert node.election._transport is node.append._transport is node.transport
            assert node.transport._client is node.client
            assert node.election._config is node.append._config is node.config
            assert node.hooks._clock is node.clock and node.clock._store is node.store
            assert node.election._timers is node.timers
            assert node.timers._on_timeout == node._on_timeout
            assert node.timers._on_heartbeat == node._on_heartbeat
            assert len(node.timers._tasks) == 1
            assert node.db.execute("SELECT event_id, name FROM events").fetchall() == [("event-1", "Demo Event")]
            assert node.db.execute("SELECT COUNT(*) FROM seats").fetchone() == (100,)
            assert node.db.execute("PRAGMA foreign_keys").fetchone() == (1,)
            assert node.db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert node.db.execute("PRAGMA synchronous").fetchone() == (2,)
            assert not node.db.in_transaction
            status = await node.status()
            assert status.node_id == "node1" and status.term == status.lamport == 0
            assert status.leader_id is None and status.role is NodeRole.FOLLOWER
        finally:
            await node.stop()
            await node.stop()
        assert_disposed(node)
    asyncio.run(run())


def test_ln03_replay_before_arm_preserves_suffix(config, monkeypatch):
    config.db_path.parent.mkdir()
    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db, identity=DatabaseIdentity.from_members(config.node_id, config.cluster_members))
        store = SQLiteStore(db)
        store.persist_term_vote(3, "node2")
        assert store.append_or_replace(0, 0, [book(1, 2, "A01"), noop(2, 3), book(3, 3, "A02")])
        store.persist_commit(2)
        store.persist_clock(57)
    arm = ElectionController.arm_election
    seen = []

    async def checked(self):
        snapshot = self._storage.load()
        assert (snapshot.current_term, snapshot.voted_for, snapshot.commit_index,
                snapshot.last_applied, snapshot.last_log_index) == (3, "node2", 2, 2, 3)
        assert self._storage.load_clock() == 57
        seen.append(snapshot)
        return await arm(self)

    monkeypatch.setattr(ElectionController, "arm_election", checked)

    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            assert len(seen) == 1
            assert node.state.role is NodeRole.FOLLOWER and node.state.leader_id is None
            assert node.db.execute("SELECT seat_id FROM bookings").fetchall() == [("A01",)]
            assert len(node.store.entries_from(1)) == 3
            assert (await node.status()).lamport == 57
        finally:
            await node.stop()
    asyncio.run(run())


@pytest.mark.parametrize("problem", ["seed", "unknown-vote", "clock-limit", "damaged", "empty", "directory", "parent-file", "memory", "invalid-config", "schema"])
def test_ln04_invalid_startup_fails_without_election(config, problem, monkeypatch):
    config.db_path.parent.mkdir()
    path = config.db_path
    if problem == "directory":
        path.mkdir()
    elif problem == "parent-file":
        config = config.model_copy(update={"db_path": path / "child"})
        path.write_text("not a directory")
    elif problem == "memory":
        from pathlib import Path
        config = config.model_copy(update={"db_path": Path(":memory:")})
    elif problem == "invalid-config":
        config = config.model_copy(update={"heartbeat_interval_ms": True})
    elif problem == "damaged":
        path.write_bytes(b"not a SQLite database")
    elif problem == "empty":
        path.touch()
    else:
        with closing(sqlite3.connect(path)) as db:
            initialize(db, identity=DatabaseIdentity.from_members(config.node_id, config.cluster_members))
            store = SQLiteStore(db)
            if problem == "seed":
                with db:
                    db.execute("DELETE FROM seats WHERE seat_id='A01'")
            elif problem == "schema":
                with db:
                    db.execute("DROP TABLE clock_metadata")
            elif problem == "unknown-vote":
                store.persist_term_vote(1, "unknown")
            elif problem == "clock-limit":
                store.persist_clock(RpcOrderingHooks.MAX_RPC_TIMESTAMP)
    called = []
    async def forbidden(self):
        called.append(True)
        raise AssertionError("election armed on invalid startup")
    monkeypatch.setattr(ElectionController, "arm_election", forbidden)

    async def run():
        node = NodeRuntime(config)
        with pytest.raises((ValueError, RuntimeError, OSError, sqlite3.Error, OverflowError)):
            await node.start()
        assert called == []
        with pytest.raises(NodeUnavailable):
            await node.status()
        await node.stop()
        assert_disposed(node)
    asyncio.run(run())
    if problem == "unknown-vote":
        with closing(sqlite3.connect(path)) as db:
            assert SQLiteStore(db).load().voted_for == "unknown"
    if problem == "seed":
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("SELECT COUNT(*) FROM seats").fetchone() == (99,)
    if problem == "empty":
        assert path.stat().st_size == 0
    if problem == "damaged":
        assert path.read_bytes() == b"not a SQLite database"


def test_ln04_missing_environment_no_fake_startup(monkeypatch):
    for name in ("NODE_ID", "CLUSTER_MEMBERS", "DB_PATH"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(ValueError, match="Missing required"):
        with TestClient(create_app()):
            pytest.fail("invalid configuration entered lifespan")


@pytest.mark.parametrize("failure_site", ["assembly", "after_arm", "cancel_start"])
def test_ln18_partial_startup_is_cleaned(config, monkeypatch, failure_site):
    from src import node as module
    if failure_site == "assembly":
        def fail(*args, **kwargs):
            raise RuntimeError("injected assembly failure")
        monkeypatch.setattr(module, "AppendController", fail)
    else:
        real_arm = ElectionController.arm_election
        async def arm_then_fail(self):
            await real_arm(self)
            if failure_site == "cancel_start":
                raise asyncio.CancelledError
            raise RuntimeError("injected arm failure")
        monkeypatch.setattr(ElectionController, "arm_election", arm_then_fail)

    async def run():
        node = NodeRuntime(config)
        with pytest.raises(asyncio.CancelledError if failure_site == "cancel_start" else RuntimeError):
            await node.start()
        assert node.client is not None and node.timers is not None
        assert_disposed(node)
        await node.stop()
    asyncio.run(run())


@pytest.mark.parametrize("where", ["scheduler", "callback"])
def test_ln16_scheduler_and_callback_failure_supervised_without_requests(config, monkeypatch, where):
    async def run():
        loop = asyncio.get_running_loop()
        events = []
        old_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda loop, ctx: events.append(ctx))
        node = NodeRuntime(config)
        await node.start()
        try:
            async def sleep(_):
                if where == "scheduler":
                    raise RuntimeError("injected sleep failure")
            async def callback(_):
                raise RuntimeError("injected callback failure")
            monkeypatch.setattr(node.timers, "_sleep", sleep)
            monkeypatch.setattr(node.election, "on_timeout", callback)
            # Actual scheduler dispatches the injected failure.
            await until(lambda: node.timers.failure is not None)
            # No incoming request was needed for the supervisor to retire state.
            await until(lambda: node.state.available is False)
            assert node.failure is not None and node.state.leader_id is None
            with pytest.raises(NodeUnavailable):
                await node.status()
            # Failure is latched before the scheduler task completes. Its
            # done callback reports the exception on a later loop turn.
            await until(lambda: any(
                "timer task failed" in event.get("message", "").lower()
                for event in events
            ))
            report = next(event for event in events
                          if "timer task failed" in event.get("message", "").lower())
            assert report["exception"] is node.timers.failure
            assert report["task"].done()
        finally:
            await node.stop()
            loop.set_exception_handler(old_handler)
        assert_disposed(node)
    asyncio.run(run())


def test_ln16_known_failure_immediate_gate_before_supervisor(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            node.timers._failure = RuntimeError("scheduler failure recorded")
            before = node.store.load_clock()
            assert node.state.available  # observer has not run yet
            with pytest.raises(NodeUnavailable):
                node._stamp(peer_vote().payload)
            assert node.store.load_clock() == before
            with pytest.raises(NodeUnavailable):
                await node.receive_vote(peer_vote())
            await until(lambda: not node.state.available)
        finally:
            await node.stop()
    asyncio.run(run())


@pytest.mark.parametrize("failure", [httpx.ConnectError("unreachable"), httpx.ReadTimeout("timeout")])
def test_ln17_peer_errors_are_not_fatal_or_majority(config, monkeypatch, failure):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            async def post(*args, **kwargs):
                assert not node.protocol_lock.locked()
                raise failure
            monkeypatch.setattr(node.client, "post", post)
            await node._on_timeout(node.election._election_token)
            assert node.state.available and node.failure is None
            assert node.state.role is NodeRole.CANDIDATE
            assert node.state.current_term == 1
            assert node.state.last_log_index == node.state.commit_index == 0
            assert node.store.load_clock() == 2
        finally:
            await node.stop()
    asyncio.run(run())


def test_ln19_stop_gates_drains_handler_and_survives_repeated_cancellation(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        entered, release = asyncio.Event(), asyncio.Event()
        original = node.election.on_vote
        async def dispatch(request):
            result = await original(request)
            entered.set()
            await release.wait()
            assert node.db.execute("SELECT 1").fetchone() == (1,)
            return result
        monkeypatch.setattr(node.election, "on_vote", dispatch)
        handler = asyncio.create_task(node.receive_vote(peer_vote()))
        await entered.wait()
        stopper = asyncio.create_task(node.stop())
        try:
            await until(lambda: node._phase == "closing")
            assert not stopper.done() and not node.client.is_closed
            with pytest.raises(NodeUnavailable):
                await node.status()
            with pytest.raises(NodeUnavailable):
                await node.receive_vote(peer_vote())
            before = node.store.load_clock()
            stopper.cancel()
            await asyncio.sleep(0)
            stopper.cancel()
            concurrent = asyncio.create_task(node.stop())
            await asyncio.sleep(0)
            assert not stopper.done() and not concurrent.done()
            assert not node.client.is_closed
            assert node.store.load_clock() == before
        finally:
            release.set()
        with pytest.raises(NodeUnavailable):
            await handler  # no response stamp after shutdown starts
        with pytest.raises(asyncio.CancelledError):
            await stopper
        await concurrent
        assert_disposed(node)
    asyncio.run(run())


def test_ln19_stop_during_active_timer_drains_lock_cleanup(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        entered, finished = asyncio.Event(), asyncio.Event()
        async def sleep(_):
            return None
        async def callback(_):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                async with node.protocol_lock:
                    assert node.db.execute("SELECT 1").fetchone() == (1,)
                    finished.set()
        monkeypatch.setattr(node.timers, "_sleep", sleep)
        monkeypatch.setattr(node.election, "on_timeout", callback)
        async with asyncio.timeout(2):
            await entered.wait()
            await node.stop()
        assert finished.is_set()
        assert_disposed(node)
    asyncio.run(run())


def test_ln19_client_close_failure_still_closes_db(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        original = node.client.aclose
        async def faulty_close():
            await original()
            raise RuntimeError("injected client close error")
        monkeypatch.setattr(node.client, "aclose", faulty_close)
        with pytest.raises(ExceptionGroup, match="cleanup failed"):
            await node.stop()
        assert_disposed(node)
    asyncio.run(run())


def test_ln20_repeated_lifespan_reopens_durable_state(config):
    async def run():
        app = create_app(config)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://node1") as client:
            async with app.router.lifespan_context(app):
                first = app.state.runtime
                reply = await client.post("/internal/v1/vote", json=peer_vote(4).model_dump(mode="json"))
                assert reply.status_code == 200 and reply.json()["payload"]["vote_granted"]
                original_status = (await client.get("/cluster/status")).json()
            assert app.state.runtime is None
            assert_disposed(first)
            async with app.router.lifespan_context(app):
                second = app.state.runtime
                status = (await client.get("/cluster/status")).json()
                assert second is not first and second.db is not first.db and second.clock is not first.clock
                assert status == original_status and status["term"] == 4
                denied = peer_vote(4).model_dump(mode="json")
                denied["sender_id"] = denied["payload"]["candidate_id"] = "node3"
                assert not (await client.post("/internal/v1/vote", json=denied)).json()["payload"]["vote_granted"]
            assert_disposed(second)
    asyncio.run(run())


def test_ln17_malformed_outbound_reply_is_not_fatal(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            async def post(*args, **kwargs):
                assert not node.protocol_lock.locked()
                return httpx.Response(200, json={"unexpected": True},
                                      request=httpx.Request("POST", "http://node2"))
            monkeypatch.setattr(node.client, "post", post)
            await node._on_timeout(node.election._election_token)
            assert node.state.available and node.failure is None
            assert node.state.role is NodeRole.CANDIDATE
            assert node.state.last_log_index == node.state.commit_index == 0
            assert node.store.load_clock() == 2
        finally:
            await node.stop()
    asyncio.run(run())


def test_ln11_outbound_stamp_failure_latches_gate(config, monkeypatch):
    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            def fail(*args):
                raise StorageError("injected local clock failure")
            monkeypatch.setattr(node.store, "persist_clock", fail)
            with pytest.raises(StorageError):
                node._stamp(peer_vote().payload)
            with pytest.raises(NodeUnavailable):
                await node.status()
            await until(lambda: not node.state.available)
            assert node.store.load_clock() == 0
        finally:
            await node.stop()
    asyncio.run(run())


def test_ln11_observe_exhausts_clock_before_dispatch(config):
    config.db_path.parent.mkdir()
    with closing(sqlite3.connect(config.db_path)) as db:
        initialize(db, identity=DatabaseIdentity.from_members(config.node_id, config.cluster_members))
        SQLiteStore(db).persist_clock(RpcOrderingHooks.MAX_RPC_TIMESTAMP - 1)

    async def run():
        node = NodeRuntime(config)
        await node.start()
        try:
            incoming = peer_vote(1).model_copy(update={"lamport": RpcOrderingHooks.MAX_RPC_TIMESTAMP - 1})
            with pytest.raises(NodeUnavailable):
                await node.receive_vote(incoming)
            assert node.store.load_clock() == RpcOrderingHooks.MAX_RPC_TIMESTAMP
            assert node.store.load().current_term == 0
            assert not node.state.available
        finally:
            await node.stop()
    asyncio.run(run())
