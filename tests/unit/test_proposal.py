"""FTB-022 proposal safety using real SQLite, election and append controllers.

The transport is controlled only in these unit tests. Real TCP/majority and
cross-node business-state assertions live in test_live_proposals.py.
"""

import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import replace
import sqlite3
import time

import pytest

from src.common.schemas import (
    AppendEntries, AppendResponse, Command, CommandType, LogEntry, NodeRole,
    OrderingKey, RequestVote, RpcEnvelope, VoteResponse,
)
from src.config import NodeConfig
from src.consensus.proposal import NotLeaderError, ProposalController, ProposalOutcomeUnknown
from src.fault_tolerance.transport import TransportTimeoutError
from src.main import create_app
from src.node import NodeRuntime, NodeUnavailable
from src.ordering.hooks import RpcOrderingHooks
from src.ordering.queue import QueueFullError
from src.replication.schema import DatabaseIdentity, initialize
from src.replication.storage import SQLiteStore, StorageError


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


def book(rid="r1", seat="A01", client="client"):
    return Command(type=CommandType.BOOK, payload={
        "request_id": rid, "client_id": client, "event_id": "event-1", "seat_id": seat,
    })


def read_seats(rid="read", event="event-1"):
    return Command(type=CommandType.READ_SEATS, payload={"request_id": rid, "event_id": event})


def read_request(rid="lookup", target="r1"):
    return Command(type=CommandType.READ_REQUEST, payload={
        "request_id": rid, "target_request_id": target,
    })


def config_at(path, size=3):
    return NodeConfig(
        node_id="node1", cluster_members={
            f"node{i}": f"http://node{i}:8000" for i in range(1, size + 1)
        }, db_path=path, heartbeat_interval_ms=30_000,
        election_timeout_min_ms=60_000, election_timeout_max_ms=61_000,
    )


class ControlledTransport:
    """Return acknowledgements only when the test explicitly permits them."""

    def __init__(self):
        self.acks = set()
        self.votes = True
        self.calls = []
        self.custom_reply = None

    async def call(self, peer, rpc, request):
        self.calls.append((peer, rpc, request))
        if rpc == "vote":
            return RpcEnvelope[VoteResponse](
                message_id="vote", sender_id=peer, lamport=1,
                payload=VoteResponse(term=request.term, vote_granted=self.votes),
            )
        if self.custom_reply is not None:
            return await self.custom_reply(peer, request)
        if peer not in self.acks:
            raise TransportTimeoutError("isolated peer")
        return RpcEnvelope[AppendResponse](
            message_id="append", sender_id=peer, lamport=2,
            payload=AppendResponse(term=request.term, success=True,
                                   match_index=request.prev_log_index + len(request.entries)),
        )


class Window:
    """A monotonic queue clock; only the tests advance it."""

    def __init__(self):
        self.now = 1.0

    def __call__(self):
        return self.now

    def advance(self):
        self.now += 0.006


async def until(predicate, timeout=3):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.001)


@asynccontextmanager
async def running(tmp_path, *, size=3, leader=True, clock=None, seed=None):
    path = tmp_path / "node.sqlite3"
    if clock is not None or seed is not None:
        with closing(sqlite3.connect(path)) as db:
            initialize(db, identity=DatabaseIdentity.from_members("node1", config_at(path, size).cluster_members))
            store = SQLiteStore(db)
            if clock is not None:
                store.persist_clock(clock)
            if seed is not None:
                seed(store)
    node = NodeRuntime(config_at(path, size))
    await node.start()
    transport = ControlledTransport()
    node.transport.call = transport.call
    window = Window()
    node.queue._time_source = window
    try:
        if leader:
            await elect(node)
        yield node, transport, window
    finally:
        await node.stop()


async def elect(node):
    await node.election.on_timeout(node.election._election_token)
    assert node.state.role == NodeRole.LEADER
    assert node.election.leader_start is not None


async def pending(node, commands, *, timeout=3):
    tasks = [asyncio.create_task(node.submit(c, timeout=timeout)) for c in commands]
    try:
        await until(lambda: len(node.proposal._waiters) == len(tasks))
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return tasks


async def appended(node, window, count):
    window.advance()
    await until(lambda: len(node.proposal._appended) == count)


async def commit(node, transport, peers=None):
    transport.acks = set(peers if peers is not None else node.config.peers)
    # Repeat the actual peer path to handle normal conflict backtracking.
    for peer in sorted(transport.acks):
        await node.append.replicate(peer)


def rows(node):
    return node.db.execute("SELECT event_id,seat_id FROM bookings ORDER BY seat_id").fetchall()


def tail(node):
    return node.store.load().last_log_index


async def test_ps01_ps02_ps37_shared_runtime_and_follower_rejections(tmp_path):
    cfg = config_at(tmp_path / "new.sqlite3")
    node = NodeRuntime(cfg)
    with pytest.raises(NodeUnavailable):
        await node.submit(book())
    assert not cfg.db_path.exists()
    assert "/submit" not in create_app(cfg).openapi()["paths"]
    async with running(tmp_path, leader=False) as (node, transport, _):
        assert node.proposal._lock is node.protocol_lock is node.append._lock is node.election._lock
        assert node.proposal._queue is node.queue
        assert node.proposal._clock is node.clock is node.hooks._clock
        assert node.proposal._store is node.store
        assert node.proposal._state is node.state
        assert node.proposal._election is node.election
        before = node.store.load(), node.clock.value
        with pytest.raises(NotLeaderError) as error:
            await node.submit(book())
        assert error.value.leader_id is None
        assert (node.store.load(), node.clock.value) == before
        async with node.protocol_lock:
            node.state.leader_id = "node2"
        with pytest.raises(NotLeaderError) as error:
            await node.submit(book())
        assert error.value.leader_id == "node2"
        transport.votes = False
        await node.election.on_timeout(node.election._election_token)
        assert node.state.role == NodeRole.CANDIDATE
        with pytest.raises(NotLeaderError):
            await node.submit(book())
    with pytest.raises(NodeUnavailable):
        await node.submit(book())


@pytest.mark.parametrize("size", [3, 5])
async def test_ps03_ps15_ps16_actual_majority_gate(tmp_path, size):
    async with running(tmp_path, size=size) as (node, transport, window):
        assert tail(node) == 1 and node.store.load().commit_index == 0
        task, = await pending(node, [book()])
        await appended(node, window, 1)
        assert tail(node) == 2 and not task.done() and not rows(node)
        peers = sorted(node.config.peers)
        if size == 5:
            await commit(node, transport, peers[:1])
            assert node.state.commit_index == 0 and not task.done()
        await commit(node, transport, peers[:size // 2])
        result = await task
        assert result.log_index == 2 and result.log_term == node.state.current_term
        assert result.outcome_code == "CONFIRMED"
        durable = node.store.load()
        assert durable.commit_index == durable.last_applied == 2
        assert rows(node) == [("event-1", "A01")]


def bad_command(kind):
    command = book()
    if kind == "none":
        return None
    if kind == "noop":
        return Command(type=CommandType.NOOP, payload={})
    if kind == "missing":
        del command.payload["seat_id"]
    if kind == "extra":
        command.payload["unexpected"] = "x"
    if kind == "type":
        command.payload["client_id"] = 44
    if kind == "command-type":
        command.type = "BOOK"
    if kind == "injected":
        command.__dict__["injected"] = 1
    if kind in ("key", "key-injected"):
        command.ordering_key = OrderingKey(logical_timestamp=9, node_id="other", request_id="r")
        if kind == "key":
            command.ordering_key.logical_timestamp = -1
        else:
            command.ordering_key.__dict__["injected"] = 1
    return command


@pytest.mark.parametrize("kind", [
    "none", "noop", "missing", "extra", "type", "command-type", "injected", "key", "key-injected",
])
async def test_ps04_reject_malformed_before_tick(tmp_path, kind):
    async with running(tmp_path) as (node, _, _window):
        before = node.store.load(), node.clock.value
        with pytest.raises(ValueError):
            await node.submit(bad_command(kind))
        assert (node.store.load(), node.clock.value) == before
        assert not node.queue._pending and not node.proposal._waiters
        node.check_available()


@pytest.mark.parametrize("kind,field", [
    ("book", "request_id"), ("book", "client_id"), ("book", "event_id"), ("book", "seat_id"),
    ("seats", "event_id"), ("seats", "request_id"),
    ("request", "request_id"), ("request", "target_request_id"),
])
async def test_ps05_blank_ids_before_tick(tmp_path, kind, field):
    async with running(tmp_path) as (node, _, _window):
        command = {"book": book, "seats": read_seats, "request": read_request}[kind]()
        command.payload[field] = " \t "
        with pytest.raises(ValueError):
            await node.submit(command)
        assert node.clock.value == 0 and tail(node) == 1


@pytest.mark.parametrize("timeout", [0, -1, True, False, "1", float("nan"), float("inf"), -float("inf"), 10**400])
async def test_ps06_invalid_timeout_no_mutation(tmp_path, timeout):
    async with running(tmp_path) as (node, _, _window):
        with pytest.raises(ValueError):
            await node.submit(book(), timeout=timeout)
        assert node.clock.value == 0 and tail(node) == 1


async def test_ps07_ps08_owned_input_fresh_key_and_closed_window(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        command = book(" r ", client=" client ")
        command.ordering_key = OrderingKey(logical_timestamp=500, node_id="other", request_id="fake")
        read = read_seats(" read ")
        tasks = await pending(node, [command, read])
        command.payload["request_id"] = "mutated"
        command.ordering_key.logical_timestamp = 700
        read.payload["event_id"] = "changed"
        await asyncio.sleep(0.015)  # queue clock is frozen, independent of wall time
        assert tail(node) == 1 and node.clock.value == 2
        await appended(node, window, 2)
        entries = node.store.entries_from(2)
        assert [x.command.ordering_key.logical_timestamp for x in entries] == [1, 2]
        assert all(x.command.ordering_key.node_id == "node1" for x in entries)
        assert entries[0].command.payload["request_id"] == " r "
        assert entries[0].command.payload["client_id"] == " client "
        assert entries[1].command.payload["event_id"] == "event-1"
        await commit(node, transport)
        assert [r.request_id for r in await asyncio.gather(*tasks)] == [" r ", " read "]
        await until(lambda: not node.proposal._waiters and not node.queue._pending)
        assert not node.proposal._wake.is_set()


async def test_ps09_ps10_ps14_full_cohort_atomic_order_and_remainder(tmp_path, monkeypatch):
    async with running(tmp_path) as (node, transport, window):
        batches = []
        original = node.store.append_or_replace

        def record(prev, term, entries):
            batches.append((prev, term, [e.index for e in entries]))
            return original(prev, term, entries)

        monkeypatch.setattr(node.store, "append_or_replace", record)
        tasks = await pending(node, [read_seats(f"r{i}") for i in range(35)])
        await until(lambda: tail(node) == 33)
        assert len(batches) == 1 and batches[0] == (1, 1, list(range(2, 34)))
        assert node.clock.value == 35
        window.advance()
        # A new arrival after the first window stays out of the old remainder.
        late = asyncio.create_task(node.submit(read_seats("late")))
        await until(lambda: node.clock.value == 36)
        await until(lambda: tail(node) == 36)
        assert batches[1] == (33, 1, [34, 35, 36])
        assert not any(task.done() for task in tasks)
        window.advance()
        await until(lambda: tail(node) == 37)
        entries = node.store.entries_from(2)
        assert [e.command.ordering_key.logical_timestamp for e in entries] == list(range(1, 37))
        assert [e.index for e in entries] == list(range(2, 38))
        await commit(node, transport)
        results = await asyncio.gather(*tasks, late)
        assert [r.log_index for r in results] == list(range(2, 38))


async def test_ps11_ps12_durable_backlog_survives_expired_waiters(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        # 1 inherited leader NOOP + 255 admitted slots; no majority.
        tasks = await pending(node, [read_seats(f"r{i}") for i in range(255)], timeout=5)
        before = node.clock.value
        with pytest.raises(QueueFullError):
            await node.submit(book())
        assert node.clock.value == before
        window.advance()
        await until(lambda: tail(node) == 256)
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert all(isinstance(r, ProposalOutcomeUnknown) for r in results)
        await until(lambda: not node.proposal._waiters)
        for _ in range(3):
            with pytest.raises(QueueFullError):
                await node.submit(book())
        assert tail(node) == 256 and node.clock.value == before and not rows(node)
        await commit(node, transport)
        assert node.state.last_applied == 256
        task = asyncio.create_task(node.submit(book()))
        await until(lambda: len(node.proposal._waiters) == 1)
        await appended(node, window, 1)
        await commit(node, transport)
        assert (await task).outcome_code == "CONFIRMED"


def inherited(store, count=2):
    store.persist_term_vote(1, "node2")
    assert store.append_or_replace(0, 0, [
        LogEntry(index=i, term=1, command=book(f"inherited-{i}", f"A{i:02}"))
        for i in range(1, count + 1)
    ])


async def test_ps11_inherited_large_suffix_is_not_truncated(tmp_path):
    async with running(tmp_path, seed=lambda s: inherited(s, 256)) as (node, _, _window):
        assert tail(node) == 257
        with pytest.raises(QueueFullError):
            await node.submit(book())
        assert tail(node) == 257 and node.clock.value == 0


async def test_ps17_ps25_current_term_commit_preserves_inherited_prefix(tmp_path):
    async with running(tmp_path, seed=inherited) as (node, transport, window):
        prefix = node.store.entries_from(1)
        task, = await pending(node, [book("new", "A03")])
        await appended(node, window, 1)
        assert node.store.entries_from(1)[:3] == prefix
        assert node.store.load().current_term == 2
        assert not rows(node)
        await commit(node, transport)
        result = await task
        assert result.log_index == 4 and result.log_term == 2
        assert rows(node) == [("event-1", seat) for seat in ("A01", "A02", "A03")]


async def test_ps18_ps19_ps26_ps27_exact_same_batch_results(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        commands = [
            read_seats("before"), book("same"), book("conflict"),
            book("same"), book("same", "A02"), read_seats("after"),
            read_request("lookup", "same"), read_request("missing", "absent"),
            read_seats("same"),
        ]
        tasks = await pending(node, commands)
        await appended(node, window, len(commands))
        await commit(node, transport)
        r = await asyncio.gather(*tasks)
        assert [result.log_index for result in r] == list(range(2, 11))
        assert [result.request_id for result in r] == [c.payload["request_id"] for c in commands]
        assert [x.outcome_code for x in r] == [
            "OK", "CONFIRMED", "SEAT_ALREADY_BOOKED", "CONFIRMED", "ID_REUSE",
            "OK", "CONFIRMED", "REQUEST_NOT_FOUND", "OK",
        ]
        assert r[3].replayed and r[3].original_applied_index == r[1].log_index
        assert r[3].result_data == r[1].result_data
        assert r[0].result_data["seats"][0]["available"] is True
        assert r[5].result_data["seats"][0]["available"] is False
        assert r[6].result_data["request_id"] == "same"
        assert r[6].original_applied_index == r[1].log_index
        assert len(rows(node)) == 1


@pytest.mark.parametrize("delta", [1, 0, -1])
async def test_ps20_exhausted_admission_and_startup(tmp_path, delta):
    cap = RpcOrderingHooks.MAX_RPC_TIMESTAMP
    if delta <= 0:
        path = tmp_path / "node.sqlite3"
        with closing(sqlite3.connect(path)) as db:
            initialize(db, identity=DatabaseIdentity.from_members("node1", config_at(path).cluster_members))
            SQLiteStore(db).persist_clock(cap - delta)
        node = NodeRuntime(config_at(path))
        with pytest.raises(OverflowError):
            await node.start()
        assert node.client is None
        return
    async with running(tmp_path, clock=cap - delta) as (node, _, _window):
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert node.store.load_clock() == cap - delta
        assert not node.state.available and tail(node) == 1


@pytest.mark.parametrize("phase", ["drain", "append", "notify"])
async def test_ps20_ps21_clock_exhaustion_never_delivers(tmp_path, phase, monkeypatch):
    cap = RpcOrderingHooks.MAX_RPC_TIMESTAMP
    async with running(tmp_path, clock=cap - 2) as (node, transport, window):
        task, = await pending(node, [book()])
        assert node.clock.value == cap - 1
        if phase == "drain":
            node.clock.tick()
            window.advance()
        else:
            await appended(node, window, 1)
            if phase == "append":
                node.clock.tick()
            else:
                apply = node.machine.apply_through

                def exhaust(target):
                    results = apply(target)
                    node.clock.tick()
                    return results

                monkeypatch.setattr(node.machine, "apply_through", exhaust)
                transport.acks.add("node2")
                with pytest.raises(NodeUnavailable):
                    await node.append.replicate("node2")
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        await until(lambda: not node.state.available)
        assert node.store.load_clock() == cap
        assert tail(node) == (1 if phase == "drain" else 2)
        if phase == "notify":
            assert rows(node) == [("event-1", "A01")]


@pytest.mark.parametrize("after_write", [False, True])
async def test_ps22_clock_write_failure(tmp_path, monkeypatch, after_write):
    async with running(tmp_path) as (node, _, _window):
        persist = node.store.persist_clock

        def fail(value):
            if after_write:
                persist(value)
            raise StorageError("clock write failed")

        monkeypatch.setattr(node.store, "persist_clock", fail)
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert node.store.load_clock() == int(after_write)
        assert tail(node) == 1 and not node.proposal._waiters
        assert not node.state.available


async def test_ps23_unexpected_queue_failure_closes_gate(tmp_path, monkeypatch):
    async with running(tmp_path) as (node, _, _window):
        def fail(*args):
            raise ValueError("unexpected validated queue failure")

        monkeypatch.setattr(node.queue, "enqueue", fail)
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert not node.state.available and not node.proposal._waiters


@pytest.mark.parametrize("fault", ["false", "sql", "after_write", "cache", "verify"])
async def test_ps24_tail_append_failure_no_claimed_success(tmp_path, monkeypatch, fault):
    async with running(tmp_path) as (node, _, window):
        tasks = await pending(node, [book("a"), book("b", "A02")])
        orig = node.store.append_or_replace
        if fault == "sql":
            node.db.execute("""
                CREATE TRIGGER fail_second BEFORE INSERT ON raft_log
                WHEN NEW.log_index=3 BEGIN SELECT RAISE(ABORT,'test fault'); END
            """)
            node.db.commit()
        elif fault in ("false", "after_write", "verify"):
            def fail(prev, term, entries):
                if fault == "false":
                    return False
                result = orig(prev, term, entries)
                if fault == "after_write":
                    raise StorageError("uncertain write")
                return result

            monkeypatch.setattr(node.store, "append_or_replace", fail)
            if fault == "verify":
                orig_entries = node.store.entries_from
                monkeypatch.setattr(node.store, "entries_from", lambda index: (
                    [] if index == 2 else orig_entries(index)
                ))
        else:
            node.state.last_log_index += 1
        window.advance()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert all(isinstance(r, ProposalOutcomeUnknown) for r in results)
        assert tail(node) == (3 if fault in ("after_write", "verify") else 1)
        assert node.store.load().commit_index == 0 and not rows(node)
        await until(lambda: not node.state.available)


@pytest.mark.parametrize("fault", ["missing", "duplicate", "term", "id", "type"])
async def test_ps28_invalid_notification_is_atomic(tmp_path, monkeypatch, fault):
    async with running(tmp_path) as (node, transport, window):
        tasks = await pending(node, [book("a"), book("b", "A02")])
        await appended(node, window, 2)
        apply = node.machine.apply_through

        def corrupt(target):
            results = apply(target)
            if fault == "missing":
                return results[:1]
            if fault == "duplicate":
                return [*results, results[0]]
            if fault == "type":
                return [results[0], object()]
            return [results[0], replace(results[1], **(
                {"log_term": 9} if fault == "term" else {"request_id": "wrong"}
            ))]

        monkeypatch.setattr(node.machine, "apply_through", corrupt)
        transport.acks.add("node2")
        with pytest.raises(StorageError):
            await node.append.replicate("node2")
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert all(isinstance(r, ProposalOutcomeUnknown) for r in results)
        assert node.store.load().last_applied == 3
        assert len(rows(node)) == 2 and not node.state.available


@pytest.mark.parametrize("fault", ["commit", "partial", "reload", "observer"])
async def test_ps29_apply_failure_and_recovery(tmp_path, monkeypatch, fault):
    path = tmp_path / "node.sqlite3"
    async with running(tmp_path) as (node, transport, window):
        tasks = await pending(node, [book("a"), book("b", "A02")])
        await appended(node, window, 2)
        apply = node.machine.apply_through

        def fail_apply(target):
            if fault == "partial":
                apply(target - 1)
                raise StorageError("partial durable apply")
            results = apply(target)
            monkeypatch.setattr(node.store, "load", lambda: (_ for _ in ()).throw(StorageError("reload")))
            return results

        def fail(*args):
            raise StorageError("test failure")

        with monkeypatch.context() as patch:
            # fail_apply's nested monkeypatch is restored explicitly below.
            if fault == "commit":
                patch.setattr(node.store, "persist_commit", fail)
            elif fault == "observer":
                patch.setattr(node.append, "_on_applied_locked", fail)
            else:
                original_load = node.store.load
                patch.setattr(node.machine, "apply_through", fail_apply)
            transport.acks.add("node2")
            with pytest.raises(StorageError):
                await node.append.replicate("node2")
            if fault == "reload":
                monkeypatch.setattr(node.store, "load", original_load)
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert all(isinstance(r, ProposalOutcomeUnknown) for r in results)
        assert not node.state.available
        durable = node.store.load()
        assert durable.commit_index == (0 if fault == "commit" else 3)
    restarted = NodeRuntime(config_at(path))
    await restarted.start()
    try:
        assert restarted.store.load().last_applied == restarted.store.load().commit_index
        assert len(rows(restarted)) == (0 if fault == "commit" else 2)
        assert not restarted.proposal._waiters
    finally:
        await restarted.stop()


@pytest.mark.parametrize("phase", ["lock", "pending", "appended"])
@pytest.mark.parametrize("cancel", [False, True])
async def test_ps30_ps31_deadline_or_explicit_cancel(tmp_path, phase, cancel):
    async with running(tmp_path) as (node, transport, window):
        if phase == "lock":
            await node.protocol_lock.acquire()
        try:
            task = asyncio.create_task(node.submit(book(), timeout=3 if cancel else 0.08))
            if phase != "lock":
                await until(lambda: len(node.proposal._waiters) == 1)
                if phase == "appended":
                    await appended(node, window, 1)
            else:
                await asyncio.sleep(0)
            if cancel:
                task.cancel()
            with pytest.raises(asyncio.CancelledError if cancel else ProposalOutcomeUnknown):
                await task
        finally:
            if phase == "lock":
                node.protocol_lock.release()
        window.advance()
        await until(lambda: not node.proposal._waiters and not node.queue._pending)
        assert tail(node) == (2 if phase == "appended" else 1)
        assert not rows(node)
        if phase == "appended":
            await commit(node, transport)
            assert rows(node) == [("event-1", "A01")]
        node.check_available()


async def test_ps32_cancel_after_durable_apply_before_resume(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        task, = await pending(node, [book()])
        await appended(node, window, 1)
        # A synchronous observer can resolve the future, then cancel the
        # caller before yielding back to the event loop.
        observer = node.append._on_applied_locked

        def cancel_caller(results):
            observer(results)
            observer(results)  # duplicate notification has no live waiter
            task.cancel()

        node.append._on_applied_locked = cancel_caller
        await commit(node, transport)
        with pytest.raises(asyncio.CancelledError):
            await task
        assert rows(node) == [("event-1", "A01")]
        assert not node.proposal._waiters


@pytest.mark.parametrize("mode", ["same", "vote", "append", "reply"])
async def test_ps13_ps33_leadership_retirement_and_new_generation(tmp_path, mode):
    async with running(tmp_path) as (node, transport, window):
        old, = await pending(node, [book("old")])
        await appended(node, window, 1)
        queued = asyncio.create_task(node.submit(book("queued", "A02")))
        await until(lambda: len(node.proposal._waiters) == 2)
        if mode == "same":
            async with node.protocol_lock:
                node.state.step_down(node.state.current_term)
                node.election._cancel_heartbeat_locked()
                node.election._reset_election_locked()
        elif mode == "vote":
            await node.election.on_vote(RequestVote(term=2, candidate_id="node2",
                                                    last_log_index=2, last_log_term=1))
        elif mode == "append":
            await node.append.on_append(AppendEntries(term=2, leader_id="node2",
                prev_log_index=2, prev_log_term=1, entries=[], leader_commit=0))
        else:
            async def higher(peer, request):
                return RpcEnvelope[AppendResponse](message_id="higher", sender_id=peer, lamport=1,
                    payload=AppendResponse(term=2, success=False, match_index=0))
            transport.custom_reply = higher
            await node.append.replicate("node2")
            transport.custom_reply = None
        for task in (old, queued):
            with pytest.raises(ProposalOutcomeUnknown):
                await task
        assert tail(node) == 2 and not node.proposal._waiters
        window.advance()
        await elect(node)
        task, = await pending(node, [book("new", "A03")])
        await appended(node, window, 1)
        await commit(node, transport)
        result = await task
        assert result.log_index == 4 and result.log_term > 1
        assert rows(node) == [("event-1", "A01"), ("event-1", "A03")]


async def test_ps13_ps17_inflight_stale_ack_cannot_resolve_new_work(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        old, = await pending(node, [book("old")])
        await appended(node, window, 1)
        received, release = asyncio.Event(), asyncio.Event()

        async def delayed(peer, request):
            received.set()
            await release.wait()
            return RpcEnvelope[AppendResponse](message_id="old", sender_id=peer, lamport=1,
                payload=AppendResponse(term=request.term, success=True,
                    match_index=request.prev_log_index + len(request.entries)))

        transport.custom_reply = delayed
        sending = asyncio.create_task(node.append.replicate("node2"))
        await received.wait()
        await node.append.replicate("node2")  # no second peer stream
        assert len([c for c in transport.calls if c[1] == "append"]) == 1
        await node.election.on_vote(RequestVote(term=2, candidate_id="node2",
                                               last_log_index=2, last_log_term=1))
        with pytest.raises(ProposalOutcomeUnknown):
            await old
        await elect(node)
        new, = await pending(node, [book("new", "A03")])
        await appended(node, window, 1)
        release.set()
        await sending
        assert not new.done() and node.store.load().commit_index == 0
        transport.custom_reply = None
        await commit(node, transport)
        assert (await new).outcome_code == "CONFIRMED"


@pytest.mark.parametrize("phase", ["pending", "appended"])
async def test_ps34_shutdown_settles_waiters_before_disposal(tmp_path, phase):
    async with running(tmp_path) as (node, _, window):
        task, = await pending(node, [book()])
        if phase == "appended":
            await appended(node, window, 1)
        stop = asyncio.create_task(node.stop())
        await until(lambda: node._phase == "closing" or node._phase == "stopped")
        if not stop.done():
            stop.cancel()
        await asyncio.gather(stop, return_exceptions=True)
        await node.stop()
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        assert node._proposal_worker.done()
        assert not node._handlers and node.client.is_closed
        with pytest.raises(sqlite3.ProgrammingError):
            node.db.execute("SELECT 1")


@pytest.mark.parametrize("kind", ["error", "cancel", "supervisor", "timer", "hook"])
async def test_ps35_worker_and_runtime_supervised(tmp_path, kind, monkeypatch):
    async with running(tmp_path) as (node, _, window):
        task, = await pending(node, [book()])
        if kind == "error":
            def bad_drain(*args):
                raise RuntimeError("worker error")
            monkeypatch.setattr(node.queue, "drain", bad_drain)
            window.advance()
        elif kind == "cancel":
            node._proposal_worker.cancel()
        elif kind == "supervisor":
            node._supervisor.cancel()
        elif kind == "timer":
            node.timers._failure = RuntimeError("timer failed")
        else:
            def bad_stamp(*args, **kwargs):
                raise StorageError("hook failed")
            monkeypatch.setattr(node.hooks, "stamp", bad_stamp)
            with pytest.raises(StorageError):
                node._stamp(RequestVote(term=1, candidate_id="node1", last_log_index=1, last_log_term=1))
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        await until(lambda: not node.state.available)
        with pytest.raises(NodeUnavailable):
            await node.submit(book("other"))


async def test_ps36_startup_failure_after_proposal_assembly(tmp_path, monkeypatch):
    from src.consensus.election import ElectionController

    async def fail(self):
        raise RuntimeError("startup failure")

    monkeypatch.setattr(ElectionController, "arm_election", fail)
    node = NodeRuntime(config_at(tmp_path / "node.sqlite3"))
    with pytest.raises(RuntimeError, match="startup failure"):
        await node.start()
    assert node.client.is_closed and node._proposal_worker is None
    assert not node.proposal._waiters
    with pytest.raises(sqlite3.ProgrammingError):
        node.db.execute("SELECT 1")


async def test_ps08_ps35_batch_wakeup_is_not_worker_cancellation(tmp_path, monkeypatch):
    """Regression for the race found in the first real TCP test.

    Observe the supervisor gate inside the timer callback, before the worker
    can resume. asyncio.timeout formerly made cancelling() nonzero here.
    """
    async with running(tmp_path) as (node, transport, window):
        loop = asyncio.get_running_loop()
        original = loop.call_at
        observed = []

        def checked(when, callback, *args, **kwargs):
            is_batch_timer = callback == node.proposal._wake.set or (
                isinstance(getattr(callback, "__self__", None), asyncio.Timeout)
                and 0 < when - loop.time() <= 0.007
            )
            if is_batch_timer:
                def invoke(*callback_args):
                    callback(*callback_args)
                    observed.append(node._known_failure())
                return original(when, invoke, *args, **kwargs)
            return original(when, callback, *args, **kwargs)

        monkeypatch.setattr(loop, "call_at", checked)
        task, = await pending(node, [book()])
        await until(lambda: len(observed) >= 2)
        assert observed == [None] * len(observed)
        assert tail(node) == 1
        await appended(node, window, 1)
        await commit(node, transport)
        assert (await task).outcome_code == "CONFIRMED"
        await until(lambda: not node.proposal._wake.is_set())
        count = len(observed)
        await asyncio.sleep(0.02)
        assert len(observed) == count  # idle means no periodic wake


@pytest.mark.parametrize("mode", ["token", "start", "transaction"])
async def test_ps03_ps24_inconsistent_leader_or_open_transaction(tmp_path, mode):
    async with running(tmp_path) as (node, _, _window):
        if mode == "token":
            node.election._heartbeat_token = None
        elif mode == "start":
            node.election._leader_start = None
        else:
            node.db.execute("BEGIN")
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert tail(node) == 1 and node.store.load_clock() == 0
        assert not node.state.available
        if mode == "transaction":
            assert node.db.in_transaction  # controller did not commit/rollback caller's work
            node.db.rollback()


async def test_ps24_index_overflow_guard_before_write(tmp_path, monkeypatch):
    async with running(tmp_path) as (node, _, window):
        task, = await pending(node, [book()])
        snapshot = node.store.load()
        # Artificial boundary seam only for the integer guard. Creating
        # 2**63-1 consecutive durable entries is not a feasible fixture.
        monkeypatch.setattr(node.proposal, "_snapshot_locked", lambda: replace(
            snapshot, last_log_index=2**63 - 1, last_applied=2**63 - 2,
            commit_index=2**63 - 2,
        ))
        window.advance()
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        assert tail(node) == 1 and not node.state.available


async def test_ps17_invalid_and_duplicate_ack_cannot_deliver_wrong_result(tmp_path):
    async with running(tmp_path, size=5) as (node, transport, window):
        task, = await pending(node, [book()])
        await appended(node, window, 1)

        async def invalid(peer, request):
            return RpcEnvelope[AppendResponse](message_id="invalid", sender_id=peer, lamport=1,
                payload=AppendResponse(term=request.term, success=True,
                    match_index=request.prev_log_index + len(request.entries) + 1))

        transport.custom_reply = invalid
        await node.append.replicate("node2")
        assert not task.done() and node.state.commit_index == 0
        transport.custom_reply = None
        await commit(node, transport, ["node2"])
        await node.append.replicate("node2")
        assert not task.done() and node.state.commit_index == 0
        await commit(node, transport, ["node3"])
        assert (await task).outcome_code == "CONFIRMED"


async def test_ps30_ps32_apply_crosses_deadline_no_false_abort(tmp_path, monkeypatch):
    async with running(tmp_path) as (node, transport, window):
        task, = await pending(node, [book()], timeout=0.5)
        await appended(node, window, 1)
        deadline = next(iter(node.proposal._waiters.values())).deadline
        apply = node.machine.apply_through
        loop = asyncio.get_running_loop()

        def slow_apply(target):
            # Model a synchronous SQLite operation finishing after the
            # deadline, without relying on scheduling a lucky timeout race.
            time.sleep(max(0, deadline - loop.time()) + 0.005)
            return apply(target)

        monkeypatch.setattr(node.machine, "apply_through", slow_apply)
        await commit(node, transport)
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        assert node.store.load().last_applied == 2
        assert rows(node) == [("event-1", "A01")]
        assert not node.proposal._waiters
        node.check_available()


async def test_ps35_real_worker_unexpected_return(tmp_path, monkeypatch):
    release = asyncio.Event()

    async def exits(self):
        await release.wait()

    monkeypatch.setattr(ProposalController, "run", exits)
    async with running(tmp_path) as (node, _, _window):
        task, = await pending(node, [book()])
        release.set()
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        await until(lambda: node._proposal_worker.done())
        assert not node.state.available and not node.proposal._waiters


async def test_ps21_wire_clock_exhausted_by_actual_stamp(tmp_path):
    cap = RpcOrderingHooks.MAX_RPC_TIMESTAMP
    async with running(tmp_path, clock=cap - 2) as (node, _, window):
        task, = await pending(node, [book()])
        await appended(node, window, 1)
        # Actual runtime RPC timestamp hook consumes the last legal tick.
        node._stamp(RequestVote(term=1, candidate_id="node1", last_log_index=2, last_log_term=1))
        with pytest.raises(NodeUnavailable):
            node.check_available()
        with pytest.raises(ProposalOutcomeUnknown):
            await task
        assert node.store.load_clock() == cap and node.store.load().commit_index == 0
        assert tail(node) == 2


async def test_ps01_no_submission_before_start_returns(tmp_path, monkeypatch):
    from src.consensus.election import ElectionController

    armed, release = asyncio.Event(), asyncio.Event()
    original = ElectionController.arm_election

    async def paused(self):
        result = await original(self)
        armed.set()
        await release.wait()
        return result

    monkeypatch.setattr(ElectionController, "arm_election", paused)
    node = NodeRuntime(config_at(tmp_path / "node.sqlite3"))
    start = asyncio.create_task(node.start())
    try:
        await armed.wait()
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert node.store.load_clock() == 0
    finally:
        release.set()
        await start
        await node.stop()


@pytest.mark.parametrize("bad_future", ["resolved", "wrong_type"])
async def test_ps23_invalid_queue_future_fails_closed(tmp_path, monkeypatch, bad_future):
    async with running(tmp_path) as (node, _, _window):
        value = object()
        if bad_future == "resolved":
            value = asyncio.get_running_loop().create_future()
            value.set_result("not an AppliedResult")
        monkeypatch.setattr(node.queue, "enqueue", lambda *args: value)
        with pytest.raises(NodeUnavailable):
            await node.submit(book())
        assert not node.state.available and not node.proposal._waiters


async def test_ps34_shutdown_scheduled_from_apply_notification(tmp_path):
    async with running(tmp_path) as (node, transport, window):
        task, = await pending(node, [book()])
        await appended(node, window, 1)
        observer = node.append._on_applied_locked
        stop = None

        def notify(results):
            nonlocal stop
            observer(results)
            stop = asyncio.create_task(node.stop())

        node.append._on_applied_locked = notify
        await commit(node, transport, ["node2"])
        result = await task
        assert result.outcome_code == "CONFIRMED"
        await stop
        assert node._proposal_worker.done() and node.client.is_closed
