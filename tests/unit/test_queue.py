"""PQ01–PQ16: admission, bounded batches, failure safety and ownership."""

import asyncio
import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import (
    Command,
    CommandType,
    OrderingKey,
    RequestVote,
    RpcEnvelope,
    VoteResponse,
)
from src.ordering.hooks import RpcOrderingHooks
from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.queue import (
    ObsoleteTermError,
    PendingProposal,
    PendingQueue,
    QueueFullError,
)
from src.ordering.wall_clock import WallClock
from src.replication.schema import initialize
from src.replication.storage import SQLiteStore, StorageError


class ManualTime:
    """Inject monotonic seconds; no sleep-based batching assertions."""

    def __init__(self, value=0.0):
        self.value = value

    def __call__(self):
        return self.value


def book(request_id="req-1", event_id="event-1", seat_id="A01"):
    return Command(
        type=CommandType.BOOK,
        payload={
            "request_id": request_id,
            "client_id": "client-1",
            "event_id": event_id,
            "seat_id": seat_id,
        },
    )


def read_seats(request_id="read-1"):
    return Command(
        type=CommandType.READ_SEATS,
        payload={"request_id": request_id, "event_id": "event-1"},
    )


def read_request(request_id="read-2"):
    return Command(
        type=CommandType.READ_REQUEST,
        payload={"request_id": request_id, "target_request_id": "previous-id"},
    )


def finish(proposals):
    """Test consumer disposes of its own still-pending futures."""

    for proposal in proposals:
        if not proposal.future.done():
            proposal.future.cancel()


@pytest.fixture
def store(tmp_path):
    with closing(sqlite3.connect(tmp_path / "node.sqlite3")) as db:
        initialize(db)
        yield SQLiteStore(db)


@pytest.fixture
def clock(store):
    return PersistentLamportClock(store)


@pytest.fixture
def now():
    return ManualTime()


@pytest.mark.parametrize(
    "command",
    [
        book(),
        book("  id  ", "nonexistent-event", "nonexistent-seat"),
        read_seats(),
        read_request(),
    ],
)
def test_pq01_owned_client_proposal(store, clock, now, command):
    queue = PendingQueue("node-1", clock, time_source=now)
    original_payload = command.payload.copy()
    command.ordering_key = OrderingKey(
        logical_timestamp=999, node_id="remote-node", request_id="other-id"
    )
    original_key = command.ordering_key

    async def scenario():
        future = queue.enqueue(command, 4)
        assert future.get_loop() is asyncio.get_running_loop()
        assert not future.done()
        assert clock.value == store.load_clock() == 1
        assert command.ordering_key is original_key
        assert original_key.logical_timestamp == 999
        assert command.payload == original_payload

        # Caller mutations after admission cannot change the owned snapshot.
        command.payload["request_id"] = "mutated"
        original_key.logical_timestamp = 1000
        original_key.request_id = "mutated"
        now.value = 0.005
        proposals = queue.drain(4)
        assert len(proposals) == 1
        proposal = proposals[0]
        assert proposal.term == 4
        assert proposal.command is not command
        assert proposal.command.payload == original_payload
        assert proposal.command.ordering_key == OrderingKey(
            logical_timestamp=1,
            node_id="node-1",
            request_id=original_payload["request_id"],
        )
        assert proposal.future is future
        assert not future.done()
        finish(proposals)

    asyncio.run(scenario())


def test_pq02_shared_durable_clock_with_rpc_events(store, clock, now):
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)
    hooks = RpcOrderingHooks("node-1", clock)

    async def scenario():
        f1 = queue.enqueue(book("a"), 1)
        assert clock.value == store.load_clock() == 1

        outgoing = hooks.stamp(
            RequestVote(term=1, candidate_id="node-1", last_log_index=0, last_log_term=0)
        )
        assert outgoing.lamport == clock.value == store.load_clock() == 2
        hooks.observe(
            RpcEnvelope[VoteResponse](
                message_id="remote-response",
                sender_id="node-2",
                lamport=17,
                correlation_id=outgoing.message_id,
                payload=VoteResponse(term=1, vote_granted=True),
            )
        )
        assert clock.value == store.load_clock() == 18

        f2 = queue.enqueue(read_seats("b"), 1)
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f1, f2]
        assert [p.command.ordering_key.logical_timestamp for p in proposals] == [1, 19]
        assert clock.value == store.load_clock() == 19
        assert all(not p.future.done() for p in proposals)
        assert not store.entries_from(1)
        finish(proposals)

    asyncio.run(scenario())


def test_pq03_pq04_sort_timestamp_request_id_and_stable_ties(clock, now, monkeypatch):
    # Deliberately synthetic ticks exercise the sorter independently of a
    # real clock's strictly increasing timestamps.
    timestamps = iter([9, 3, 3, 3, 5, 3])
    monkeypatch.setattr(clock, "tick", lambda: next(timestamps))
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)

    async def scenario():
        futures = [
            queue.enqueue(book(request_id), 1)
            for request_id in ("a", "z", "a", "a", "b", "m")
        ]
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [
            futures[i] for i in (2, 3, 5, 1, 4, 0)
        ]
        assert all(not future.done() for future in futures)
        assert len(set(futures)) == 6
        assert queue.drain(1) == []
        finish(proposals)

    asyncio.run(scenario())


def test_pq04_order_key_contains_node_id():
    # A production queue has one fixed node_id. Exercise this component of
    # the ordering tuple with synthetic proposal records, not a second clock.
    async def scenario():
        loop = asyncio.get_running_loop()
        records = []
        for i, node in enumerate(("node-z", "node-a")):
            command = book("same")
            command.ordering_key = OrderingKey(
                logical_timestamp=3, node_id=node, request_id="same"
            )
            records.append(PendingProposal(command, 1, loop.create_future(), 0, i))
        assert sorted(records, key=PendingQueue._ordering_tuple) == records[::-1]
        finish(records)

    asyncio.run(scenario())


def test_pq05_default_capacity_and_no_future_or_tick_on_overload(store, clock, now, monkeypatch):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        futures = [queue.enqueue(book(str(i)), 1) for i in range(256)]
        loop = asyncio.get_running_loop()

        def unexpected_future():
            pytest.fail("Overload must not create a future")

        with monkeypatch.context() as patch:
            patch.setattr(loop, "create_future", unexpected_future)
            with pytest.raises(QueueFullError):
                queue.enqueue(book("overflow"), 1)

        assert store.load_clock() == clock.value == 256
        assert all(not future.done() for future in futures)
        result = []
        for _ in range(8):
            batch = queue.drain(1)
            assert len(batch) == 32
            result.extend(batch)
        assert [p.future for p in result] == futures
        assert queue.drain(1) == []
        finish(result)

    asyncio.run(scenario())


def test_pq06_pq08_full_batch_early_and_remainder_own_deadline(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        futures = [queue.enqueue(book(str(i)), 1) for i in range(32)]
        # Full batch can be drained before the 5ms deadline.
        now.value = 0.002
        last = queue.enqueue(book("last"), 1)

        first_batch = queue.drain(1)
        assert [p.future for p in first_batch] == futures
        assert queue.drain(1) == []
        now.value = 0.006999
        assert queue.drain(1) == []
        now.value = 0.002 + 0.005
        last_batch = queue.drain(1)
        assert [p.future for p in last_batch] == [last]
        assert queue.drain(1) == []
        finish(first_batch + last_batch)

    asyncio.run(scenario())


def test_pq07_exact_deadline_late_arrivals_do_not_extend_closed_batch(clock, now):
    queue = PendingQueue(
        "node-1", clock, capacity=8, max_batch_size=4, time_source=now
    )

    async def scenario():
        f0 = queue.enqueue(book("oldest"), 1)
        now.value = 0.004999
        assert queue.drain(1) == []
        now.value = 0.005
        f1 = queue.enqueue(book("exact-deadline"), 1)
        now.value = 0.005001
        later = [queue.enqueue(book(f"later-{i}"), 1) for i in range(4)]
        # Even if a full batch is present, late arrivals cannot join a
        # window that already expired.
        first = queue.drain(1)
        assert [p.future for p in first] == [f0, f1]
        second = queue.drain(1)
        assert [p.future for p in second] == later
        assert queue.drain(1) == []
        finish(first + second)

    asyncio.run(scenario())


def test_pq07_zero_window_is_immediate_and_does_not_absorb_late_arrivals(clock, now):
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)

    async def scenario():
        f1 = queue.enqueue(book("first"), 1)
        f2 = queue.enqueue(book("same-time"), 1)
        now.value = 0.001
        f3 = queue.enqueue(book("later"), 1)
        first = queue.drain(1)
        assert [p.future for p in first] == [f1, f2]
        second = queue.drain(1)
        assert [p.future for p in second] == [f3]
        assert queue.drain(1) == []
        finish(first + second)

    asyncio.run(scenario())


def test_pq09_not_ready_and_cancellation_reanchors_earliest_live_arrival(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        assert queue.drain(1) == []
        f1 = queue.enqueue(book("first"), 1)
        now.value = 0.003
        f2 = queue.enqueue(book("second"), 1)
        assert queue.drain(1) == []
        assert not f1.done() and not f2.done()
        f1.cancel()
        now.value = 0.005
        assert queue.drain(1) == []
        now.value = 0.003 + 0.005
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f2]
        assert f1.cancelled()
        finish(proposals)

    asyncio.run(scenario())


def test_pq10_invalidate_preserves_new_term_and_drained_ownership(clock, now):
    queue = PendingQueue(
        "node-1", clock, max_batch_size=1, time_source=now
    )

    async def scenario():
        transferred = queue.enqueue(book("already-drained"), 1)
        old = queue.drain(1)
        pending = queue.enqueue(book("obsolete"), 1)
        queue.invalidate(1)
        assert not pending.done()
        queue.invalidate(2)
        assert pending.cancelled()
        assert not transferred.done()
        current = queue.enqueue(book("current"), 2)

        queue.invalidate(2)
        queue.invalidate(1)
        queue.cancel_pending(1)
        assert queue.drain(1) == []
        with pytest.raises(ObsoleteTermError):
            queue.enqueue(book("stale"), 1)
        assert clock.value == 3
        assert not current.done()
        proposals = queue.drain(2)
        assert [p.future for p in proposals] == [current]
        assert queue.drain(2) == []

        queue.invalidate(3)
        assert not transferred.done() and not current.done()
        finish(old + proposals)

    asyncio.run(scenario())


def test_pq10_newer_admission_retires_old_only_after_validation_and_tick(clock, now):
    queue = PendingQueue(
        "node-1", clock, capacity=1, max_batch_size=1, time_source=now
    )

    async def scenario():
        old = queue.enqueue(book("old"), 1)
        with pytest.raises(ValueError):
            queue.enqueue(Command(type=CommandType.BOOK, payload={}), 2)
        assert not old.done()
        assert clock.value == 1
        with pytest.raises(QueueFullError):
            queue.enqueue(book("same-term-full"), 1)

        new = queue.enqueue(book("new"), 2)
        assert old.cancelled()
        assert not new.done()
        assert clock.value == 2
        assert queue.drain(1) == []

        proposals = queue.drain(2)
        assert [p.future for p in proposals] == [new]
        finish(proposals)

    asyncio.run(scenario())


def test_pq10_newer_drain_retires_old_and_cannot_reintroduce_term(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        old = queue.enqueue(book("old"), 3)
        assert queue.drain(4) == []
        assert old.cancelled()
        with pytest.raises(ObsoleteTermError):
            queue.enqueue(book("retired"), 3)
        assert clock.value == 1
        queue.invalidate(5)
        with pytest.raises(ObsoleteTermError):
            queue.enqueue(book("also-retired"), 4)
        f = queue.enqueue(book("current"), 5)
        queue.cancel_pending(5)
        assert f.cancelled()
        assert queue.drain(5) == []

    asyncio.run(scenario())


def test_pq10_same_term_loss_disposes_pending_not_transferred(clock, now):
    queue = PendingQueue(
        "node-1", clock, max_batch_size=1, time_source=now
    )

    async def scenario():
        f1 = queue.enqueue(book("old-drained"), 5)
        transferred = queue.drain(5)
        f2 = queue.enqueue(book("pending"), 5)
        queue.cancel_pending(5)
        queue.cancel_pending(5)
        assert f2.cancelled() and not f1.done()
        assert queue.drain(5) == []
        with pytest.raises(ObsoleteTermError):
            queue.enqueue(book("stale"), 4)

        # Only the real caller may reopen admission after checking role.
        f3 = queue.enqueue(book("new"), 6)
        queue.cancel_pending(5)
        assert not f3.done()
        queue.cancel_pending(6)
        assert f3.cancelled()
        finish(transferred)

    asyncio.run(scenario())


def test_pq11_canceled_and_completed_items_release_capacity(clock, now):
    queue = PendingQueue(
        "node-1", clock, capacity=2, max_batch_size=2, time_source=now
    )

    async def scenario():
        first = queue.enqueue(book("cancelled"), 1)
        second = queue.enqueue(book("already-done"), 1)
        first.cancel()
        # A completed caller-owned future must also be excluded safely.
        second.set_exception(RuntimeError("Caller abandoned proposal"))
        assert isinstance(second.exception(), RuntimeError)
        third = queue.enqueue(book("next"), 1)
        fourth = queue.enqueue(book("last"), 1)
        assert clock.value == 4
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [third, fourth]
        assert first.cancelled()
        assert queue.drain(1) == []
        finish(proposals)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "settings",
    [
        {"node_id": ""}, {"node_id": "  "}, {"node_id": 1}, {"node_id": None},
        {"clock": None}, {"clock": object()},
        {"capacity": 0}, {"capacity": True}, {"capacity": -1},
        {"capacity": 2.5}, {"capacity": "256"},
        {"max_batch_size": 0}, {"max_batch_size": True}, {"max_batch_size": 257},
        {"max_batch_size": 2.5}, {"max_batch_size": "32"},
        {"window_seconds": -0.001}, {"window_seconds": True},
        {"window_seconds": float("inf")}, {"window_seconds": float("nan")},
        {"window_seconds": "0.005"}, {"window_seconds": 10**400},
        {"time_source": 3},
    ],
)
def test_pq12_invalid_queue_settings(clock, settings):
    kwargs = {"node_id": "node-1", "clock": clock}
    kwargs.update(settings)
    with pytest.raises(ValueError):
        PendingQueue(**kwargs)
    assert clock.value == 0


@pytest.mark.parametrize("term", [0, -1, True, False, 1.0, "1", None, 2**63])
def test_pq12_invalid_term_leaves_live_proposals_untouched(clock, now, term):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        future = queue.enqueue(book(), 1)
        for operation in (
            lambda: queue.enqueue(book("invalid"), term),
            lambda: queue.drain(term),
            lambda: queue.invalidate(term),
            lambda: queue.cancel_pending(term),
        ):
            with pytest.raises(ValueError):
                operation()
            assert not future.done()
            assert clock.value == 1

        now.value = 0.005
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [future]
        finish(proposals)

    asyncio.run(scenario())


def test_pq12_maximum_valid_term(clock, now):
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)

    async def scenario():
        future = queue.enqueue(book(), 2**63 - 1)
        proposals = queue.drain(2**63 - 1)
        assert proposals[0].term == 2**63 - 1
        assert proposals[0].future is future
        finish(proposals)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "command",
    [
        None,
        {},
        Command(type=CommandType.NOOP, payload={}),
        Command(type=CommandType.BOOK, payload={}),
        book().model_copy(update={"payload": {**book().payload, "extra": "x"}}),
        book().model_copy(update={"payload": {**book().payload, "seat_id": 1}}),
        book().model_copy(update={"payload": {**book().payload, "request_id": ""}}),
        book().model_copy(update={"type": "BOOK"}),
        book().model_copy(update={"ordering_key": {"logical_timestamp": 2}}),
        book().model_copy(update={
            "ordering_key": OrderingKey.model_construct(
                logical_timestamp=-1, node_id="node-1", request_id="req"
            )
        }),
        book().model_copy(update={
            "ordering_key": OrderingKey.model_construct(
                logical_timestamp=True, node_id="node-1", request_id="req"
            )
        }),
        Command(type=CommandType.READ_SEATS, payload={"request_id": "x"}),
        Command(type=CommandType.READ_SEATS, payload={"request_id": " ", "event_id": "e"}),
        Command(type=CommandType.READ_SEATS, payload={"request_id": "x", "event_id": 1}),
        Command(type=CommandType.READ_SEATS, payload={
            "request_id": "x", "event_id": "e", "extra": "x"
        }),
        Command(type=CommandType.READ_REQUEST, payload={"request_id": "x"}),
        Command(type=CommandType.READ_REQUEST, payload={
            "request_id": "x", "target_request_id": ""
        }),
        Command(type=CommandType.READ_REQUEST, payload={
            "request_id": "x", "target_request_id": ["nested"]
        }),
        Command(type=CommandType.READ_REQUEST, payload={
            "request_id": "x", "target_request_id": "r", "extra": "x"
        }),
    ],
)
def test_pq12_reject_invalid_command_without_tick_or_future(store, clock, now, monkeypatch, command):
    queue = PendingQueue(
        "node-1", clock, capacity=2, max_batch_size=1, time_source=now
    )

    async def scenario():
        pending = queue.enqueue(book("valid"), 1)
        loop = asyncio.get_running_loop()

        def unexpected_future():
            pytest.fail("Invalid admission must not create a future")

        with monkeypatch.context() as patch:
            patch.setattr(loop, "create_future", unexpected_future)
            with pytest.raises(ValueError):
                queue.enqueue(command, 2)

        assert clock.value == store.load_clock() == 1
        assert not pending.done()
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [pending]
        assert queue.drain(2) == []
        finish(proposals)

    asyncio.run(scenario())


@pytest.mark.parametrize("target", ["command", "ordering-key"])
def test_pq12_reject_injected_model_fields(clock, now, target):
    queue = PendingQueue("node-1", clock, time_source=now)
    command = book()
    command.ordering_key = OrderingKey(
        logical_timestamp=2, node_id="node-2", request_id="original"
    )
    model = command if target == "command" else command.ordering_key
    model.__dict__["unexpected"] = True

    async def scenario():
        with pytest.raises(ValueError):
            queue.enqueue(command, 1)
        assert clock.value == 0
        assert queue.drain(1) == []

    asyncio.run(scenario())


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -float("inf"), True, None, "0.0", 10**400])
def test_pq12_invalid_monotonic_time_never_ticks(clock, now, value):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        now.value = value
        with pytest.raises(ValueError):
            queue.enqueue(book(), 1)
        assert clock.value == 0
        assert queue.drain(1) == []

    asyncio.run(scenario())


def test_pq12_backward_time_and_invalid_drain_leave_pending_intact(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        now.value = 1.0
        f = queue.enqueue(book("first"), 1)
        now.value = 0.9
        with pytest.raises(ValueError):
            queue.enqueue(book("backwards"), 1)
        with pytest.raises(ValueError):
            queue.drain(1)
        now.value = float("nan")
        with pytest.raises(ValueError):
            queue.drain(1)
        assert clock.value == 1 and not f.done()
        now.value = 1.0 + 0.005
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f]
        finish(proposals)

    asyncio.run(scenario())


@pytest.mark.parametrize("persist_before_failure", [False, True])
def test_pq13_storage_failure_leaves_no_new_item_or_term(
    store, clock, now, monkeypatch, persist_before_failure
):
    queue = PendingQueue(
        "node-1", clock, max_batch_size=1, time_source=now
    )
    persist = store.persist_clock

    def fail(value):
        if persist_before_failure:
            persist(value)
        raise StorageError("Injected clock persistence failure")

    async def scenario():
        f = queue.enqueue(book("valid"), 1)
        with monkeypatch.context() as patch:
            patch.setattr(store, "persist_clock", fail)
            with pytest.raises(StorageError, match="Injected clock"):
                queue.enqueue(book("failed-new-term"), 2)

        assert store.load_clock() == (2 if persist_before_failure else 1)
        with pytest.raises(StorageError):
            queue.enqueue(book("clock-unavailable"), 1)
        assert not f.done()
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f]
        assert queue.drain(2) == []
        finish(proposals)

    asyncio.run(scenario())


def test_pq13_clock_maximum_and_exhaustion(store, now):
    store.persist_clock(PersistentLamportClock.MAX_TIMESTAMP - 1)
    clock = PersistentLamportClock(store)
    queue = PendingQueue(
        "node-1", clock, max_batch_size=1, time_source=now
    )

    async def scenario():
        future = queue.enqueue(book("last"), 1)
        with pytest.raises(OverflowError):
            queue.enqueue(book("exhausted"), 2)
        assert clock.value == store.load_clock() == PersistentLamportClock.MAX_TIMESTAMP
        assert not future.done()
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [future]
        assert proposals[0].command.ordering_key.logical_timestamp == clock.MAX_TIMESTAMP
        assert queue.drain(2) == []
        finish(proposals)

    asyncio.run(scenario())


@pytest.mark.parametrize("invalid_tick", [0, -1, True, "1", 2**63])
def test_pq13_reject_impossible_clock_return_without_new_pending_item(
    clock, now, monkeypatch, invalid_tick
):
    queue = PendingQueue("node-1", clock, max_batch_size=1, time_source=now)

    async def scenario():
        f = queue.enqueue(book("valid"), 1)
        monkeypatch.setattr(clock, "tick", lambda: invalid_tick)
        with pytest.raises(ValueError, match="timestamp"):
            queue.enqueue(book("bad-clock"), 2)
        assert not f.done()
        assert clock.value == 1
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f]
        assert queue.drain(2) == []
        finish(proposals)

    asyncio.run(scenario())


def test_pq14_wall_clock_skew_does_not_change_monotonic_batch(clock, now):
    wall = WallClock(time_source=lambda: 1000.0)
    queue = PendingQueue("node-1", clock, time_source=now)

    async def scenario():
        f1 = queue.enqueue(book("first"), 1)
        wall.set_offset(10_000)
        assert wall.now() == 1010
        now.value = 0.004
        f2 = queue.enqueue(book("second"), 1)
        assert queue.drain(1) == []
        wall.set_offset(-10_000)
        assert wall.now() == 990
        assert queue.drain(1) == []
        now.value = 0.005
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [f1, f2]
        assert [p.command.ordering_key.logical_timestamp for p in proposals] == [1, 2]
        finish(proposals)

    asyncio.run(scenario())


def test_pq15_real_sqlite_restart_durable_timestamp_volatile_queue(tmp_path):
    path = tmp_path / "restart.sqlite3"

    async def scenario():
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
            store = SQLiteStore(db)
            clock = PersistentLamportClock(store)
            queue = PendingQueue("node-1", clock, time_source=ManualTime())
            old_future = queue.enqueue(book("retry-id"), 1)
            assert not old_future.done()
            assert store.load_clock() == 1
            assert store.entries_from(1) == []
            before_tables = set(db.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ))

        # Close the original connection while its volatile proposal is
        # still pending. Reconstruct a node with only its durable state.
        try:
            with closing(sqlite3.connect(path)) as db:
                initialize(db)
                restarted_store = SQLiteStore(db)
                restarted_clock = PersistentLamportClock(restarted_store)
                assert restarted_clock.value == 1
                restarted = PendingQueue(
                    "node-1", restarted_clock,
                    window_seconds=0, time_source=ManualTime(),
                )
                assert restarted.drain(2) == []
                f = restarted.enqueue(book("retry-id"), 2)
                proposals = restarted.drain(2)
                assert len(proposals) == 1
                proposal = proposals[0]
                assert proposal.command.ordering_key.logical_timestamp == 2
                assert proposal.command.ordering_key.request_id == "retry-id"
                assert proposal.future is f and not f.done()
                assert proposal.future is not old_future
                assert not old_future.done()
                assert restarted_store.load_clock() == 2
                assert restarted_store.entries_from(1) == []
                assert set(db.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table'"
                )) == before_tables
                finish(proposals)
        finally:
            # Dispose of the old process's simulated volatile future.
            queue.cancel_pending(1)
            assert old_future.cancelled()

    asyncio.run(scenario())


def test_pq16_future_ownership_passes_to_consensus_consumer(clock, now):
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)

    async def scenario():
        future = queue.enqueue(book("once"), 7)
        assert not future.done()
        proposals = queue.drain(7)
        assert proposals[0].future is future
        assert not future.done()
        queue.invalidate(8)
        queue.cancel_pending(8)
        assert not future.done()
        # Only a test consumer standing in for consensus supplies a result.
        outcome = object()
        proposals[0].future.set_result(outcome)
        assert await future is outcome
        assert queue.drain(8) == []

    asyncio.run(scenario())


def test_pq16_cancel_after_drain_does_not_requeue_or_mutate_command(clock, now):
    queue = PendingQueue("node-1", clock, window_seconds=0, time_source=now)

    async def scenario():
        future = queue.enqueue(book(), 1)
        proposals = queue.drain(1)
        saved_command = proposals[0].command.model_copy(deep=True)
        future.cancel()
        queue.invalidate(2)
        assert proposals[0].future.cancelled()
        assert proposals[0].command == saved_command
        assert queue.drain(2) == []

    asyncio.run(scenario())


def test_pq16_operations_require_running_event_loop(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)
    for operation in (
        lambda: queue.enqueue(book(), 1),
        lambda: queue.drain(1),
        lambda: queue.invalidate(1),
        lambda: queue.cancel_pending(1),
    ):
        with pytest.raises(RuntimeError):
            operation()
    assert clock.value == 0


def test_pq16_cross_loop_and_cross_thread_rejected(clock, now):
    queue = PendingQueue("node-1", clock, time_source=now)

    async def use_from_wrong_owner():
        for operation in (
            lambda: queue.enqueue(book("wrong-owner"), 2),
            lambda: queue.drain(2),
            lambda: queue.invalidate(2),
            lambda: queue.cancel_pending(2),
        ):
            with pytest.raises(RuntimeError, match="across"):
                operation()

    async def owner_scenario():
        future = queue.enqueue(book("right-owner"), 1)
        await asyncio.to_thread(lambda: asyncio.run(use_from_wrong_owner()))
        assert not future.done()
        assert clock.value == 1
        now.value = 0.005
        proposals = queue.drain(1)
        assert [p.future for p in proposals] == [future]
        finish(proposals)

    asyncio.run(owner_scenario())
    asyncio.run(use_from_wrong_owner())
    assert clock.value == 1


def test_pq16_concurrent_tasks_serialized_admission_and_capacity(store, clock, now):
    queue = PendingQueue(
        "node-1", clock, capacity=32, max_batch_size=8, window_seconds=0,
        time_source=now,
    )

    async def scenario():
        lock = asyncio.Lock()

        async def submit(i):
            async with lock:
                try:
                    return queue.enqueue(book(f"request-{i}"), 1)
                except QueueFullError:
                    return None

        results = await asyncio.gather(*(submit(i) for i in range(48)))
        futures = [future for future in results if future is not None]
        assert len(futures) == len(set(futures)) == 32
        assert results.count(None) == 16
        assert store.load_clock() == clock.value == 32
        assert all(not f.done() for f in futures)

        drained = []
        for _ in range(4):
            async with lock:
                batch = queue.drain(1)
            assert len(batch) == 8
            drained.extend(batch)
        assert set(p.future for p in drained) == set(futures)
        assert [p.command.ordering_key.logical_timestamp for p in drained] == list(
            range(1, 33)
        )
        assert queue.drain(1) == []
        assert all(not p.future.done() for p in drained)
        finish(drained)

    asyncio.run(scenario())
