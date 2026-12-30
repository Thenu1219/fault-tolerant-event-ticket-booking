"""PA01–PA12: raw validation and historical compatibility."""

import asyncio
import json
import sqlite3
from contextlib import closing

import pytest

from src.common.schemas import Command, CommandType, LogEntry, OrderingKey
from src.ordering.persistent_clock import PersistentLamportClock
from src.ordering.queue import PendingQueue
from src.replication.commands import (
    owned_client_command, parse_booking_request, parse_read_payload, validate_command,
)
from src.replication.recovery import restore_and_replay, state_digest
from src.replication.schema import initialize
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import SQLiteStore


def book(**changes):
    return Command(type=CommandType.BOOK, payload={
        "request_id": "r", "client_id": "c", "event_id": "event-1", "seat_id": "A01",
        **changes,
    }, ordering_key=OrderingKey(logical_timestamp=7, node_id="node1", request_id="r"))


def read():
    return Command(type=CommandType.READ_SEATS, payload={"request_id": "read", "event_id": "event-1"})


@pytest.mark.parametrize("kind", ["dict", "copy", "extra", "missing", "type"])
@pytest.mark.parametrize("factory,parser", [
    (book, parse_booking_request), (read, lambda c: parse_read_payload(c, "event_id")),
])
def test_pa01_raw_command(kind, factory, parser):
    c = factory()
    if kind == "dict":
        vars(c)["injected"] = 1
    elif kind == "copy":
        c = c.model_copy(update={"injected": 1})
    elif kind == "extra":
        object.__setattr__(c, "__pydantic_extra__", {"injected": 1})
    elif kind == "missing":
        del vars(c)["ordering_key"]
    else:
        c.type = c.type.value
    before = dict(vars(c))
    for check in (validate_command, parser, owned_client_command):
        with pytest.raises(ValueError):
            check(c)
    assert vars(c) == before


@pytest.mark.parametrize("kind", ["dict", "copy", "boolean", "missing", "native", "extra"])
def test_pa02_raw_key(kind):
    c = book()
    key = c.ordering_key
    if kind == "dict":
        vars(key)["injected"] = 1
    elif kind == "copy":
        c.ordering_key = key.model_copy(update={"injected": 1})
    elif kind == "boolean":
        key.logical_timestamp = True
    elif kind == "missing":
        del vars(key)["node_id"]
    elif kind == "native":
        c.ordering_key = key.model_dump()
    else:
        object.__setattr__(key, "__pydantic_extra__", {"injected": 1})
    for check in (validate_command, parse_booking_request, owned_client_command):
        with pytest.raises(ValueError):
            check(c)


@pytest.mark.parametrize("kind", ["entry", "extra", "nested", "key", "native", "bool", "missing"])
def test_pa03_pa04_malformed_later_entry_never_begins(tmp_path, kind):
    with closing(sqlite3.connect(tmp_path / "node.db")) as db:
        initialize(db)
        store = SQLiteStore(db)
        store.persist_term_vote(1, None)
        e = LogEntry(index=2, term=1, command=book())
        if kind == "entry":
            vars(e)["injected"] = "x"
        elif kind == "extra":
            object.__setattr__(e, "__pydantic_extra__", {"injected": 1})
        elif kind == "nested":
            e.command = e.command.model_copy(update={"injected": True})
        elif kind == "key":
            vars(e.command.ordering_key)["injected"] = 1
        elif kind == "native":
            e.command = e.command.model_dump()
        elif kind == "bool":
            e.term = True
        else:
            del vars(e)["command"]
        before = store.load(), store.load_clock(), state_digest(db)
        trace = []
        db.set_trace_callback(trace.append)
        with pytest.raises(ValueError, match="Invalid log entry"):
            store.append_or_replace(0, 0, [LogEntry(index=1, term=1, command=book()), e])
        db.set_trace_callback(None)
        assert not any("BEGIN" in statement.upper() for statement in trace)
        assert (store.load(), store.load_clock(), state_digest(db)) == before
        assert store.entries_from(1) == []


@pytest.mark.parametrize("command", [book(), read(), Command(type=CommandType.NOOP, payload={})])
def test_pa05_valid_serialization(tmp_path, command):
    with closing(sqlite3.connect(tmp_path / "node.db")) as db:
        initialize(db)
        store = SQLiteStore(db)
        store.persist_term_vote(1, None)
        expected = json.dumps(command.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        assert store.append_or_replace(0, 0, [LogEntry(index=1, term=1, command=command)])
        assert db.execute("SELECT command_json FROM raft_log").fetchone() == (expected,)
        assert store.entries_from(1)[0].command == command


@pytest.mark.parametrize("value", [None, 1, True, [], {}, OrderingKey(logical_timestamp=0, node_id="n", request_id="r")])
def test_pa06_wrong_native_payload(value):
    c = book()
    c.payload["client_id"] = value
    with pytest.raises(ValueError, match="Invalid booking command payload"):
        validate_command(c)


@pytest.mark.parametrize("field", ["request_id", "client_id", "event_id", "seat_id"])
@pytest.mark.parametrize("value", ["", " ", "\u2003", "\ud800"])
def test_pa07_pa12_blank_and_unicode_no_tick(tmp_path, field, value):
    async def scenario():
        with closing(sqlite3.connect(tmp_path / "node.db")) as db:
            initialize(db)
            store = SQLiteStore(db)
            clock = PersistentLamportClock(store)
            queue = PendingQueue("node1", clock)
            c = book()
            c.payload[field] = value
            before = store.load(), store.load_clock(), state_digest(db)
            with pytest.raises(ValueError):
                owned_client_command(c)
            with pytest.raises(ValueError):
                queue.enqueue(c, term=1)
            assert (store.load(), store.load_clock(), state_digest(db)) == before
            f = queue.enqueue(book(), term=1)
            assert store.load_clock() == before[1] + 1
            f.cancel()
    asyncio.run(scenario())


@pytest.mark.parametrize("command", [
    Command(type=CommandType.NOOP, payload={}),
    Command(type=CommandType.READ_SEATS, payload={"request_id": " ", "event_id": "x"}),
    Command(type=CommandType.READ_REQUEST, payload={"request_id": "r", "target_request_id": "\u2003"}),
])
def test_pa08_no_invalid_read_or_noop_client(command):
    with pytest.raises(ValueError):
        owned_client_command(command)


def test_pa09_exact_owned_values_fresh_queue_key(tmp_path):
    async def scenario():
        with closing(sqlite3.connect(tmp_path / "node.db")) as db:
            initialize(db)
            store = SQLiteStore(db)
            queue = PendingQueue("node1", PersistentLamportClock(store), window_seconds=0)
            c = book(request_id="  /Ä中 ", client_id=" C ")
            copy = owned_client_command(c)
            assert copy == c and copy is not c and copy.payload is not c.payload
            future = queue.enqueue(c, term=1)
            c.payload["request_id"] = "mutated"
            item, = queue.drain(term=1)
            assert item.command.payload == copy.payload
            assert item.command.ordering_key.logical_timestamp == 1
            assert item.command.ordering_key.request_id == copy.payload["request_id"]
            future.cancel()
    asyncio.run(scenario())


def test_pa10_pa11_legacy_history_reopen_and_replica(tmp_path):
    c = book(event_id=" ")
    validate_command(c)
    with pytest.raises(ValueError):
        owned_client_command(c)
    results = []
    for name in ("leader", "follower"):
        path = tmp_path / f"{name}.db"
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
            store = SQLiteStore(db)
            store.persist_term_vote(1, None)
            entries = [LogEntry(index=i, term=1, command=c) for i in (1, 2)]
            assert store.append_or_replace(0, 0, entries)
            store.persist_commit(2)
            applied = BookingStateMachine(db).apply_through(2)
            assert [r.outcome_code for r in applied] == ["EVENT_NOT_FOUND"] * 2
            assert [r.replayed for r in applied] == [False, True]
            assert applied[0].original_applied_index == applied[1].original_applied_index == 1
            results.append(state_digest(db))
        with closing(sqlite3.connect(path)) as db:
            initialize(db)
            assert restore_and_replay(db).last_applied == 2
            assert state_digest(db) == results[-1]
    assert results[0] == results[1]


# Reuse the existing real SQLite follower controller fixture without editing it.
from test_append import append_node, make_request


def test_pa11_actual_append_legacy_and_malformed_peer(append_node):
    controller, state, store, _, _ = append_node
    legacy = book(event_id=" ")
    legacy.ordering_key.node_id = "node-2"
    entry = LogEntry(index=1, term=2, command=legacy)
    request = make_request(entries=[entry], leader_commit=1)
    result = asyncio.run(controller.on_append(request))
    assert result.success
    assert store.entries_from(1) == [entry]
    assert store.load().last_applied == 1
    before = store.load(), store.load_clock()
    invalid = LogEntry(index=2, term=2, command=book())
    vars(invalid.command.ordering_key)["unexpected"] = True
    with pytest.raises(ValueError):
        asyncio.run(controller.on_append(make_request(
            prev_log_index=1, prev_log_term=2, entries=[invalid], leader_commit=2,
        )))
    assert (store.load(), store.load_clock()) == before
