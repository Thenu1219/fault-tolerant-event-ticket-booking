"""DI01–DI28: durable ownership, canonical SQLite schema and offline adoption."""

import asyncio
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from src.common.schemas import Command, CommandType, LogEntry, OrderingKey
from src.config import NodeConfig
from src.consensus.election import ElectionController
from src.node import NodeRuntime, NodeUnavailable
from src.ordering.hooks import RpcOrderingHooks
from src.replication.migrate_identity import adopt_legacy_database
from src.replication.recovery import (
    restore_and_replay,
    state_digest,
    validate_recovery_state,
)
from src.replication.schema import (
    BOUND_TABLES, IDENTITY_STATEMENT, LEGACY_SCHEMA_VERSION, REQUIRED_TABLES,
    SCHEMA_STATEMENTS, SCHEMA_VERSION, DatabaseIdentity, _seed_database,
    initialize, validate_schema,
)
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import SQLiteStore, StorageError


MEMBERS = ("node1", "node2", "node3")
OWNER = DatabaseIdentity.from_members("node1", MEMBERS)
OTHER = DatabaseIdentity.from_members("node2", MEMBERS)
ROOT = Path(__file__).resolve().parents[2]


def snapshot(db):
    """Compare logical rows, schema and persistent journal mode."""
    schema = db.execute(
        "SELECT type,name,tbl_name,sql FROM main.sqlite_schema ORDER BY type,name"
    ).fetchall()
    present = {row[1] for row in schema if row[0] == "table"}
    rows = {
        table: sorted(db.execute(f"SELECT * FROM main.{table}").fetchall(), key=repr)
        for table in BOUND_TABLES & present
    }
    return schema, rows, db.execute("PRAGMA main.journal_mode").fetchone()[0]


def file_snapshot(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        result = snapshot(db)
        db.rollback()
        return result


def membership(size=3):
    return {f"node{i}": f"http://127.0.0.1:{8000+i}" for i in range(1, size+1)}


def entry(index, rid, seat):
    return LogEntry(index=index, term=1, command=Command(
        type=CommandType.BOOK,
        payload={"request_id": rid, "client_id": "identity-test",
                 "event_id": "event-1", "seat_id": seat},
        ordering_key=OrderingKey(logical_timestamp=index+10, node_id="node1", request_id=rid),
    ))


def history(db):
    """One applied booking, one unapplied committed booking, one uncommitted retry."""
    store = SQLiteStore(db)
    store.persist_term_vote(1, "node2")
    entries = [entry(1, "first", "A01"), entry(2, "second", "A02"), entry(3, "first", "A01")]
    assert store.append_or_replace(0, 0, entries)
    store.persist_commit(2)
    BookingStateMachine(db).apply_through(1)
    store.persist_clock(57)
    return entries


@pytest.fixture
def bound(tmp_path):
    with closing(sqlite3.connect(tmp_path / "bound.sqlite3")) as db:
        initialize(db, identity=OWNER)
        yield db


@pytest.fixture
def legacy(tmp_path):
    with closing(sqlite3.connect(tmp_path / "legacy.sqlite3")) as db:
        initialize(db)
        yield db


@pytest.mark.parametrize("identity,version,tables", [
    (None, LEGACY_SCHEMA_VERSION, REQUIRED_TABLES),
    (OWNER, SCHEMA_VERSION, BOUND_TABLES),
])
def test_di01_di02_fresh_schema(tmp_path, identity, version, tables):
    with closing(sqlite3.connect(tmp_path / "fresh.sqlite3")) as db:
        initialize(db, identity=identity)
        assert validate_schema(db, identity=identity) == version
        assert set(snapshot(db)[1]) == tables
        assert len(snapshot(db)[1]["seats"]) == 100
        assert db.execute("PRAGMA foreign_keys").fetchone() == (1,)
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        assert db.execute("PRAGMA synchronous").fetchone() == (2,)
        assert db.execute("SELECT * FROM state_metadata").fetchone() == (1, 0, version)
        assert db.execute("SELECT * FROM raft_metadata").fetchone() == (1, 0, None, 0)
        assert db.execute("SELECT * FROM clock_metadata").fetchone() == (1, 0)
        if identity is not None:
            assert db.execute("SELECT * FROM node_identity").fetchone() == (
                1, "node1", '["node1","node2","node3"]'
            )


def test_di03_reopen_with_member_order_and_endpoint_change(tmp_path):
    p = tmp_path / "owned.db"
    with closing(sqlite3.connect(p)) as db:
        initialize(db, identity=OWNER)
        history(db)
        before = snapshot(db)
    changed_urls = {
        "node3": "http://new3:8203", "node1": "http://new1:8201",
        "node2": "http://new2:8202",
    }
    config = NodeConfig(node_id="node1", cluster_members=changed_urls, db_path=p)
    with closing(sqlite3.connect(p)) as db:
        before_changes = db.total_changes
        initialize(db, identity=DatabaseIdentity.from_members(config.node_id, config.cluster_members))
        assert db.total_changes == before_changes
        assert snapshot(db) == before


def test_di04_di28_local_identity_and_metadata_excluded_from_digest(tmp_path, bound):
    p = tmp_path / "other.db"
    with closing(sqlite3.connect(p)) as other:
        initialize(other, identity=OTHER)
        seed = state_digest(bound)
        assert seed == state_digest(other)
        assert bound.execute("SELECT node_id FROM node_identity").fetchone() == ("node1",)
        assert other.execute("SELECT node_id FROM node_identity").fetchone() == ("node2",)
        history(bound)
        history(other)
        SQLiteStore(other).persist_term_vote(2, None)
        SQLiteStore(other).persist_clock(99)
        assert state_digest(bound) == state_digest(other) != seed
        restore_and_replay(other, identity=OTHER)
        assert state_digest(other) != state_digest(bound)


@pytest.mark.parametrize("original,expected", [
    (OWNER, OTHER),
    (OWNER, DatabaseIdentity.from_members("node1", ("node1", "node2", "new"))),
    (OWNER, DatabaseIdentity.from_members("node1", ("node1", "node2", "node3", "node4", "node5"))),
    (DatabaseIdentity.from_members("node1", ("node1", "node2", "node3", "node4", "node5")), OWNER),
    (DatabaseIdentity.from_members("node1", ("node1", "node2", "node3", "node4", "node5")),
     DatabaseIdentity.from_members("node1", ("node1", "node2", "node3", "node4", "new"))),
])
def test_di05_di06_refuse_wrong_owner_or_membership(tmp_path, original, expected):
    with closing(sqlite3.connect(tmp_path / "wrong.db")) as db:
        initialize(db, identity=original)
        history(db)
        db.execute("PRAGMA journal_mode=DELETE")
        before = snapshot(db)
        with pytest.raises(RuntimeError, match="identity mismatch|membership mismatch"):
            initialize(db, identity=expected)
        with pytest.raises(StorageError, match="identity mismatch|membership mismatch"):
            restore_and_replay(db, identity=expected)
        assert snapshot(db) == before


@pytest.mark.parametrize("node,members", [
    ("absent", MEMBERS), ("node1", ("node1", "node1", "node3")),
    ("node1", ("node1", "node2")), ("node1", "abc"),
    ("node1", ("node1", "node2", 3)), (" ", MEMBERS),
    ("node1", ("node1", "node2", "\t")), ("node1", ("node1", "node2", "\ud800")),
    ("\ud800", ("\ud800", "node2", "node3")), (True, MEMBERS),
    ("node1", None),
])
def test_di07_invalid_members(node, members):
    with pytest.raises(ValueError):
        DatabaseIdentity.from_members(node, members)


def test_di07_identity_is_immutable_exact_and_boundary_revalidates(tmp_path):
    i = DatabaseIdentity.from_members(" node1 ", ["node3", " node1 ", "Node2"])
    assert i.member_ids == (" node1 ", "Node2", "node3")
    with pytest.raises(FrozenInstanceError):
        i.node_id = "new"
    malformed = object.__new__(DatabaseIdentity)
    object.__setattr__(malformed, "node_id", "node1")
    object.__setattr__(malformed, "member_ids", ("node2", "node1", "node3"))
    with closing(sqlite3.connect(tmp_path / "forged.db")) as db:
        for bad in (malformed, object.__new__(DatabaseIdentity), object(), True):
            with pytest.raises(RuntimeError, match="Invalid database identity"):
                initialize(db, identity=bad)
            assert snapshot(db) == ([], {}, "delete")
            assert not db.in_transaction


@pytest.mark.parametrize("statement", [
    "DROP TABLE node_identity",
    "DELETE FROM node_identity",
    "UPDATE node_identity SET singleton=2",
    "INSERT INTO node_identity VALUES (2,'node1','[]')",
    "UPDATE node_identity SET node_id='node2'",
    "UPDATE node_identity SET node_id=' '",
    "UPDATE node_identity SET member_ids_json='not-json'",
    "UPDATE node_identity SET member_ids_json='[]'",
    """UPDATE node_identity SET member_ids_json='["node1", "node2", "node3"]'""",
    """UPDATE node_identity SET member_ids_json='["node2","node1","node3"]'""",
    """UPDATE node_identity SET member_ids_json='["node1","node1","node3"]'""",
    """UPDATE node_identity SET member_ids_json='["node1",2,"node3"]'""",
    """UPDATE node_identity SET member_ids_json='["node1","node2","new"]'""",
])
def test_di08_malformed_identity_metadata_rejected(bound, statement):
    bound.execute("PRAGMA journal_mode=DELETE")
    bound.execute("PRAGMA ignore_check_constraints=ON")
    with bound:
        bound.execute(statement)
    bound.execute("PRAGMA ignore_check_constraints=OFF")
    before = snapshot(bound)
    with pytest.raises(RuntimeError):
        initialize(bound, identity=OWNER)
    with pytest.raises(StorageError):
        restore_and_replay(bound, identity=OWNER)
    assert snapshot(bound) == before


@pytest.mark.parametrize("statement", [
    "DELETE FROM state_metadata",
    "UPDATE state_metadata SET schema_version=99",
    "UPDATE state_metadata SET schema_version='bad'",
    "UPDATE state_metadata SET schema_version=1.5",
    "UPDATE state_metadata SET schema_version=1",
    "DROP TABLE node_identity",
    "CREATE TABLE unwanted (x INTEGER)",
    "CREATE VIEW unwanted AS SELECT * FROM bookings",
    "CREATE INDEX unwanted ON bookings(client_id)",
    "CREATE TRIGGER unwanted AFTER INSERT ON events BEGIN SELECT 1; END",
])
def test_di09_unsupported_version_or_objects(bound, statement):
    bound.execute("PRAGMA ignore_check_constraints=ON")
    with bound:
        bound.execute(statement)
    bound.execute("PRAGMA ignore_check_constraints=OFF")
    before = snapshot(bound)
    with pytest.raises(RuntimeError):
        initialize(bound, identity=OWNER)
    with pytest.raises(StorageError):
        restore_and_replay(bound, identity=OWNER)
    assert snapshot(bound) == before


def test_di09_unreadable_schema_rejected_without_reseed(tmp_path):
    path = tmp_path / "unreadable.db"
    original = b"not a database" * 1024
    path.write_bytes(original)
    with closing(sqlite3.connect(path)) as db:
        with pytest.raises(RuntimeError, match="Could not validate database schema"):
            initialize(db, identity=OWNER)
        with pytest.raises(StorageError):
            restore_and_replay(db, identity=OWNER)
    assert path.read_bytes() == original


def test_di09_malformed_version_does_not_dump_stored_data(bound):
    bound.execute("PRAGMA ignore_check_constraints=ON")
    with bound:
        bound.execute("UPDATE state_metadata SET schema_version=?", ("private" * 4096,))
    bound.execute("PRAGMA ignore_check_constraints=OFF")
    before = snapshot(bound)
    with pytest.raises(RuntimeError, match="Unsupported schema version") as error:
        initialize(bound, identity=OWNER)
    assert "private" not in str(error.value)
    assert snapshot(bound) == before


def test_di09_legacy_never_automatically_bound_and_bound_requires_identity(legacy, bound):
    for db, identity in [(legacy, OWNER), (bound, None)]:
        before = snapshot(db)
        with pytest.raises(RuntimeError):
            initialize(db, identity=identity)
        with pytest.raises(StorageError):
            restore_and_replay(db, identity=identity)
        assert snapshot(db) == before
    with legacy:
        legacy.execute(IDENTITY_STATEMENT)
    with pytest.raises(RuntimeError):
        initialize(legacy)
    with pytest.raises(RuntimeError):
        initialize(legacy, identity=OWNER)


def denying(action, table, column=None):
    denied = []

    def authorize(code, first, second, database, trigger):
        if code == action and first == table and (column is None or second == column):
            denied.append((code, first, second))
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    return authorize, denied


@pytest.mark.parametrize("action,table,column", [
    (sqlite3.SQLITE_CREATE_TABLE, "node_identity", None),
    (sqlite3.SQLITE_INSERT, "node_identity", None),
    (sqlite3.SQLITE_INSERT, "state_metadata", None),
    (sqlite3.SQLITE_TRANSACTION, "COMMIT", None),
])
def test_di10_fresh_atomic_rollback(tmp_path, action, table, column):
    with closing(sqlite3.connect(tmp_path / "failed.db")) as db:
        authorize, denied = denying(action, table, column)
        db.set_authorizer(authorize)
        try:
            with pytest.raises((RuntimeError, sqlite3.Error)):
                initialize(db, identity=OWNER)
        finally:
            db.set_authorizer(None)
        assert denied
        assert snapshot(db)[:2] == ([], {})
        assert not db.in_transaction
        initialize(db, identity=OWNER)
        assert validate_schema(db, identity=OWNER) == 2


def test_di11_caller_transaction_untouched(bound, legacy):
    for db, identity in [(bound, OWNER), (legacy, None)]:
        db.execute("BEGIN")
        db.execute("UPDATE clock_metadata SET lamport=17")
        before = snapshot(db)
        assert validate_schema(db, identity=identity) == (2 if identity else 1)
        assert validate_recovery_state(db, identity=identity).last_applied == 0
        for call in (
            lambda: initialize(db, identity=identity),
            lambda: restore_and_replay(db, identity=identity),
            lambda: adopt_legacy_database(db, identity=OWNER),
        ):
            with pytest.raises(RuntimeError, match="active transaction|idle connection"):
                call()
            assert db.in_transaction and snapshot(db) == before
        db.rollback()
        assert SQLiteStore(db).load_clock() == 0


# Each altered statement represents a different structural constraint.
# DDL is executed against disposable fresh files, not edited via writable_schema.
WEAKENED = [
    ("di13-seat-unique", "bookings", "UNIQUE (event_id, seat_id),", ""),
    ("di14-request-unique", "bookings", "request_id TEXT NOT NULL UNIQUE", "request_id TEXT NOT NULL"),
    ("di14-booking-pk", "bookings", "booking_id TEXT PRIMARY KEY NOT NULL", "booking_id TEXT NOT NULL"),
    ("di14-seats-pk", "seats", "PRIMARY KEY (event_id, seat_id)", "UNIQUE (event_id, seat_id)"),
    ("di14-results-pk", "request_results", "request_id TEXT PRIMARY KEY NOT NULL", "request_id TEXT NOT NULL"),
    ("di14-log-pk", "raft_log", "INTEGER PRIMARY KEY NOT NULL", "INTEGER UNIQUE NOT NULL"),
    ("di14-metadata-singleton", "raft_metadata", "CHECK (singleton = 1),", ","),
    ("di15-seats-fk", "seats", ",\n\n        FOREIGN KEY (event_id)\n            REFERENCES events(event_id)", ""),
    ("di15-booking-fk", "bookings", "REFERENCES seats(event_id, seat_id)", "REFERENCES seats(event_id, seat_id) ON DELETE CASCADE"),
    ("di15-fk-pair", "bookings", "FOREIGN KEY (event_id, seat_id)", "FOREIGN KEY (seat_id, event_id)"),
    ("di16-type", "events", "name TEXT NOT NULL", "name BLOB NOT NULL"),
    ("di16-null", "events", "name TEXT NOT NULL", "name TEXT"),
    ("di16-order", "events", "event_id TEXT PRIMARY KEY NOT NULL,\n        name TEXT NOT NULL", "name TEXT NOT NULL, event_id TEXT PRIMARY KEY NOT NULL"),
    ("di16-name", "clock_metadata", "lamport INTEGER", "logical_clock INTEGER"),
    ("di16-check", "clock_metadata", "AND lamport >= 0", "AND lamport >= -1"),
    ("di16-typeof", "state_metadata", "typeof(last_applied) = 'integer'", "1 = 1"),
    ("di16-without-rowid", "raft_log", "WITHOUT ROWID", ""),
    ("di16-generated", "events", "name TEXT NOT NULL", "name TEXT NOT NULL, generated TEXT GENERATED ALWAYS AS (name) VIRTUAL"),
    ("di17-order", "bookings", "UNIQUE (event_id, seat_id)", "UNIQUE (seat_id, event_id)"),
    ("di17-collation", "bookings", "UNIQUE (event_id, seat_id)", "UNIQUE (event_id COLLATE NOCASE, seat_id)"),
    ("di17-equivalent", "events", "TEXT PRIMARY KEY NOT NULL", "TEXT NOT NULL PRIMARY KEY"),
]


def altered_schema(db, table, old, new, identity):
    for statement in SCHEMA_STATEMENTS:
        if f"CREATE TABLE {table} (" in statement:
            assert old in statement
            if table == "clock_metadata" and "logical_clock" in new:
                statement = statement.replace("lamport", "logical_clock")
            else:
                statement = statement.replace(old, new, 1)
            # WITHOUT ROWID requires a PK; preserve actual executable weakened DDL.
            if table == "raft_log" and "INTEGER UNIQUE NOT NULL" in statement:
                statement = statement.replace("WITHOUT ROWID", "")
        db.execute(statement)
    if identity is not None:
        db.execute(IDENTITY_STATEMENT)
        db.execute("INSERT INTO node_identity VALUES (1,?,?)",
                   (identity.node_id, json.dumps(identity.member_ids, separators=(",", ":"))))
    if table == "clock_metadata" and "logical_clock" in new:
        # Seed using the original row shape with the renamed column.
        db.execute("ALTER TABLE clock_metadata RENAME COLUMN logical_clock TO lamport")
        _seed_database(db, 1 if identity is None else 2)
        db.execute("ALTER TABLE clock_metadata RENAME COLUMN lamport TO logical_clock")
        db.commit()
        return
    _seed_database(db, 1 if identity is None else 2)
    db.commit()


@pytest.mark.parametrize("identity", [None, OWNER], ids=["v1", "v2"])
@pytest.mark.parametrize("table,old,new", [
    pytest.param(table, old, new, id=label) for label, table, old, new in WEAKENED
])
def test_di13_di18_actual_weakened_schema(tmp_path, identity, table, old, new):
    with closing(sqlite3.connect(tmp_path / "weak.db")) as db:
        altered_schema(db, table, old, new, identity)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        db.execute("PRAGMA foreign_keys=ON")
        before = snapshot(db)
        with pytest.raises(RuntimeError):
            initialize(db, identity=identity)
        with pytest.raises(StorageError):
            restore_and_replay(db, identity=identity)
        assert snapshot(db) == before


@pytest.mark.parametrize("ddl", [
    "CREATE INDEX replacement ON bookings(event_id,seat_id)",
    "CREATE UNIQUE INDEX replacement ON bookings(event_id,seat_id) WHERE seat_id='A01'",
    "CREATE UNIQUE INDEX replacement ON bookings(event_id,seat_id)",
])
def test_di17_explicit_index_not_canonical_unique_constraint(tmp_path, ddl):
    with closing(sqlite3.connect(tmp_path / "indexes.db")) as db:
        altered_schema(db, "bookings", "UNIQUE (event_id, seat_id),", "", OWNER)
        db.execute(ddl)
        before = snapshot(db)
        with pytest.raises(RuntimeError, match="incomplete or incompatible"):
            initialize(db, identity=OWNER)
        with pytest.raises(StorageError):
            restore_and_replay(db, identity=OWNER)
        assert snapshot(db) == before


def test_di19_di22_explicit_adoption_is_atomic_no_replay(legacy):
    entries = history(legacy)
    before = snapshot(legacy)
    digest = state_digest(legacy)
    adopt_legacy_database(legacy, identity=OWNER)
    after = snapshot(legacy)
    for table in REQUIRED_TABLES:
        if table == "state_metadata":
            assert before[1][table] == [(1, 1, 1)]
            assert after[1][table] == [(1, 1, 2)]
        else:
            assert before[1][table] == after[1][table]
    assert after[2] == before[2]
    assert SQLiteStore(legacy).entries_from(1) == entries
    assert state_digest(legacy) == digest
    assert validate_schema(legacy, identity=OWNER) == 2
    adopt_legacy_database(legacy, identity=OWNER)
    assert snapshot(legacy) == after
    with pytest.raises(StorageError, match="identity mismatch"):
        adopt_legacy_database(legacy, identity=OTHER)
    assert snapshot(legacy) == after


@pytest.mark.parametrize("problem", ["history", "seed", "vote", "clock", "fk", "business", "schema"])
def test_di20_migration_rejects_invalid_history_without_write(legacy, problem):
    history(legacy)
    if problem == "vote":
        SQLiteStore(legacy).persist_term_vote(2, "unknown")
    elif problem == "clock":
        SQLiteStore(legacy).persist_clock(RpcOrderingHooks.MAX_RPC_TIMESTAMP)
    else:
        if problem == "fk":
            legacy.execute("PRAGMA foreign_keys=OFF")
        with legacy:
            legacy.execute({
                "history": "UPDATE raft_log SET command_json='bad' WHERE log_index=3",
                "seed": "DELETE FROM seats WHERE seat_id='A99'",
                "fk": "UPDATE bookings SET seat_id='missing'",
                "business": "UPDATE bookings SET client_id='tampered'",
                "schema": "CREATE TRIGGER unwanted AFTER INSERT ON events BEGIN SELECT 1; END",
            }[problem])
    legacy.execute("PRAGMA journal_mode=DELETE")
    before = snapshot(legacy)
    with pytest.raises((RuntimeError, sqlite3.Error)):
        adopt_legacy_database(legacy, identity=OWNER)
    assert snapshot(legacy) == before
    assert not legacy.in_transaction


@pytest.mark.parametrize("action,table,column", [
    (sqlite3.SQLITE_CREATE_TABLE, "node_identity", None),
    (sqlite3.SQLITE_INSERT, "node_identity", None),
    (sqlite3.SQLITE_UPDATE, "state_metadata", "schema_version"),
    (sqlite3.SQLITE_READ, "node_identity", "node_id"),
    (sqlite3.SQLITE_TRANSACTION, "COMMIT", None),
])
def test_di21_adoption_failure_rolls_back_every_change(legacy, action, table, column):
    history(legacy)
    before = snapshot(legacy)
    authorize, denied = denying(action, table, column)
    legacy.set_authorizer(authorize)
    try:
        with pytest.raises((RuntimeError, sqlite3.Error)):
            adopt_legacy_database(legacy, identity=OWNER)
    finally:
        legacy.set_authorizer(None)
    assert denied
    assert snapshot(legacy) == before
    assert not legacy.in_transaction


def test_di21_busy_database_does_not_partially_adopt(tmp_path):
    path = tmp_path / "busy.db"
    with closing(sqlite3.connect(path)) as owner, closing(sqlite3.connect(path, timeout=0.05)) as other:
        initialize(owner)
        history(owner)
        before = snapshot(owner)
        owner.execute("BEGIN IMMEDIATE")
        try:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                adopt_legacy_database(other, identity=OWNER)
            assert snapshot(owner) == before and not other.in_transaction
        finally:
            owner.rollback()
        adopt_legacy_database(other, identity=OWNER)
        assert validate_schema(other, identity=OWNER) == 2


def cli_env(path):
    env = os.environ.copy()
    env.update(NODE_ID="node1", CLUSTER_MEMBERS=json.dumps(membership()), DB_PATH=str(path))
    return env


def invoke_cli(env, *args):
    return subprocess.run(
        [sys.executable, "-m", "src.replication.migrate_identity", *args],
        cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8", timeout=20,
    )


ADOPT = ("--confirm-node", "node1", "--acknowledge-legacy-ownership")


@pytest.mark.parametrize("problem", [
    "missing-ack", "missing-confirm", "wrong-confirm", "missing-config", "invalid-members",
    "nonexistent", "empty", "directory", "malformed", "memory",
])
def test_di23_cli_refuses_bad_inputs_without_creation(tmp_path, problem):
    p = tmp_path / "test.db"
    env = cli_env(p)
    args = ADOPT
    if problem not in {"nonexistent", "directory", "empty", "malformed", "memory"}:
        with closing(sqlite3.connect(p)) as db:
            initialize(db)
    if problem == "missing-ack":
        args = ADOPT[:2]
    elif problem == "missing-confirm":
        args = ADOPT[2:]
    elif problem == "wrong-confirm":
        args = ("--confirm-node", "node2", ADOPT[2])
    elif problem == "missing-config":
        env.pop("DB_PATH")
    elif problem == "invalid-members":
        env["CLUSTER_MEMBERS"] = '{"node1":"http://node1:8000"}'
    elif problem == "directory":
        p.mkdir()
    elif problem == "empty":
        p.touch()
    elif problem == "malformed":
        p.write_bytes(b"not a database")
    elif problem == "memory":
        env["DB_PATH"] = ":memory:"
    before = p.read_bytes() if p.is_file() else None
    result = invoke_cli(env, *args)
    assert result.returncode != 0, (result.stdout, result.stderr)
    if p.is_file():
        assert p.read_bytes() == before
    else:
        assert before is None and not p.is_file()


def test_di23_cli_success(tmp_path):
    p = tmp_path / "legacy.db"
    with closing(sqlite3.connect(p)) as db:
        initialize(db)
        history(db)
        before = snapshot(db)
    result = invoke_cli(cli_env(p), *ADOPT)
    assert result.returncode == 0, result.stderr
    assert "Verified schema version 2" in result.stdout
    with closing(sqlite3.connect(p)) as db:
        assert validate_schema(db, identity=OWNER) == 2
        after = snapshot(db)
        assert after[1]["bookings"] == before[1]["bookings"]
        assert after[1]["raft_log"] == before[1]["raft_log"]


def test_di24_recovery_replays_committed_only_and_reuses_original_result(bound):
    entries = history(bound)
    original = SQLiteStore(bound).load()
    original_clock = SQLiteStore(bound).load_clock()
    restored = restore_and_replay(bound, identity=OWNER)
    assert restored.commit_index == restored.last_applied == 2
    assert restored.last_log_index == 3
    assert restored.current_term == original.current_term
    assert restored.voted_for == original.voted_for
    assert SQLiteStore(bound).load_clock() == original_clock
    assert SQLiteStore(bound).entries_from(1) == entries
    assert bound.execute("SELECT COUNT(*) FROM bookings").fetchone() == (2,)
    SQLiteStore(bound).persist_commit(3)
    result, = BookingStateMachine(bound).apply_through(3)
    assert result.replayed and result.original_applied_index == 1
    assert bound.execute("SELECT COUNT(*) FROM bookings").fetchone() == (2,)


@pytest.mark.parametrize("problem", ["owner", "membership", "legacy", "schema"])
def test_di25_di26_invalid_startup_never_applies_or_arms(tmp_path, monkeypatch, problem):
    path = tmp_path / "runtime.db"
    local, members = "node1", membership()
    with closing(sqlite3.connect(path)) as db:
        initialize(db, identity=None if problem == "legacy" else OWNER)
        history(db)
        if problem == "owner":
            local = "node2"
        elif problem == "membership":
            members = membership(5)
        elif problem == "schema":
            db.execute("CREATE VIEW invalid AS SELECT * FROM bookings")
        db.execute("PRAGMA journal_mode=DELETE")
        before = snapshot(db)
    def forbidden(*args, **kwargs):
        pytest.fail("Invalid startup performed application, client creation or election")
    monkeypatch.setattr(BookingStateMachine, "apply_through", forbidden)
    monkeypatch.setattr(ElectionController, "arm_election", forbidden)
    monkeypatch.setattr("src.node.httpx.AsyncClient", forbidden)
    config = NodeConfig(node_id=local, cluster_members=members, db_path=path)
    async def check():
        node = NodeRuntime(config)
        with pytest.raises(StorageError):
            await node.start()
        assert node.failure is not None
        assert node.client is node.transport is node.timers is node._proposal_worker is None
        with pytest.raises(NodeUnavailable):
            node.check_available()
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            node.db.execute("SELECT 1")
        await node.stop()
    asyncio.run(check())
    assert file_snapshot(path) == before


def test_di26_valid_binding_verified_before_election(tmp_path, monkeypatch):
    path = tmp_path / "runtime.db"
    with closing(sqlite3.connect(path)) as db:
        initialize(db, identity=OWNER)
        history(db)
    arm = ElectionController.arm_election
    seen = []
    async def checked(self):
        assert validate_schema(self._storage._db, identity=OWNER) == 2
        assert self._storage.load().last_applied == 2
        assert self._storage.load_clock() == 57
        seen.append(True)
        await arm(self)
    monkeypatch.setattr(ElectionController, "arm_election", checked)
    async def check():
        node = NodeRuntime(NodeConfig(node_id="node1", cluster_members=membership(), db_path=path))
        await node.start()
        try:
            assert seen == [True]
            assert node.store.load().voted_for == "node2"
        finally:
            await node.stop()
    asyncio.run(check())
