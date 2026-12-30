"""DI29–DI30: actual TCP cluster, offline identity checks and legacy adoption."""

from contextlib import closing
import json
import os
import sqlite3
import subprocess
import sys
import time

from src.common.schemas import Command, CommandType, LogEntry, OrderingKey
from src.replication.migrate_identity import adopt_legacy_database
from src.replication.schema import DatabaseIdentity, REQUIRED_TABLES, initialize, validate_schema
from src.replication.state_machine import BookingStateMachine
from src.replication.storage import SQLiteStore

from test_live_node import ROOT, reserve_ports
from test_live_public import PublicCluster, payload


# Use the production application lifespan in an independent process. It cannot
# accept TCP work: no listener is opened by this isolated negative probe.
# Returning normally means startup was accepted, which must fail the test.
STARTUP_PROBE = """
import asyncio
from src.main import app
async def check():
    async with app.router.lifespan_context(app):
        print("UNEXPECTED_ACCEPTED_STARTUP", flush=True)
asyncio.run(check())
"""


def logical(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        catalog = db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name"
        ).fetchall()
        tables = REQUIRED_TABLES | {"node_identity"}
        present = {row[1] for row in catalog if row[0] == "table"}
        rows = {name: sorted(db.execute(f"SELECT * FROM {name}").fetchall(), key=repr)
                for name in present & tables}
        journal = db.execute("PRAGMA journal_mode").fetchone()[0]
        db.rollback()
        return catalog, rows, journal


def reject_startup(path, node_id, member_ids, reason):
    # Preserve logical membership but use isolated unused endpoints, not the
    # real cluster's addresses, even if the rejection unexpectedly fails.
    members = {name: f"http://127.0.0.1:{port}"
               for name, port in zip(member_ids, reserve_ports(len(member_ids)))}
    env = os.environ.copy()
    env.update(NODE_ID=node_id, CLUSTER_MEMBERS=json.dumps(members), DB_PATH=str(path),
               HEARTBEAT_INTERVAL_MS="150", ELECTION_TIMEOUT_MIN_MS="900",
               ELECTION_TIMEOUT_MAX_MS="1800", RPC_TIMEOUT_MS="300")
    before = logical(path)
    result = subprocess.run(
        [sys.executable, "-c", STARTUP_PROBE], cwd=ROOT, env=env,
        text=True, encoding="utf-8", errors="replace", capture_output=True, timeout=20,
    )
    assert result.returncode != 0, result.stdout + result.stderr
    assert reason in result.stderr, result.stderr
    assert "UNEXPECTED_ACCEPTED_STARTUP" not in result.stdout
    assert logical(path) == before
    print(f"Rejected startup configured={node_id} members={member_ids} "
          f"exit={result.returncode} reason={reason}; all original rows unchanged", flush=True)


def verify_identity(cluster, name):
    expected = DatabaseIdentity.from_members(name, cluster.members)
    with closing(sqlite3.connect(cluster.db_path(name).as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        assert validate_schema(db, identity=expected) == 2
        row = db.execute("SELECT node_id,member_ids_json FROM node_identity").fetchone()
        assert row == (name, json.dumps(expected.member_ids, separators=(",", ":")))
        db.rollback()
        print(f"{name}: durable identity {row}", flush=True)


def test_di29_wrong_owner_membership_rejected_then_same_volume_catches_up(tmp_path):
    cluster = PublicCluster(tmp_path, 3)
    try:
        leader, statuses = cluster.start_all()
        for name in cluster.members:
            verify_identity(cluster, name)
        name = leader.node_id
        first = cluster.book(name, payload("before"), {201}, "CONFIRMED")
        read = cluster.seats(name)
        leader, statuses = cluster.wait_converged(min_commit=read["applied_index"])
        prefix = cluster.evidence(statuses, expected_bookings=1)
        victim = next(node for node in cluster.members if node != leader.node_id)
        cluster.stop_proven(victim)
        reject_startup(cluster.db_path(victim), leader.node_id,
                       list(cluster.members), "Database node identity mismatch")
        reject_startup(cluster.db_path(victim), victim,
                       [victim, "different1", "different2"], "Database logical membership mismatch")
        leader, _ = cluster.wait_converged(min_commit=len(prefix))
        second = cluster.book(leader.node_id, payload("after", "A02"), {201}, "CONFIRMED")
        assert second["applied_index"] > first["applied_index"]
        leader, statuses = cluster.wait_converged(min_commit=second["applied_index"])
        prefix = cluster.evidence(statuses, previous=prefix, expected_bookings=2)
        started = time.monotonic()
        cluster.start(victim)
        leader, statuses = cluster.wait_converged(min_commit=len(prefix))
        cluster.evidence(statuses, previous=prefix, expected_bookings=2)
        verify_identity(cluster, victim)
        print(f"Same-owner restart to stable convergence {time.monotonic()-started:.3f}s", flush=True)
    finally:
        cluster.close()


def seed_legacy(path):
    # A known synthetic replicated history, independently seeded on each DB,
    # not the durable vote/log of a different live member copied to a volume.
    with closing(sqlite3.connect(path)) as db:
        initialize(db)
        store = SQLiteStore(db)
        store.persist_term_vote(1, "node1")
        entries = []
        for index, rid, seat in [(1, "legacy-first", "A01"), (2, "legacy-second", "A02")]:
            entries.append(LogEntry(index=index, term=1, command=Command(
                type=CommandType.BOOK, payload=payload(rid, seat),
                ordering_key=OrderingKey(logical_timestamp=index, node_id="node1", request_id=rid),
            )))
        assert store.append_or_replace(0, 0, entries)
        store.persist_commit(2)
        BookingStateMachine(db).apply_through(1)
        store.persist_clock(50)


def test_di30_explicit_legacy_adoption_preserves_history_and_replays(tmp_path):
    cluster = PublicCluster(tmp_path, 3)
    try:
        for name in cluster.members:
            seed_legacy(cluster.db_path(name))
        reject_startup(cluster.db_path("node1"), "node1", list(cluster.members),
                       "Legacy database requires explicit offline identity adoption")
        for name in cluster.members:
            path = cluster.db_path(name)
            before = logical(path)
            start = time.monotonic()
            with closing(sqlite3.connect(path)) as db:
                # Retain a consistent offline backup for the test operator.
                with closing(sqlite3.connect(tmp_path / f"{name}-backup.db")) as backup:
                    db.backup(backup)
                    assert backup.execute("PRAGMA integrity_check").fetchone() == ("ok",)
                adopt_legacy_database(db, identity=DatabaseIdentity.from_members(name, cluster.members))
            after = logical(path)
            for table in REQUIRED_TABLES:
                expected = [(1, 1, 2)] if table == "state_metadata" else before[1][table]
                assert after[1][table] == expected
            assert after[2] == before[2]
            print(f"{name}: offline adoption including backup {time.monotonic()-start:.3f}s", flush=True)
        leader, statuses = cluster.start_all()
        prefix = cluster.evidence(statuses, expected_bookings=2)
        assert len(prefix) >= 2
        for name in cluster.members:
            verify_identity(cluster, name)
            assert cluster.snapshot(name).last_applied >= 2
        result = cluster.book(leader.node_id, payload("legacy-first"), {200}, "CONFIRMED")
        assert result["replayed"] and result["original_applied_index"] == 1
        leader, statuses = cluster.wait_converged(min_commit=result["applied_index"])
        prefix = cluster.evidence(statuses, previous=prefix, expected_bookings=2)
        victim = next(node for node in cluster.members if node != leader.node_id)
        cluster.stop_proven(victim)
        started = time.monotonic()
        cluster.start(victim)
        _, statuses = cluster.wait_converged(min_commit=len(prefix))
        cluster.evidence(statuses, previous=prefix, expected_bookings=2)
        verify_identity(cluster, victim)
        print(f"Adopted volume restart to stable convergence {time.monotonic()-started:.3f}s", flush=True)
    finally:
        cluster.close()
