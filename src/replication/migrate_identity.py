"""Explicit, offline adoption of a positively identified legacy database.

The operator must stop the entire cluster, verify provenance and retain
consistent backups before invoking this tool. It never starts a node.
"""

import argparse
import sqlite3
import sys
from contextlib import closing

from src.config import load_config
from src.ordering.hooks import RpcOrderingHooks
from src.replication.recovery import validate_recovery_state
from src.replication.schema import (
    DatabaseIdentity,
    IDENTITY_STATEMENT,
    LEGACY_SCHEMA_VERSION,
    SCHEMA_VERSION,
    _enable_foreign_keys,
    _identity_json,
    _insert_identity,
    _read_schema_version,
    validate_schema,
)
from src.replication.storage import SQLiteStore, StorageError


def adopt_legacy_database(
    db: sqlite3.Connection, *, identity: DatabaseIdentity
) -> None:
    """Atomically adopt v1 without replaying or changing its history."""
    if db.in_transaction:
        raise RuntimeError("Legacy adoption requires an idle connection")
    _identity_json(identity)
    _enable_foreign_keys(db)
    # BEGIN is outside the try: a competing writer must not result in
    # rolling back any transaction the caller already owns.
    db.execute("BEGIN IMMEDIATE")
    try:
        version = _read_schema_version(db)
        expected = identity if version == SCHEMA_VERSION else None
        snapshot = validate_recovery_state(db, identity=expected)
        if snapshot.voted_for is not None and snapshot.voted_for not in identity.member_ids:
            raise StorageError("Persisted vote is not a configured member")
        if SQLiteStore(db).load_clock() >= RpcOrderingHooks.MAX_RPC_TIMESTAMP:
            raise StorageError("Persisted RPC clock is exhausted")
        if version == LEGACY_SCHEMA_VERSION:
            db.execute(IDENTITY_STATEMENT)
            _insert_identity(db, identity)
            changed = db.execute(
                "UPDATE main.state_metadata SET schema_version=? "
                "WHERE singleton=1 AND schema_version=?",
                (SCHEMA_VERSION, LEGACY_SCHEMA_VERSION),
            )
            if changed.rowcount != 1:
                raise StorageError("Legacy schema version update failed")
            validate_schema(db, identity=identity)
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm-node", required=True)
    parser.add_argument("--acknowledge-legacy-ownership", action="store_true", required=True)
    args = parser.parse_args(argv)
    try:
        config = load_config()
        if args.confirm_node != config.node_id:
            raise ValueError("--confirm-node must exactly match NODE_ID")
        identity = DatabaseIdentity.from_members(config.node_id, config.cluster_members)
        if str(config.db_path) == ":memory:":
            raise ValueError("Legacy adoption requires an existing database file")
        path = config.db_path.resolve()
        if not path.is_file() or path.stat().st_size == 0:
            raise ValueError("Legacy adoption requires an existing nonempty regular database file")
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=5)) as db:
            adopt_legacy_database(db, identity=identity)
        print(f"Verified schema version {SCHEMA_VERSION}; node={identity.node_id!r}; "
              f"members={identity.member_ids!r}")
        return 0
    except (RuntimeError, ValueError, OSError, sqlite3.Error) as exc:
        print(f"Legacy identity adoption refused: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
