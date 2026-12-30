
import json
import sqlite3
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass


LEGACY_SCHEMA_VERSION = 1
SCHEMA_VERSION = 2

SEED_EVENT_ID = "event-1"
SEED_EVENT_NAME = "Demo Event"
SEED_SEAT_COUNT = 100


REQUIRED_TABLES = {
    "events",
    "seats",
    "bookings",
    "request_results",
    "raft_log",
    "raft_metadata",
    "state_metadata",
    "clock_metadata",
}


SCHEMA_STATEMENTS = (
    """
    CREATE TABLE events (
        event_id TEXT PRIMARY KEY NOT NULL,
        name TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE seats (
        event_id TEXT NOT NULL,
        seat_id TEXT NOT NULL,

        PRIMARY KEY (event_id, seat_id),

        FOREIGN KEY (event_id)
            REFERENCES events(event_id)
    )
    """,
    """
    CREATE TABLE bookings (
        booking_id TEXT PRIMARY KEY NOT NULL,
        event_id TEXT NOT NULL,
        seat_id TEXT NOT NULL,
        client_id TEXT NOT NULL,
        request_id TEXT NOT NULL UNIQUE,

        UNIQUE (event_id, seat_id),

        FOREIGN KEY (event_id, seat_id)
            REFERENCES seats(event_id, seat_id)
    )
    """,
    """
    CREATE TABLE request_results (
        request_id TEXT PRIMARY KEY NOT NULL,
        payload_fingerprint TEXT NOT NULL,
        outcome_code TEXT NOT NULL,
        result_json TEXT NOT NULL,
        applied_index INTEGER NOT NULL
            CHECK (
                typeof(applied_index) = 'integer'
                AND applied_index >= 0
            )
    )
    """,
    """
    CREATE TABLE raft_log (
        log_index INTEGER PRIMARY KEY NOT NULL
            CHECK (
                typeof(log_index) = 'integer'
                AND log_index > 0
            ),

        term INTEGER NOT NULL
            CHECK (
                typeof(term) = 'integer'
                AND term >= 0
            ),

        command_json TEXT NOT NULL
    ) WITHOUT ROWID
    """,
    """
    CREATE TABLE raft_metadata (
        singleton INTEGER PRIMARY KEY NOT NULL
            CHECK (singleton = 1),

        current_term INTEGER NOT NULL
            CHECK (
                typeof(current_term) = 'integer'
                AND current_term >= 0
            ),

        voted_for TEXT,

        commit_index INTEGER NOT NULL
            CHECK (
                typeof(commit_index) = 'integer'
                AND commit_index >= 0
            )
    )
    """,
    """
    CREATE TABLE state_metadata (
        singleton INTEGER PRIMARY KEY NOT NULL
            CHECK (singleton = 1),

        last_applied INTEGER NOT NULL
            CHECK (
                typeof(last_applied) = 'integer'
                AND last_applied >= 0
            ),

        schema_version INTEGER NOT NULL
            CHECK (
                typeof(schema_version) = 'integer'
                AND schema_version > 0
            )
    )
    """,
    """
    CREATE TABLE clock_metadata (
        singleton INTEGER PRIMARY KEY NOT NULL
            CHECK (singleton = 1),

        lamport INTEGER NOT NULL
            CHECK (
                typeof(lamport) = 'integer'
                AND lamport >= 0
            )
    )
    """,
)


IDENTITY_STATEMENT = """
CREATE TABLE node_identity (
    singleton INTEGER PRIMARY KEY NOT NULL CHECK(singleton = 1),
    node_id TEXT NOT NULL,
    member_ids_json TEXT NOT NULL
)
"""
BOUND_TABLES = REQUIRED_TABLES | {"node_identity"}


def _check_id(value: object) -> None:
    if type(value) is not str or not value.strip():
        raise ValueError("Identity IDs must be nonblank native strings")
    try:
        value.encode("utf-8")
    except UnicodeError as exc:
        raise ValueError("Identity ID contains an invalid Unicode surrogate") from exc


def _canonical_members(node_id: str, members: Iterable[str]) -> tuple[str, ...]:
    _check_id(node_id)
    if isinstance(members, (str, bytes, bytearray)):
        raise ValueError("Member IDs must be an iterable of distinct IDs")
    try:
        values = tuple(members)
    except TypeError as exc:
        raise ValueError("Member IDs must be iterable") from exc
    for value in values:
        _check_id(value)
    if len(values) not in (3, 5) or len(set(values)) != len(values):
        raise ValueError("Identity requires exactly three or five distinct members")
    if node_id not in values:
        raise ValueError("Identity must include the local node ID")
    return tuple(sorted(values))


@dataclass(frozen=True)
class DatabaseIdentity:
    """Local durable owner and fixed logical membership, not peer URLs."""

    node_id: str
    member_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.member_ids) is not tuple:
            raise ValueError("Identity member IDs must be a tuple")
        object.__setattr__(
            self, "member_ids", _canonical_members(self.node_id, self.member_ids)
        )

    @classmethod
    def from_members(cls, node_id: str, member_ids: Iterable[str]) -> "DatabaseIdentity":
        return cls(node_id, _canonical_members(node_id, member_ids))


def _identity_json(identity: DatabaseIdentity) -> str:
    # Revalidate at the storage boundary, including fabricated instances.
    try:
        if type(identity) is not DatabaseIdentity or type(identity.member_ids) is not tuple:
            raise ValueError("Invalid database identity type")
        canonical = _canonical_members(identity.node_id, identity.member_ids)
        if canonical != identity.member_ids:
            raise ValueError("Identity membership is not canonical")
        return json.dumps(list(canonical), ensure_ascii=True, separators=(",", ":"))
    except (AttributeError, ValueError, TypeError) as exc:
        raise RuntimeError("Invalid database identity") from exc


def _enable_foreign_keys(db: sqlite3.Connection) -> None:
    if db.in_transaction:
        raise RuntimeError("Database initialization requires no active transaction")
    db.execute("PRAGMA foreign_keys = ON")
    if db.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
        raise RuntimeError("Could not enable foreign key enforcement")


def _configure_connection(db: sqlite3.Connection) -> None:
    _enable_foreign_keys(db)
    main_database = next(
        row for row in db.execute("PRAGMA database_list") if row[1] == "main"
    )
    if main_database[2]:
        journal_mode = db.execute("PRAGMA main.journal_mode = WAL").fetchone()[0]
        if journal_mode.lower() != "wal":
            raise RuntimeError("Could not enable WAL journal mode")
    db.execute("PRAGMA main.synchronous = FULL")
    if db.execute("PRAGMA main.synchronous").fetchone()[0] != 2:
        raise RuntimeError("Could not enable FULL synchronous mode")


def _schema_objects(db: sqlite3.Connection) -> list[tuple]:
    # Reject shadowing of the canonical tables by a caller's TEMP schema,
    # or ambiguous lookup through a second attached database.
    if any(row[1] not in ("main", "temp") for row in db.execute("PRAGMA database_list")):
        raise RuntimeError("Existing database has an incomplete or incompatible schema")
    if db.execute("SELECT 1 FROM temp.sqlite_schema LIMIT 1").fetchone() is not None:
        raise RuntimeError("Existing database has an incomplete or incompatible schema")
    return [tuple(row) for row in db.execute(
        "SELECT type, name, tbl_name, sql FROM main.sqlite_schema ORDER BY type, name"
    )]


def _read_schema_version(db: sqlite3.Connection) -> int:
    """Read the version only to select a validation path, never to trust it."""
    tables = {row[1] for row in _schema_objects(db) if row[0] == "table"}
    if not REQUIRED_TABLES.issubset(tables):
        raise RuntimeError("Existing database has an incomplete or incompatible schema")
    row = db.execute(
        "SELECT schema_version FROM main.state_metadata WHERE singleton = 1"
    ).fetchone()
    if row is None:
        raise RuntimeError("Database schema version is missing")
    if type(row[0]) is not int:
        raise RuntimeError("Unsupported schema version: expected an integer")
    if row[0] not in (LEGACY_SCHEMA_VERSION, SCHEMA_VERSION):
        raise RuntimeError(f"Unsupported schema version: {row[0]}")
    return row[0]


def _normalized_ddl(sql: str) -> str:
    text = sql.replace("\r\n", "\n").replace("\r", "\n").strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    return text


def _descriptor(db: sqlite3.Connection, tables: set[str]) -> dict:
    """Compare DDL and SQLite's actual structural metadata, not stored hashes."""
    rows = _schema_objects(db)
    definitions = {}
    catalog_indexes = []
    for kind, name, owner, sql in rows:
        if kind == "table" and name in tables and owner == name and type(sql) is str:
            definitions[name] = _normalized_ddl(sql)
        elif (
            kind == "index" and owner in tables and sql is None
            and name.startswith("sqlite_autoindex_")
        ):
            catalog_indexes.append(owner)
        else:
            raise RuntimeError("Existing database has an incomplete or incompatible schema")
    if set(definitions) != tables:
        raise RuntimeError("Existing database has an incomplete or incompatible schema")

    structure = {}
    for table in sorted(tables):
        # Table/index names are passed as values to the table-valued PRAGMAs.
        columns = tuple(tuple(row) for row in db.execute(
            "SELECT * FROM pragma_table_xinfo(?, 'main') ORDER BY cid", (table,)
        ))
        foreign_keys = tuple(tuple(row) for row in db.execute(
            "SELECT * FROM pragma_foreign_key_list(?, 'main') ORDER BY id, seq", (table,)
        ))
        indexes = []
        for _, name, unique, origin, partial in db.execute(
            "SELECT * FROM pragma_index_list(?, 'main')", (table,)
        ):
            keys = tuple(tuple(row) for row in db.execute(
                "SELECT * FROM pragma_index_xinfo(?, 'main') ORDER BY seqno", (name,)
            ))
            indexes.append((unique, origin, partial, keys))
        structure[table] = (
            definitions[table], columns, foreign_keys, tuple(sorted(indexes, key=repr))
        )
    return {"tables": structure, "autoindex_owners": tuple(sorted(catalog_indexes))}


def _create_schema(db: sqlite3.Connection, version: int) -> None:
    for statement in SCHEMA_STATEMENTS:
        db.execute(statement)
    if version == SCHEMA_VERSION:
        db.execute(IDENTITY_STATEMENT)


def _insert_identity(db: sqlite3.Connection, identity: DatabaseIdentity) -> None:
    db.execute(
        "INSERT INTO main.node_identity (singleton, node_id, member_ids_json) VALUES (1, ?, ?)",
        (identity.node_id, _identity_json(identity)),
    )


def validate_schema(
    db: sqlite3.Connection, *, identity: DatabaseIdentity | None = None
) -> int:
    """Read-only canonical schema and identity gate; never owns a transaction."""
    expected_json = None if identity is None else _identity_json(identity)
    expected_version = LEGACY_SCHEMA_VERSION if identity is None else SCHEMA_VERSION
    try:
        version = _read_schema_version(db)
        if version != expected_version:
            if version == LEGACY_SCHEMA_VERSION:
                raise RuntimeError("Legacy database requires explicit offline identity adoption")
            raise RuntimeError("Bound database requires its expected identity")
        tables = REQUIRED_TABLES if version == LEGACY_SCHEMA_VERSION else BOUND_TABLES
        with closing(sqlite3.connect(":memory:")) as reference:
            _create_schema(reference, version)
            if _descriptor(db, tables) != _descriptor(reference, tables):
                raise RuntimeError("Existing database has an incomplete or incompatible schema")
        for table in ("raft_metadata", "state_metadata", "clock_metadata"):
            rows = [tuple(row) for row in db.execute(f"SELECT singleton FROM main.{table}")]
            if rows != [(1,)]:
                raise RuntimeError(f"Invalid singleton metadata in {table}")
        if identity is not None:
            rows = [tuple(row) for row in db.execute(
                "SELECT singleton, node_id, member_ids_json FROM main.node_identity"
            )]
            if len(rows) != 1 or rows[0][0] != 1:
                raise RuntimeError("Invalid singleton metadata in node_identity")
            # Exact equality with the validated canonical values also rejects
            # malformed, unsorted, duplicated and noncanonical stored JSON.
            if rows[0][1] != identity.node_id:
                raise RuntimeError("Database node identity mismatch")
            if rows[0][2] != expected_json:
                raise RuntimeError("Database logical membership mismatch")
        return version
    except sqlite3.Error as exc:
        raise RuntimeError("Could not validate database schema") from exc


def _seed_database(db: sqlite3.Connection, version: int) -> None:
    db.execute(
        """
        INSERT INTO events (event_id, name)
        VALUES (?, ?)
        """,
        (SEED_EVENT_ID, SEED_EVENT_NAME),
    )

    seats = [
        (SEED_EVENT_ID, f"A{number:02d}")
        for number in range(1, SEED_SEAT_COUNT + 1)
    ]

    db.executemany(
        """
        INSERT INTO seats (event_id, seat_id)
        VALUES (?, ?)
        """,
        seats,
    )

    db.execute(
        """
        INSERT INTO raft_metadata (
            singleton,
            current_term,
            voted_for,
            commit_index
        )
        VALUES (1, 0, NULL, 0)
        """
    )

    db.execute(
        """
        INSERT INTO state_metadata (
            singleton,
            last_applied,
            schema_version
        )
        VALUES (1, 0, ?)
        """,
        (version,),
    )

    db.execute(
        """
        INSERT INTO clock_metadata (singleton, lamport)
        VALUES (1, 0)
        """
    )


def initialize(
    db: sqlite3.Connection, *, identity: DatabaseIdentity | None = None
) -> None:
    """Create a legacy fixture or an explicitly bound live database."""
    if db.in_transaction:
        raise RuntimeError("Database initialization requires no active transaction")
    if identity is not None:
        _identity_json(identity)
    _enable_foreign_keys(db)
    try:
        existing = bool(_schema_objects(db))
    except sqlite3.Error as exc:
        raise RuntimeError("Could not validate database schema") from exc
    if existing:
        # Validate before switching persistent journal mode; never rebind or seed.
        validate_schema(db, identity=identity)
        if identity is not None:
            if [row[0] for row in db.execute("PRAGMA main.integrity_check")] != ["ok"]:
                raise RuntimeError("SQLite integrity check failed")
            if db.execute("PRAGMA main.foreign_key_check").fetchone() is not None:
                raise RuntimeError("SQLite foreign key check failed")
        _configure_connection(db)
        return

    version = LEGACY_SCHEMA_VERSION if identity is None else SCHEMA_VERSION
    _configure_connection(db)
    db.execute("BEGIN IMMEDIATE")
    try:
        if _schema_objects(db):
            raise RuntimeError("Database became initialized during creation")
        _create_schema(db, version)
        _seed_database(db, version)
        if identity is not None:
            _insert_identity(db, identity)
        validate_schema(db, identity=identity)
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
