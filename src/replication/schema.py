
import sqlite3


SCHEMA_VERSION = 1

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


def _configure_connection(db: sqlite3.Connection) -> None:
    if db.in_transaction:
        raise RuntimeError(
            "Database initialization requires no active transaction"
        )

    db.execute("PRAGMA foreign_keys = ON")

    if db.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
        raise RuntimeError(
            "Could not enable foreign key enforcement"
        )

    database_list = db.execute("PRAGMA database_list").fetchall()

    main_database = next(
        row for row in database_list if row[1] == "main"
    )

    if main_database[2]:
        journal_mode = db.execute(
            "PRAGMA journal_mode = WAL"
        ).fetchone()[0]

        if journal_mode.lower() != "wal":
            raise RuntimeError(
                "Could not enable WAL journal mode"
            )

    db.execute("PRAGMA synchronous = FULL")

    if db.execute("PRAGMA synchronous").fetchone()[0] != 2:
        raise RuntimeError(
            "Could not enable FULL synchronous mode"
        )


def _get_existing_tables(
    db: sqlite3.Connection,
) -> set[str]:
    rows = db.execute(
        """
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
        """
    ).fetchall()

    return {
        row[0]
        for row in rows
        if not row[0].startswith("sqlite_")
    }


def _validate_existing_schema(
    db: sqlite3.Connection,
    existing_tables: set[str],
) -> None:
    if not REQUIRED_TABLES.issubset(existing_tables):
        raise RuntimeError(
            "Existing database has an incomplete or incompatible schema"
        )

    version_row = db.execute(
        """
        SELECT schema_version
        FROM state_metadata
        WHERE singleton = 1
        """
    ).fetchone()

    if version_row is None:
        raise RuntimeError(
            "Database schema version is missing"
        )

    if version_row[0] != SCHEMA_VERSION:
        raise RuntimeError(
            f"Unsupported schema version: {version_row[0]}"
        )

    for table in (
        "raft_metadata",
        "state_metadata",
        "clock_metadata",
    ):
        rows = db.execute(
            f"SELECT singleton FROM {table}"
        ).fetchall()

        if len(rows) != 1 or rows[0][0] != 1:
            raise RuntimeError(
                f"Invalid singleton metadata in {table}"
            )


def _create_schema(db: sqlite3.Connection) -> None:
    for statement in SCHEMA_STATEMENTS:
        db.execute(statement)


def _seed_database(db: sqlite3.Connection) -> None:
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
        (SCHEMA_VERSION,),
    )

    db.execute(
        """
        INSERT INTO clock_metadata (singleton, lamport)
        VALUES (1, 0)
        """
    )


def initialize(db: sqlite3.Connection) -> None:
    """Initialize a node's local SQLite database safely."""

    _configure_connection(db)

    db.execute("BEGIN IMMEDIATE")

    try:
        existing_tables = _get_existing_tables(db)

        if existing_tables:
            _validate_existing_schema(db, existing_tables)
        else:
            _create_schema(db)
            _seed_database(db)

        db.execute("COMMIT")

    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
