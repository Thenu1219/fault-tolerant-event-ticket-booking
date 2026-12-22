
import sqlite3
from contextlib import closing

import pytest

from src.replication.schema import initialize


EXPECTED_TABLES = {
    "events",
    "seats",
    "bookings",
    "request_results",
    "raft_log",
    "raft_metadata",
    "state_metadata",
    "clock_metadata",
}


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "node.db"

    with closing(sqlite3.connect(path)) as connection:
        initialize(connection)
        yield connection


def get_tables(connection):
    rows = connection.execute(
        """
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
        """
    ).fetchall()

    return {row[0] for row in rows}


def count_rows(connection, table):
    return connection.execute(
        f"SELECT COUNT(*) FROM {table}"
    ).fetchone()[0]


def insert_booking(
    connection,
    booking_id="booking-1",
    event_id="event-1",
    seat_id="A01",
    client_id="client-1",
    request_id="request-1",
):
    connection.execute(
        """
        INSERT INTO bookings (
            booking_id,
            event_id,
            seat_id,
            client_id,
            request_id
        )
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            booking_id,
            event_id,
            seat_id,
            client_id,
            request_id,
        ),
    )


# DB01
def test_initialize_creates_all_tables(db):
    assert get_tables(db) == EXPECTED_TABLES


# DB02
def test_predefined_event_seed(db):
    events = db.execute(
        "SELECT event_id, name FROM events"
    ).fetchall()

    assert events == [
        ("event-1", "Demo Event")
    ]


# DB03
def test_seed_contains_100_unique_seats(db):
    rows = db.execute(
        "SELECT event_id, seat_id FROM seats"
    ).fetchall()

    expected = {
        ("event-1", f"A{i:02d}")
        for i in range(1, 101)
    }

    assert len(rows) == 100
    assert set(rows) == expected


# DB04
def test_independent_databases_have_identical_seed(tmp_path):
    with closing(
        sqlite3.connect(tmp_path / "node1.db")
    ) as first, closing(
        sqlite3.connect(tmp_path / "node2.db")
    ) as second:
        initialize(first)
        initialize(second)

        for table in ("events", "seats"):
            first_rows = first.execute(
                f"SELECT * FROM {table} ORDER BY 1, 2"
            ).fetchall()

            second_rows = second.execute(
                f"SELECT * FROM {table} ORDER BY 1, 2"
            ).fetchall()

            assert first_rows == second_rows


# DB05
def test_repeated_initialization_is_idempotent(db):
    initialize(db)
    initialize(db)

    expected_counts = {
        "events": 1,
        "seats": 100,
        "bookings": 0,
        "request_results": 0,
        "raft_log": 0,
        "raft_metadata": 1,
        "state_metadata": 1,
        "clock_metadata": 1,
    }

    for table, expected in expected_counts.items():
        assert count_rows(db, table) == expected


# DB06
def test_reinitialization_preserves_existing_values(db):
    db.execute(
        """
        UPDATE raft_metadata
        SET current_term = 5,
            voted_for = 'n2',
            commit_index = 1
        WHERE singleton = 1
        """
    )

    db.execute(
        """
        UPDATE state_metadata
        SET last_applied = 1
        WHERE singleton = 1
        """
    )

    db.execute(
        """
        UPDATE clock_metadata
        SET lamport = 25
        WHERE singleton = 1
        """
    )

    db.execute(
        """
        INSERT INTO raft_log (
            log_index, term, command_json
        )
        VALUES (1, 5, '{}')
        """
    )

    insert_booking(db)
    db.commit()

    initialize(db)

    assert db.execute(
        """
        SELECT current_term, voted_for, commit_index
        FROM raft_metadata
        """
    ).fetchone() == (5, "n2", 1)

    assert db.execute(
        "SELECT last_applied FROM state_metadata"
    ).fetchone() == (1,)

    assert db.execute(
        "SELECT lamport FROM clock_metadata"
    ).fetchone() == (25,)

    assert count_rows(db, "bookings") == 1
    assert count_rows(db, "raft_log") == 1


# DB07
def test_data_persists_after_reopening(tmp_path):
    path = tmp_path / "persistent.db"

    with closing(sqlite3.connect(path)) as first:
        initialize(first)

        insert_booking(first)

        first.execute(
            """
            UPDATE clock_metadata
            SET lamport = 42
            WHERE singleton = 1
            """
        )

        first.commit()

    with closing(sqlite3.connect(path)) as reopened:
        initialize(reopened)

        assert count_rows(reopened, "bookings") == 1

        assert reopened.execute(
            "SELECT lamport FROM clock_metadata"
        ).fetchone() == (42,)


# DB08
def test_duplicate_seat_booking_is_rejected(db):
    insert_booking(db)

    with pytest.raises(sqlite3.IntegrityError):
        insert_booking(
            db,
            booking_id="booking-2",
            request_id="request-2",
        )

    assert count_rows(db, "bookings") == 1


# DB09
def test_duplicate_booking_request_id_is_rejected(db):
    insert_booking(db)

    with pytest.raises(sqlite3.IntegrityError):
        insert_booking(
            db,
            booking_id="booking-2",
            seat_id="A02",
        )

    assert count_rows(db, "bookings") == 1


# DB10
def test_booking_for_nonexistent_seat_is_rejected(db):
    with pytest.raises(sqlite3.IntegrityError):
        insert_booking(db, seat_id="Z999")

    assert count_rows(db, "bookings") == 0


# DB11
def test_seat_for_nonexistent_event_is_rejected(db):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            """
            INSERT INTO seats (event_id, seat_id)
            VALUES (?, ?)
            """,
            ("missing-event", "A01"),
        )

    assert count_rows(db, "seats") == 100


# DB12
def test_initial_protocol_metadata(db):
    assert db.execute(
        """
        SELECT singleton,
               current_term,
               voted_for,
               commit_index
        FROM raft_metadata
        """
    ).fetchone() == (1, 0, None, 0)

    assert db.execute(
        """
        SELECT singleton, last_applied, schema_version
        FROM state_metadata
        """
    ).fetchone() == (1, 0, 1)

    assert db.execute(
        """
        SELECT singleton, lamport
        FROM clock_metadata
        """
    ).fetchone() == (1, 0)

    assert count_rows(db, "raft_log") == 0


# DB13
def test_foreign_key_enforcement_enabled(db):
    result = db.execute(
        "PRAGMA foreign_keys"
    ).fetchone()[0]

    assert result == 1


# DB14
def test_file_backed_database_uses_wal(db):
    result = db.execute(
        "PRAGMA journal_mode"
    ).fetchone()[0]

    assert result.lower() == "wal"


# DB15
def test_full_synchronous_mode(db):
    result = db.execute(
        "PRAGMA synchronous"
    ).fetchone()[0]

    assert result == 2


# DB16
@pytest.mark.parametrize(
    "statement",
    [
        """
        INSERT INTO raft_metadata
        VALUES (2, 0, NULL, 0)
        """,
        """
        INSERT INTO state_metadata
        VALUES (2, 0, 1)
        """,
        """
        INSERT INTO clock_metadata
        VALUES (2, 0)
        """,
    ],
)
def test_additional_metadata_rows_are_rejected(
    db, statement
):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(statement)


# DB17
def test_unsupported_schema_version_is_rejected(db):
    insert_booking(db)

    db.execute(
        """
        UPDATE state_metadata
        SET schema_version = 99
        WHERE singleton = 1
        """
    )

    db.commit()

    with pytest.raises(
        RuntimeError,
        match="Unsupported schema version",
    ):
        initialize(db)

    assert db.execute(
        "SELECT schema_version FROM state_metadata"
    ).fetchone() == (99,)

    assert count_rows(db, "bookings") == 1
    assert count_rows(db, "seats") == 100
    assert not db.in_transaction


# DB18
def test_initialization_failure_rolls_back(tmp_path):
    path = tmp_path / "failed.db"

    with closing(sqlite3.connect(path)) as connection:

        def authorizer(action, arg1, arg2, name, source):
            if (
                action == sqlite3.SQLITE_INSERT
                and arg1 == "clock_metadata"
            ):
                return sqlite3.SQLITE_DENY

            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorizer)

        try:
            with pytest.raises(sqlite3.DatabaseError):
                initialize(connection)
        finally:
            connection.set_authorizer(None)

        assert not connection.in_transaction
        assert get_tables(connection) == set()

        initialize(connection)

        assert get_tables(connection) == EXPECTED_TABLES
        assert count_rows(connection, "events") == 1
        assert count_rows(connection, "seats") == 100


# DB19
def test_changes_do_not_affect_other_node_databases(
    tmp_path,
):
    with closing(
        sqlite3.connect(tmp_path / "node1.db")
    ) as first, closing(
        sqlite3.connect(tmp_path / "node2.db")
    ) as second:
        initialize(first)
        initialize(second)

        insert_booking(first)

        first.execute(
            """
            UPDATE clock_metadata
            SET lamport = 50
            WHERE singleton = 1
            """
        )

        first.commit()

        assert count_rows(first, "bookings") == 1
        assert count_rows(second, "bookings") == 0

        assert first.execute(
            "SELECT lamport FROM clock_metadata"
        ).fetchone() == (50,)

        assert second.execute(
            "SELECT lamport FROM clock_metadata"
        ).fetchone() == (0,)


# DB20
@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO raft_log VALUES (-1, 1, '{}')",
        "INSERT INTO raft_log VALUES (0, 1, '{}')",
        "INSERT INTO raft_log VALUES (1, -1, '{}')",
        "UPDATE raft_metadata SET current_term = -1",
        "UPDATE raft_metadata SET commit_index = -1",
        "UPDATE state_metadata SET last_applied = -1",
        "UPDATE clock_metadata SET lamport = -1",
        """
        INSERT INTO request_results
        VALUES ('req-1', 'hash', 'OK', '{}', -1)
        """,
    ],
)
def test_invalid_negative_values_are_rejected(
    db, statement
):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(statement)


# Additional edge cases

@pytest.mark.parametrize(
    "statement",
    [
        """
        INSERT INTO raft_log (log_index, term, command_json)
        VALUES (NULL, 1, '{}')
        """,
        """
        INSERT INTO raft_log (term, command_json)
        VALUES (1, '{}')
        """,
    ],
)
def test_log_index_must_be_explicit(db, statement):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(statement)

    assert count_rows(db, "raft_log") == 0


def test_incomplete_existing_schema_is_rejected(tmp_path):
    path = tmp_path / "incomplete.db"

    with closing(sqlite3.connect(path)) as connection:
        connection.execute(
            """
            CREATE TABLE events (
                event_id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            )
            """
        )

        connection.execute(
            """
            INSERT INTO events
            VALUES ('existing-event', 'Existing Event')
            """
        )

        connection.commit()

        with pytest.raises(
            RuntimeError,
            match="incomplete or incompatible schema",
        ):
            initialize(connection)

        assert get_tables(connection) == {"events"}

        assert connection.execute(
            "SELECT * FROM events"
        ).fetchall() == [
            ("existing-event", "Existing Event")
        ]


def test_initialization_rejects_active_transaction(db):
    insert_booking(db)

    assert db.in_transaction

    with pytest.raises(
        RuntimeError,
        match="no active transaction",
    ):
        initialize(db)

    assert db.in_transaction
    assert count_rows(db, "bookings") == 1

    db.rollback()

    assert count_rows(db, "bookings") == 0


def test_in_memory_database_initialization():
    with closing(sqlite3.connect(":memory:")) as connection:
        initialize(connection)

        assert get_tables(connection) == EXPECTED_TABLES
        assert count_rows(connection, "seats") == 100
        assert connection.execute(
            "PRAGMA foreign_keys"
        ).fetchone()[0] == 1

@pytest.mark.parametrize("index", [1.5, "invalid"])
def test_raft_log_index_requires_integer(db, index):
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            """
            INSERT INTO raft_log (
                log_index, term, command_json
            )
            VALUES (?, ?, ?)
            """,
            (index, 1, "{}"),
        )

    assert count_rows(db, "raft_log") == 0
