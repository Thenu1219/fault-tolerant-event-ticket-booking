import pytest
from pydantic import ValidationError

from src.common.schemas import (
    NodeRole,
    CommandType,
    BookingRequest,
    OrderingKey,
    Command,
    LogEntry,
    RequestVote,
    VoteResponse,
    AppendEntries,
    AppendResponse,
    RpcEnvelope,
    NodeStatus,
)


# S01 - Valid booking request
def test_valid_booking_request():
    request = BookingRequest(
        request_id="req-001",
        client_id="client-01",
        event_id="event-1",
        seat_id="A01",
    )

    assert request.request_id == "req-001"
    assert request.seat_id == "A01"


# S02 - Empty required identifiers
@pytest.mark.parametrize(
    "field",
    ["request_id", "client_id", "event_id", "seat_id"],
)
def test_empty_required_identifier(field):
    data = {
        "request_id": "req-001",
        "client_id": "client-01",
        "event_id": "event-1",
        "seat_id": "A01",
    }

    data[field] = ""

    with pytest.raises(ValidationError):
        BookingRequest(**data)


# S03 - Invalid enum values
@pytest.mark.parametrize("enum_class", [NodeRole, CommandType])
def test_invalid_enum(enum_class):
    with pytest.raises(ValueError):
        enum_class("INVALID")


# S04 - Valid RequestVote
def test_valid_request_vote():
    vote = RequestVote(
        term=1,
        candidate_id="n1",
        last_log_index=0,
        last_log_term=0,
    )

    assert vote.term == 1
    assert vote.candidate_id == "n1"


# S05 - Negative term or log index
@pytest.mark.parametrize(
    "field",
    ["term", "last_log_index", "last_log_term"],
)
def test_negative_vote_value(field):
    data = {
        "term": 1,
        "candidate_id": "n1",
        "last_log_index": 0,
        "last_log_term": 0,
    }

    data[field] = -1

    with pytest.raises(ValidationError):
        RequestVote(**data)


# S06 - Empty AppendEntries heartbeat
def test_empty_append_entries():
    heartbeat = AppendEntries(
        term=1,
        leader_id="n1",
        prev_log_index=0,
        prev_log_term=0,
        entries=[],
        leader_commit=0,
    )

    assert heartbeat.entries == []


# S07 - Valid nested LogEntry
def test_valid_nested_log_entry():
    entry = LogEntry(
        index=1,
        term=1,
        command={
            "type": "BOOK",
            "payload": {
                "request_id": "req-001",
                "client_id": "client-01",
                "event_id": "event-1",
                "seat_id": "A01",
            },
            "ordering_key": {
                "logical_timestamp": 5,
                "node_id": "n1",
                "request_id": "req-001",
            },
        },
    )

    assert entry.index == 1
    assert isinstance(entry.command, Command)
    assert entry.command.type == CommandType.BOOK
    assert isinstance(entry.command.ordering_key, OrderingKey)


# S08 - Zero index or term in actual log entry
@pytest.mark.parametrize("field", ["index", "term"])
def test_invalid_log_entry_position(field):
    data = {
        "index": 1,
        "term": 1,
        "command": {
            "type": "NOOP",
            "payload": {},
        },
    }

    data[field] = 0

    with pytest.raises(ValidationError):
        LogEntry(**data)


# S09 - Invalid nested log entry
def test_invalid_nested_log_entry():
    with pytest.raises(ValidationError):
        AppendEntries(
            term=1,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=[
                {
                    "index": 0,
                    "term": 1,
                    "command": {
                        "type": "NOOP",
                        "payload": {},
                    },
                }
            ],
            leader_commit=0,
        )


# S10 - Negative Lamport timestamp
def test_negative_lamport_timestamp():
    with pytest.raises(ValidationError):
        RpcEnvelope[RequestVote](
            message_id="msg-001",
            sender_id="n1",
            lamport=-1,
            payload=RequestVote(
                term=1,
                candidate_id="n1",
                last_log_index=0,
                last_log_term=0,
            ),
        )


# S11 - Typed RPC envelope JSON round trip
@pytest.mark.parametrize(
    "payload",
    [
        RequestVote(
            term=1,
            candidate_id="n1",
            last_log_index=0,
            last_log_term=0,
        ),
        VoteResponse(
            term=1,
            vote_granted=True,
        ),
        AppendEntries(
            term=1,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0,
        ),
        AppendResponse(
            term=1,
            success=True,
            match_index=0,
        ),
    ],
)
def test_rpc_envelope_json_round_trip(payload):
    envelope_type = RpcEnvelope[type(payload)]

    envelope = envelope_type(
        message_id="msg-001",
        sender_id="n1",
        lamport=5,
        payload=payload,
    )

    serialized = envelope.model_dump_json()
    restored = envelope_type.model_validate_json(serialized)

    assert restored == envelope
    assert isinstance(restored.payload, type(payload))


# S12 - Incorrect RPC payload type
def test_incorrect_rpc_payload():
    with pytest.raises(ValidationError):
        RpcEnvelope[RequestVote](
            message_id="msg-001",
            sender_id="n1",
            lamport=5,
            payload=VoteResponse(
                term=1,
                vote_granted=True,
            ),
        )


# S13 - Valid NodeStatus
def test_valid_node_status():
    status = NodeStatus(
        node_id="n1",
        role=NodeRole.LEADER,
        term=1,
        leader_id="n1",
        commit_index=5,
        last_applied=3,
        last_log_index=8,
        lamport=10,
    )

    assert status.role == NodeRole.LEADER
    assert status.last_applied == 3


# S14 - Inconsistent diagnostic indices
@pytest.mark.parametrize(
    "applied, committed, logged",
    [
        (6, 5, 8),
        (3, 9, 8),
        (-1, 5, 8),
    ],
)
def test_inconsistent_node_status(applied, committed, logged):
    with pytest.raises(ValidationError):
        NodeStatus(
            node_id="n1",
            role=NodeRole.FOLLOWER,
            term=1,
            commit_index=committed,
            last_applied=applied,
            last_log_index=logged,
            lamport=10,
        )


# S15 - Valid NOOP command
def test_valid_noop_command():
    command = Command(
        type=CommandType.NOOP,
        payload={},
    )

    assert command.type == CommandType.NOOP
    assert command.payload == {}
    assert command.ordering_key is None
