"""Tests for pure replicated command validation."""

import pytest

from src.common.schemas import (
    Command,
    CommandType,
    OrderingKey,
)
from src.replication.commands import validate_command


BOOK_PAYLOAD = {
    "request_id": "req-001",
    "client_id": "client-001",
    "event_id": "event-1",
    "seat_id": "A01",
}


@pytest.mark.parametrize(
    "command_type, payload",
    [
        (
            CommandType.BOOK,
            BOOK_PAYLOAD,
        ),
        (
            CommandType.BOOK,
            {
                **BOOK_PAYLOAD,
                "event_id": " ",
            },
        ),
        (
            CommandType.READ_SEATS,
            {
                "request_id": "read-001",
                "event_id": "missing-event",
            },
        ),
        (
            CommandType.READ_REQUEST,
            {
                "request_id": "read-002",
                "target_request_id": "missing-request",
            },
        ),
        (
            CommandType.NOOP,
            {},
        ),
    ],
)
def test_valid_command_is_not_mutated(command_type, payload):
    command = Command(
        type=command_type,
        payload=payload,
        ordering_key=OrderingKey(
            logical_timestamp=10,
            node_id="node-1",
            request_id="ordering-001",
        ),
    )

    before = command.model_dump(mode="python")

    assert validate_command(command) is None
    assert command.model_dump(mode="python") == before


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {
            "request_id": "req-001",
            "client_id": "client-001",
            "event_id": "event-1",
        },
        {
            **BOOK_PAYLOAD,
            "unexpected": True,
        },
        {
            **BOOK_PAYLOAD,
            "client_id": 123,
        },
        {
            **BOOK_PAYLOAD,
            "request_id": "",
        },
        {
            **BOOK_PAYLOAD,
            "seat_id": None,
        },
    ],
)
def test_sr04_reject_malformed_book(payload):
    command = Command(
        type=CommandType.BOOK,
        payload=payload,
    )

    before = command.model_dump(mode="python")

    with pytest.raises(
        ValueError,
        match="Invalid booking command payload",
    ):
        validate_command(command)

    assert command.model_dump(mode="python") == before


@pytest.mark.parametrize(
    "command_type, target_field",
    [
        (
            CommandType.READ_SEATS,
            "event_id",
        ),
        (
            CommandType.READ_REQUEST,
            "target_request_id",
        ),
    ],
)
@pytest.mark.parametrize(
    "case",
    [
        "missing_target",
        "extra_field",
        "blank_request",
        "blank_target",
        "invalid_request_type",
        "invalid_target_type",
    ],
)
def test_sr05_reject_malformed_read(
    command_type,
    target_field,
    case,
):
    payload = {
        "request_id": "read-001",
        target_field: "target-001",
    }

    if case == "missing_target":
        del payload[target_field]

    elif case == "extra_field":
        payload["unexpected"] = True

    elif case == "blank_request":
        payload["request_id"] = " "

    elif case == "blank_target":
        payload[target_field] = " "

    elif case == "invalid_request_type":
        payload["request_id"] = 123

    elif case == "invalid_target_type":
        payload[target_field] = None

    command = Command(
        type=command_type,
        payload=payload,
    )

    before = command.model_dump(mode="python")

    with pytest.raises(ValueError):
        validate_command(command)

    assert command.model_dump(mode="python") == before


def test_sr06_reject_nonempty_noop():
    command = Command(
        type=CommandType.NOOP,
        payload={"unexpected": True},
    )

    with pytest.raises(
        ValueError,
        match="Invalid NOOP command payload",
    ):
        validate_command(command)


@pytest.mark.parametrize(
    "command",
    [
        None,
        {"type": "NOOP", "payload": {}},
        Command.model_construct(
            type="NOOP",
            payload={},
        ),
        Command.model_construct(
            type=CommandType.NOOP,
            payload=[],
        ),
        Command.model_construct(
            type=CommandType.NOOP,
            payload={},
            ordering_key={
                "logical_timestamp": -1,
                "node_id": "node-1",
                "request_id": "req-001",
            },
        ),
    ],
)
def test_reject_invalid_command_models(command):
    with pytest.raises(ValueError):
        validate_command(command)


def test_reject_mutated_command():
    command = Command(
        type=CommandType.BOOK,
        payload=BOOK_PAYLOAD.copy(),
    )

    command.payload["request_id"] = 123

    with pytest.raises(ValueError):
        validate_command(command)
