"""Pure validation for replicated commands and new client ingress."""

from pydantic import ValidationError

from src.common.schemas import BookingRequest, Command, CommandType, OrderingKey


def require_raw_fields(model, model_type) -> None:
    """Reject malformed native models before serialization can hide fields."""
    if (
        type(model) is not model_type
        or vars(model).keys() != model_type.model_fields.keys()
        or model.model_extra
    ):
        raise ValueError("Invalid model fields")


def _guard(command: Command) -> None:
    require_raw_fields(command, Command)
    if type(command.type) is not CommandType:
        raise ValueError("Invalid command type")
    key = command.ordering_key
    if key is not None:
        require_raw_fields(key, OrderingKey)
        if (
            type(key.logical_timestamp) is not int
            or key.logical_timestamp < 0
            or type(key.node_id) is not str
            or not key.node_id
            or type(key.request_id) is not str
            or not key.request_id
        ):
            raise ValueError("Invalid ordering key")


def parse_booking_request(command: Command) -> BookingRequest:
    """Validate historical BOOK payloads (including legacy whitespace IDs)."""
    _guard(command)
    if command.type != CommandType.BOOK:
        raise ValueError("Expected a BOOK command")
    if type(command.payload) is not dict or any(
        type(k) is not str or type(v) is not str
        for k, v in command.payload.items()
    ):
        raise ValueError("Invalid booking command payload")
    try:
        return BookingRequest.model_validate(
            command.payload, strict=True, extra="forbid"
        )
    except ValidationError as exc:
        raise ValueError("Invalid booking command payload") from exc


def parse_read_payload(command: Command, target_field: str) -> tuple[str, str]:
    """Validate a read invocation and target without changing either."""
    _guard(command)
    payload = command.payload
    if type(payload) is not dict or (
        any(type(k) is not str for k in payload)
        or set(payload) != {"request_id", target_field}
    ):
        raise ValueError("Invalid read command payload")
    request_id, target_id = payload["request_id"], payload[target_field]
    if type(request_id) is not str or not request_id.strip():
        raise ValueError("Invalid read invocation identifier")
    if type(target_id) is not str or not target_id.strip():
        raise ValueError("Invalid read target identifier")
    return request_id, target_id


def _snapshot(command: Command) -> Command:
    _guard(command)
    if command.type == CommandType.BOOK:
        parse_booking_request(command)
    elif command.type == CommandType.READ_SEATS:
        parse_read_payload(command, "event_id")
    elif command.type == CommandType.READ_REQUEST:
        parse_read_payload(command, "target_request_id")
    elif command.type == CommandType.NOOP:
        if type(command.payload) is not dict or command.payload:
            raise ValueError("Invalid NOOP command payload")
    try:
        return Command.model_validate(
            command.model_dump(mode="python", warnings="error"),
            strict=True, extra="forbid",
        )
    except (ValidationError, ValueError, TypeError, AttributeError) as exc:
        raise ValueError("Invalid command") from exc


def validate_command(command: Command) -> None:
    """Reject malformed historical commands without database operations."""
    _snapshot(command)


def owned_client_command(command: Command) -> Command:
    """Own a strict new-client snapshot without altering historical rules."""
    owned = _snapshot(command)
    if owned.type == CommandType.NOOP:
        raise ValueError("NOOP is not a client proposal")
    for identifier in owned.payload.values():
        if not identifier.strip():
            raise ValueError("Blank client identifier")
        try:
            identifier.encode("utf-8", errors="strict")
        except UnicodeError as exc:
            raise ValueError("Invalid client identifier") from exc
    return owned
