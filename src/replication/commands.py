"""Pure validation for replicated commands."""

from pydantic import ValidationError

from src.common.schemas import (
    BookingRequest,
    Command,
    CommandType,
)


def parse_booking_request(command: Command) -> BookingRequest:
    """Validate and return the existing booking request model."""

    if command.type != CommandType.BOOK:
        raise ValueError("Expected a BOOK command")

    try:
        return BookingRequest.model_validate(
            command.payload,
            strict=True,
            extra="forbid",
        )
    except ValidationError as exc:
        raise ValueError("Invalid booking command payload") from exc


def parse_read_payload(
    command: Command,
    target_field: str,
) -> tuple[str, str]:
    """Validate a read invocation and target without changing either."""

    payload = command.payload

    if not isinstance(payload, dict) or (
        set(payload) != {"request_id", target_field}
    ):
        raise ValueError("Invalid read command payload")

    request_id = payload["request_id"]
    target_id = payload[target_field]

    if not isinstance(request_id, str) or not request_id.strip():
        raise ValueError("Invalid read invocation identifier")

    if not isinstance(target_id, str) or not target_id.strip():
        raise ValueError("Invalid read target identifier")

    return request_id, target_id


def validate_command(command: Command) -> None:
    """Reject malformed commands without performing any database operation."""

    if not isinstance(command, Command):
        raise ValueError("Invalid command")

    try:
        validated = Command.model_validate(
            command.model_dump(
                mode="python",
                warnings=False,
            ),
            strict=True,
            extra="forbid",
        )
    except (
        ValidationError,
        ValueError,
        TypeError,
        AttributeError,
    ) as exc:
        raise ValueError("Invalid command") from exc

    if validated.type == CommandType.BOOK:
        parse_booking_request(validated)

    elif validated.type == CommandType.READ_SEATS:
        parse_read_payload(validated, "event_id")

    elif validated.type == CommandType.READ_REQUEST:
        parse_read_payload(validated, "target_request_id")

    elif validated.type == CommandType.NOOP:
        if validated.payload:
            raise ValueError("Invalid NOOP command payload")

    else:
        raise ValueError("Unsupported command type")
