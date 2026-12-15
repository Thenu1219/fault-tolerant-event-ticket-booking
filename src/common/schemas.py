from enum import Enum
from typing import Annotated, Generic, TypeVar

from pydantic import BaseModel, Field, JsonValue, model_validator


NonEmptyString = Annotated[str, Field(min_length=1)]
NonNegativeInt = Annotated[int, Field(ge=0)]
PositiveInt = Annotated[int, Field(gt=0)]

class NodeRole(str, Enum):
    FOLLOWER = "FOLLOWER"
    CANDIDATE = "CANDIDATE"
    LEADER = "LEADER"

class CommandType(str, Enum):
    BOOK = "BOOK"
    READ_SEATS = "READ_SEATS"
    READ_REQUEST = "READ_REQUEST"
    NOOP = "NOOP"

class BookingRequest(BaseModel):
    request_id: NonEmptyString
    client_id: NonEmptyString
    event_id: NonEmptyString
    seat_id: NonEmptyString

class OrderingKey(BaseModel):
    logical_timestamp: NonNegativeInt
    node_id: NonEmptyString
    request_id: NonEmptyString

class Command(BaseModel):
    type: CommandType
    payload: dict[str, JsonValue]
    ordering_key: OrderingKey | None = None


class LogEntry(BaseModel):
    index: PositiveInt
    term: PositiveInt
    command: Command


class RequestVote(BaseModel):
    term: NonNegativeInt
    candidate_id: NonEmptyString
    last_log_index: NonNegativeInt
    last_log_term: NonNegativeInt


class VoteResponse(BaseModel):
    term: NonNegativeInt
    vote_granted: bool


class AppendEntries(BaseModel):
    term: NonNegativeInt
    leader_id: NonEmptyString
    prev_log_index: NonNegativeInt
    prev_log_term: NonNegativeInt
    entries: list[LogEntry]
    leader_commit: NonNegativeInt


class AppendResponse(BaseModel):
    term: NonNegativeInt
    success: bool
    match_index: NonNegativeInt
    conflict_index: PositiveInt | None = None


PayloadT = TypeVar("PayloadT", bound=BaseModel)


class RpcEnvelope(BaseModel, Generic[PayloadT]):
    message_id: NonEmptyString
    sender_id: NonEmptyString
    lamport: NonNegativeInt
    correlation_id: NonEmptyString | None = None
    payload: PayloadT


class NodeStatus(BaseModel):
    node_id: NonEmptyString
    role: NodeRole
    term: NonNegativeInt
    leader_id: str | None = None
    commit_index: NonNegativeInt
    last_applied: NonNegativeInt
    last_log_index: NonNegativeInt
    lamport: NonNegativeInt

    @model_validator(mode="after")
    def validate_indices(self) -> "NodeStatus":
        if not (
            self.last_applied
            <= self.commit_index
            <= self.last_log_index
        ):
            raise ValueError(
                "Indices must satisfy last_applied <= "
                "commit_index <= last_log_index"
            )

        return self
