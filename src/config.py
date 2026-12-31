
import os
from pathlib import Path
from typing import Annotated

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)


from src.common.wire_validation import (
    NonObjectJSONError, WireValidationError, canonical_root_origin, strict_json_object,
)


PositiveMilliseconds = Annotated[int, Field(gt=0, strict=True)]


class NodeConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    node_id: str
    cluster_members: dict[str, str]
    db_path: Path

    heartbeat_interval_ms: PositiveMilliseconds = 150
    election_timeout_min_ms: PositiveMilliseconds = 750
    election_timeout_max_ms: PositiveMilliseconds = 1500
    rpc_timeout_ms: PositiveMilliseconds = 300

    def __getattribute__(self, name: str):
        value = super().__getattribute__(name)

        if name == "cluster_members":
            return value.copy()

        return value

    def __iter__(self):
        for name, value in super().__iter__():
            if name == "cluster_members":
                yield name, value.copy()
            else:
                yield name, value

    @field_validator("node_id")
    @classmethod
    def validate_node_id(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Node ID must not be empty")

        try:
            value.encode("utf-8")
        except UnicodeError:
            raise ValueError("Invalid node ID encoding") from None

        return value

    @field_validator("cluster_members")
    @classmethod
    def validate_membership(
        cls, members: dict[str, str]
    ) -> dict[str, str]:
        if len(members) not in (3, 5):
            raise ValueError(
                "Cluster must contain exactly 3 or 5 nodes"
            )

        addresses = set()

        for node_id, address in members.items():
            if not node_id.strip():
                raise ValueError("Member ID must not be empty")

            try:
                node_id.encode("utf-8")
            except UnicodeError:
                raise ValueError("Invalid member ID encoding") from None

            normalized = canonical_root_origin(address)

            if normalized in addresses:
                raise ValueError("Duplicate node address")

            addresses.add(normalized)

        return members.copy()

    @field_validator("db_path", mode="before")
    @classmethod
    def validate_db_path(cls, value):
        if isinstance(value, str) and not value.strip():
            raise ValueError("Database path must not be empty")

        return value

    @model_validator(mode="after")
    def validate_configuration(self):
        if self.node_id not in self.cluster_members:
            raise ValueError(
                "Local node must exist in cluster membership"
            )

        if self.election_timeout_max_ms <= self.election_timeout_min_ms:
            raise ValueError(
                "Maximum election timeout must exceed minimum"
            )

        if self.heartbeat_interval_ms >= self.election_timeout_min_ms:
            raise ValueError(
                "Heartbeat interval must be below minimum election timeout"
            )

        if self.rpc_timeout_ms >= self.election_timeout_min_ms:
            raise ValueError(
                "RPC timeout must be below minimum election timeout"
            )

        return self

    @property
    def cluster_size(self) -> int:
        return len(self.cluster_members)

    @property
    def quorum_size(self) -> int:
        return self.cluster_size // 2 + 1

    @property
    def peers(self) -> dict[str, str]:
        return {
            node_id: address
            for node_id, address in self.cluster_members.items()
            if node_id != self.node_id
        }


def load_config() -> NodeConfig:
    required = ("NODE_ID", "CLUSTER_MEMBERS", "DB_PATH")

    for name in required:
        if not os.environ.get(name, "").strip():
            raise ValueError(
                f"Missing required environment variable: {name}"
            )

    try:
        members = strict_json_object(os.environ["CLUSTER_MEMBERS"])
    except NonObjectJSONError:
        # Preserve the existing field-level ValidationError for a valid
        # JSON document of the wrong top-level type, without logging it.
        raise ValidationError.from_exception_data("NodeConfig", [{
            "type": "dict_type", "loc": ("cluster_members",), "input": "<non-object JSON>",
        }]) from None
    except WireValidationError:
        raise ValueError("Invalid CLUSTER_MEMBERS JSON") from None

    settings = {
        "node_id": os.environ["NODE_ID"],
        "cluster_members": members,
        "db_path": os.environ["DB_PATH"],
    }

    timing_variables = {
        "HEARTBEAT_INTERVAL_MS": "heartbeat_interval_ms",
        "ELECTION_TIMEOUT_MIN_MS": "election_timeout_min_ms",
        "ELECTION_TIMEOUT_MAX_MS": "election_timeout_max_ms",
        "RPC_TIMEOUT_MS": "rpc_timeout_ms",
    }

    for env_name, field_name in timing_variables.items():
        if env_name in os.environ:
            try:
                settings[field_name] = int(os.environ[env_name])
            except ValueError as exc:
                raise ValueError(
                    f"{env_name} must be an integer"
                ) from exc

    return NodeConfig(**settings)
