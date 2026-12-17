
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from src.config import NodeConfig, load_config


def make_members(size=3):
    return {
        f"n{i}": f"http://localhost:{8000 + i}"
        for i in range(1, size + 1)
    }


def make_config(**overrides):
    settings = {
        "node_id": "n1",
        "cluster_members": make_members(),
        "db_path": Path("data/n1.db"),
    }

    settings.update(overrides)

    return NodeConfig(**settings)


@pytest.fixture
def valid_env(monkeypatch):
    variables = (
        "NODE_ID",
        "CLUSTER_MEMBERS",
        "DB_PATH",
        "HEARTBEAT_INTERVAL_MS",
        "ELECTION_TIMEOUT_MIN_MS",
        "ELECTION_TIMEOUT_MAX_MS",
        "RPC_TIMEOUT_MS",
    )

    for name in variables:
        monkeypatch.delenv(name, raising=False)

    monkeypatch.setenv("NODE_ID", "n1")
    monkeypatch.setenv(
        "CLUSTER_MEMBERS", json.dumps(make_members())
    )
    monkeypatch.setenv("DB_PATH", "data/n1.db")


# CFG01 and CFG02
@pytest.mark.parametrize(
    "size, expected_quorum",
    [(3, 2), (5, 3)],
)
def test_cluster_size_and_quorum(size, expected_quorum):
    config = make_config(cluster_members=make_members(size))

    assert config.cluster_size == size
    assert config.quorum_size == expected_quorum


# CFG03
def test_peers_exclude_local_node():
    config = make_config()

    assert config.peers == {
        "n2": "http://localhost:8002",
        "n3": "http://localhost:8003",
    }


# CFG04
def test_missing_local_node():
    with pytest.raises(ValidationError):
        make_config(node_id="n9")


# CFG05
@pytest.mark.parametrize("size", [0, 1, 2, 4, 6])
def test_invalid_cluster_size(size):
    with pytest.raises(ValidationError):
        make_config(cluster_members=make_members(size))


# CFG06
@pytest.mark.parametrize(
    "address",
    [
        "",
        "not-a-url",
        "localhost:8002",
        "ftp://localhost:8002",
        "http://",
    ],
)
def test_invalid_member_url(address):
    members = make_members()
    members["n2"] = address

    with pytest.raises(ValidationError):
        make_config(cluster_members=members)


@pytest.mark.parametrize(
    "address",
    [
        "http://localhost:8001",
        "http://localhost:8001/",
        "http://LOCALHOST:8001",
    ],
)
def test_duplicate_member_address(address):
    members = make_members()
    members["n2"] = address

    with pytest.raises(ValidationError):
        make_config(cluster_members=members)


# CFG07
@pytest.mark.parametrize(
    "field",
    [
        "heartbeat_interval_ms",
        "election_timeout_min_ms",
        "election_timeout_max_ms",
        "rpc_timeout_ms",
    ],
)
@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_invalid_timing_values(field, value):
    with pytest.raises(ValidationError):
        make_config(**{field: value})


# CFG08
@pytest.mark.parametrize(
    "overrides",
    [
        {"election_timeout_max_ms": 750},
        {"election_timeout_max_ms": 700},
        {"heartbeat_interval_ms": 750},
        {"heartbeat_interval_ms": 800},
        {"rpc_timeout_ms": 750},
        {"rpc_timeout_ms": 800},
    ],
)
def test_invalid_timing_relationships(overrides):
    with pytest.raises(ValidationError):
        make_config(**overrides)


# CFG09
def test_default_timing_values():
    config = make_config()

    assert config.heartbeat_interval_ms == 150
    assert config.election_timeout_min_ms == 750
    assert config.election_timeout_max_ms == 1500
    assert config.rpc_timeout_ms == 300


# CFG10
def test_load_config_from_environment(valid_env):
    config = load_config()

    assert config.node_id == "n1"
    assert config.cluster_members == make_members()
    assert config.db_path == Path("data/n1.db")
    assert config.quorum_size == 2
    assert config.heartbeat_interval_ms == 150


# CFG11
def test_malformed_membership_json(valid_env, monkeypatch):
    monkeypatch.setenv("CLUSTER_MEMBERS", "{invalid")

    with pytest.raises(ValueError):
        load_config()


# CFG12
@pytest.mark.parametrize(
    "variable",
    ["NODE_ID", "CLUSTER_MEMBERS", "DB_PATH"],
)
def test_missing_required_environment_variable(
    valid_env, monkeypatch, variable
):
    monkeypatch.delenv(variable)

    with pytest.raises(ValueError):
        load_config()


# CFG13
def test_environment_timing_overrides(valid_env, monkeypatch):
    monkeypatch.setenv("HEARTBEAT_INTERVAL_MS", "200")
    monkeypatch.setenv("ELECTION_TIMEOUT_MIN_MS", "900")
    monkeypatch.setenv("ELECTION_TIMEOUT_MAX_MS", "1800")
    monkeypatch.setenv("RPC_TIMEOUT_MS", "400")

    config = load_config()

    assert config.heartbeat_interval_ms == 200
    assert config.election_timeout_min_ms == 900
    assert config.election_timeout_max_ms == 1800
    assert config.rpc_timeout_ms == 400


# CFG14
def test_peers_dictionary_is_independent():
    config = make_config()
    peers = config.peers

    peers.clear()

    assert config.cluster_size == 3
    assert len(config.peers) == 2


# Additional validation tests
@pytest.mark.parametrize("node_id", ["", "   "])
def test_empty_node_id(node_id):
    with pytest.raises(ValidationError):
        make_config(node_id=node_id)


def test_empty_member_id():
    members = make_members()
    members[""] = members.pop("n3")

    with pytest.raises(ValidationError):
        make_config(cluster_members=members)


@pytest.mark.parametrize("path", ["", "   "])
def test_empty_database_path(path):
    with pytest.raises(ValidationError):
        make_config(db_path=path)


def test_original_membership_dictionary_is_independent():
    members = make_members()
    config = make_config(cluster_members=members)

    members.clear()

    assert config.cluster_size == 3


def test_public_membership_dictionary_is_independent():
    config = make_config()

    config.cluster_members.clear()

    assert config.cluster_size == 3
    assert config.quorum_size == 2


def test_membership_cannot_be_reassigned():
    config = make_config()

    with pytest.raises(ValidationError):
        config.cluster_members = make_members(5)


def test_invalid_environment_timing(valid_env, monkeypatch):
    monkeypatch.setenv("RPC_TIMEOUT_MS", "invalid")

    with pytest.raises(ValueError):
        load_config()


@pytest.mark.parametrize("membership", ["[]", "null", "123"])
def test_invalid_membership_json_type(
    valid_env, monkeypatch, membership
):
    monkeypatch.setenv("CLUSTER_MEMBERS", membership)

    with pytest.raises(ValidationError):
        load_config()


def test_dictionary_conversion_preserves_membership():
    config = make_config()

    exported = dict(config)
    exported["cluster_members"].clear()

    assert config.cluster_members == make_members()
    assert config.cluster_size == 3
    assert config.quorum_size == 2
    assert len(config.peers) == 2


def test_model_dump_preserves_membership():
    config = make_config()

    exported = config.model_dump()
    exported["cluster_members"].clear()

    assert config.cluster_members == make_members()
    assert config.cluster_size == 3
    assert config.quorum_size == 2
    assert len(config.peers) == 2
