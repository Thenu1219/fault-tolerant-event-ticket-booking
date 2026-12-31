"""SK02, SK06–08, SK13, SK25: opt-in API and policy separation."""

import pytest
from fastapi.testclient import TestClient

from src.main import create_app
from test_node import config

PATH = "/admin/v1/clock"
FAULT = "/admin/v1/faults"


def test_sk06_disabled(config):
    app = create_app(config, enable_faults=False)
    assert PATH not in app.openapi()["paths"]
    with TestClient(app) as client:
        assert client.get(PATH).status_code == 404
        assert client.get(PATH + "/trace").status_code == 404
        assert app.state.runtime.clock_control is None


def test_sk07_sk08_sk13_sk25_controls(config):
    app = create_app(config, enable_faults=True)
    assert TestClient(app).get(PATH).status_code == 503
    with TestClient(app) as client:
        before = client.get(PATH)
        assert before.status_code == 200
        assert before.headers["cache-control"] == "no-store"
        initial = before.json()
        assert initial["member_ids"] == sorted(config.cluster_members)
        assert initial["offset_ms"] == 0
        fault = client.put(FAULT, json={"partition_groups": [["node1"], ["node2", "node3"]],
                                        "rules": []})
        assert fault.status_code == 200
        clock_before = client.get("/cluster/status").json()["lamport"]
        changed = client.put(PATH, json={"offset_ms": 10000, "capture_enabled": True})
        assert changed.status_code == 200 and changed.json()["capture_enabled"]
        assert changed.json()["offset_ms"] == 10000
        assert client.get(PATH + "/trace").json()["events"] == []
        assert client.delete(PATH).json()["offset_ms"] == 0
        assert client.get(FAULT).json() == fault.json()
        assert client.get("/cluster/status").json()["lamport"] == clock_before
    with TestClient(create_app(config, enable_faults=True)) as client:
        restarted = client.get(PATH + "/trace").json()
        assert restarted["instance_id"] != initial["instance_id"]
        assert restarted["capture_generation"] == 0 and not restarted["events"]
        assert restarted["offset_ms"] == 0 and not restarted["capture_enabled"]


@pytest.mark.parametrize("raw,media,status", [
    (b"{}", "application/json", 422),
    (b'{"offset_ms":0,"capture_enabled":true,"extra":0}', "application/json", 422),
    (b'{"offset_ms":0,"offset_ms":1,"capture_enabled":true}', "application/json", 422),
    (b'{"offset_ms":true,"capture_enabled":true}', "application/json", 422),
    (b'{"offset_ms":NaN,"capture_enabled":true}', "application/json", 422),
    (b'{"offset_ms":1e999,"capture_enabled":true}', "application/json", 422),
    (b'{"offset_ms":60001,"capture_enabled":true}', "application/json", 422),
    (b'{"offset_ms":0,"capture_enabled":1}', "application/json", 422),
    (b"\xff", "application/json", 422),
    (b"{}", "text/plain", 422),
    (b" " * 16385, "application/json", 413),
])
def test_sk02_atomic_api_reject(config, raw, media, status):
    with TestClient(create_app(config, enable_faults=True)) as client:
        old = client.put(PATH, json={"offset_ms": -10000, "capture_enabled": True}).json()
        response = client.put(PATH, content=raw, headers={"content-type": media})
        assert response.status_code == status and response.headers["cache-control"] == "no-store"
        current = client.get(PATH).json()
        assert {k:v for k,v in current.items() if k != "application_time_s"} == {
            k:v for k,v in old.items() if k != "application_time_s"
        }
