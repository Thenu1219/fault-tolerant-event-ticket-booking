"""CL01, CL04, CL21, CL22: command-line boundary and safe JSONL."""

import asyncio
import json
import os
import subprocess
import sys
from uuid import UUID

import httpx
import pytest

from client import BookingClient
from client import __main__ as cli
from test_client_retry import NODES, book_reply, rejection, lookup_reply, seat_reply

ARGS = ["book","--client-id"," a\n雪 ","--event-id","event-1","--seat-id","A01"]


def install_transport(monkeypatch, handler):
    monkeypatch.setenv("FTB_CLIENT_NODES",json.dumps(NODES))
    def factory(nodes, observer):
        return BookingClient(nodes,observer=observer,transport=httpx.MockTransport(handler))
    monkeypatch.setattr(cli,"BookingClient",factory)


def test_cl01_import_help(monkeypatch):
    env = os.environ.copy()
    env.pop("FTB_CLIENT_NODES",None)
    for args in [["-c","import client; import client.__main__"],["-m","client","--help"]]:
        result = subprocess.run([sys.executable,*args],env=env,capture_output=True,text=True,timeout=15)
        assert result.returncode == 0 and not result.stderr
        if "--help" in args:
            assert "lookup" in result.stdout
        else:
            assert not result.stdout


@pytest.mark.parametrize("explicit", [None," explicit/雪\n "])
def test_cl04_cl21_id_generated_once_and_flushed(monkeypatch,capsys,explicit):
    seen, logs = [], []
    def handler(request):
        logs.extend(json.loads(line) for line in capsys.readouterr().out.splitlines())
        body = json.loads(request.content)
        seen.append(body)
        if len(seen) == 1:
            assert logs[0]["record_type"] == "operation_start"
            assert logs[0]["payload"] == body
            return rejection(hint="c",rid=body["request_id"])
        return book_reply(rid=body["request_id"])
    install_transport(monkeypatch,handler)
    args = ["--start-node","b",*ARGS]
    if explicit is not None:
        args.extend(["--request-id",explicit])
    assert cli.main(args) == 0
    logs.extend(json.loads(line) for line in capsys.readouterr().out.splitlines())
    assert seen[0] == seen[1]
    if explicit is None:
        assert UUID(seen[0]["request_id"]).version == 4
    else:
        assert seen[0]["request_id"] == explicit
    assert seen[0]["client_id"] == " a\n雪 "
    assert [r["record_type"] for r in logs] == ["operation_start","attempt","attempt","operation_result"]
    assert logs[1]["contacted_node"] == "b" and logs[2]["contacted_node"] == "c"


@pytest.mark.parametrize("outcome,expected", [("CONFIRMED",0),("ID_REUSE",1),
    ("SEAT_ALREADY_BOOKED",1),("EVENT_NOT_FOUND",1),("SEAT_NOT_FOUND",1)])
def test_cl22_book_exit(monkeypatch,capsys,outcome,expected):
    install_transport(monkeypatch,lambda r:book_reply(outcome,rid=json.loads(r.content)["request_id"]))
    assert cli.main(ARGS+["--request-id","fixed"]) == expected
    assert json.loads(capsys.readouterr().out.splitlines()[-1])["outcome"] == outcome


@pytest.mark.parametrize("outcome,expected",[("CONFIRMED",0),("SEAT_ALREADY_BOOKED",0),("REQUEST_NOT_FOUND",1)])
def test_cl22_lookup_exit(monkeypatch,capsys,outcome,expected):
    install_transport(monkeypatch,lambda r:lookup_reply("fixed",outcome))
    assert cli.main(["lookup","--request-id","fixed"]) == expected


def test_cl22_unknown_exit(monkeypatch,capsys):
    install_transport(monkeypatch,lambda r:rejection("QUEUE_FULL",rid=json.loads(r.content)["request_id"]))
    assert cli.main(["--budget",".12",*ARGS]) == 3
    final=json.loads(capsys.readouterr().out.splitlines()[-1])
    assert final["category"] == "OUTCOME_UNKNOWN" and final["payload"]["request_id"] == final["request_id"]


@pytest.mark.parametrize("args", [ARGS+["--request-id"," "],["--budget","nan",*ARGS],
                                  ["--start-node","no",*ARGS],["seats","--event-id",""]])
def test_cl22_invalid_input(monkeypatch,capsys,args):
    install_transport(monkeypatch,lambda r:pytest.fail("unexpected send"))
    assert cli.main(args) == 2 and capsys.readouterr().err


def test_cl22_missing_env_and_args(monkeypatch,capsys):
    monkeypatch.delenv("FTB_CLIENT_NODES",raising=False)
    assert cli.main(["events"]) == 2
    with pytest.raises(SystemExit) as exc:
        cli.main(["book"])
    assert exc.value.code == 2


def test_cl22_validated_422(monkeypatch):
    install_transport(monkeypatch,lambda r:rejection("INVALID_REQUEST"))
    assert cli.main(ARGS) == 2


def test_cl22_interrupt(monkeypatch):
    monkeypatch.setenv("FTB_CLIENT_NODES",json.dumps(NODES))
    def interrupted(coro):
        coro.close()
        raise KeyboardInterrupt
    monkeypatch.setattr(asyncio,"run",interrupted)
    assert cli.main(ARGS) == 130


def test_cl22_programming_error_not_invalid(monkeypatch):
    def handler(request):
        raise RuntimeError("unexpected local error")
    install_transport(monkeypatch,handler)
    assert cli.main(ARGS) == 4
