"""Identity-checked, bounded clock administration for trusted local labs only."""

import argparse
import asyncio
from datetime import datetime, timezone
import json
import math
import os
import sys
import time
from uuid import UUID

import httpx

from client.retry import parse_nodes, validate_nodes
from src.fault_tolerance.faults import strict_json
from src.ordering.skew_control import TRACE_LIMIT, TraceEvent, validate_settings

PATH = "/admin/v1/clock"
MAX_REPLY_BYTES = 2 * 1024 * 1024
DEADLINE_S = 3.0
STATUS_KEYS = {
    "node_id", "member_ids", "instance_id", "offset_ms", "application_time_s",
    "capture_enabled", "capture_generation", "total_captured", "evicted", "capture_errors",
}
EVENT_KEYS = set(TraceEvent.__dataclass_fields__)
RPC_TYPES = {"RequestVote", "VoteResponse", "AppendEntries", "AppendResponse"}


class ControlError(RuntimeError):
    """A request cannot be reported as verified."""


def emit(**fields):
    print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(), **fields},
                     allow_nan=False), flush=True)


def _count(value):
    return type(value) is int and value >= 0


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _text(value):
    return type(value) is str and bool(value.strip())


def _uuid(value):
    return _text(value) and str(UUID(value)) == value


def validate_snapshot(result, node, members, *, trace=False):
    if (type(result) is not dict
            or set(result) != STATUS_KEYS | ({"events"} if trace else set())
            or result["node_id"] != node or result["member_ids"] != sorted(members)
            or not _uuid(result["instance_id"])):
        raise ValueError("Invalid clock snapshot identity or fields")
    validate_settings(result["offset_ms"], result["capture_enabled"])
    if not _finite(result["application_time_s"]):
        raise ValueError("Invalid application time")
    for name in ("capture_generation", "total_captured", "evicted", "capture_errors"):
        if not _count(result[name]):
            raise ValueError("Invalid capture counter")
    total = result["total_captured"]
    if (result["evicted"] != max(0, total - TRACE_LIMIT)
            or (result["capture_generation"] == 0 and
                (total or result["capture_enabled"] or result["capture_errors"]))
            or (result["capture_errors"] and result["capture_enabled"])):
        raise ValueError("Inconsistent capture counters")
    if trace:
        events = result["events"]
        if type(events) is not list or len(events) != min(total, TRACE_LIMIT):
            raise ValueError("Invalid trace length")
        for seq, event in enumerate(events, start=result["evicted"] + 1):
            if (type(event) is not dict or set(event) != EVENT_KEYS
                    or event["node_id"] != node or event["instance_id"] != result["instance_id"]
                    or type(event["capture_generation"]) is not int
                    or event["capture_generation"] != result["capture_generation"]
                    or type(event["seq"]) is not int or event["seq"] != seq
                    or event["event"] not in ("send_attempt", "receive_accepted")
                    or not _text(event["message_id"]) or event["sender_id"] not in members
                    or (event["correlation_id"] is not None and not _text(event["correlation_id"]))
                    or event["message_id"] == event["correlation_id"]
                    or event["rpc_type"] not in RPC_TYPES
                    or not all(_count(event[k]) for k in ("wire_lamport", "local_before", "local_after"))
                    or not _finite(event["wall_time_s"])):
                raise ValueError("Invalid trace event")
            validate_settings(event["offset_ms"], False)
    return result


class Operator:
    def __init__(self, nodes, client: httpx.AsyncClient):
        self.nodes = validate_nodes(nodes)
        self.members = sorted(self.nodes)
        self.client = client

    async def request(self, node, method="GET", config=None, *, trace=False):
        if node not in self.nodes:
            raise ControlError("Unknown target")
        start = time.monotonic()
        status = None
        try:
            async with asyncio.timeout(DEADLINE_S):
                async with self.client.stream(
                    method, self.nodes[node] + PATH + ("/trace" if trace else ""),
                    json=config, follow_redirects=False,
                ) as reply:
                    status = reply.status_code
                    if status != 200:
                        raise ControlError(f"HTTP {status}")
                    raw = bytearray()
                    async for chunk in reply.aiter_bytes():
                        if len(raw) + len(chunk) > MAX_REPLY_BYTES:
                            raise ControlError("Clock response exceeded bounds")
                        raw.extend(chunk)
                result = validate_snapshot(strict_json(bytes(raw)), node, self.members, trace=trace)
            return result
        except (httpx.HTTPError, ValueError, TypeError, OverflowError, TimeoutError,
                RecursionError, ControlError) as exc:
            emit(node=node, method=method, status=status, duration_s=time.monotonic()-start,
                 success=False, error=str(exc),
                 recovery="Outcome unverified; inspect status and explicitly clear if needed")
            raise ControlError("Clock operation unverified") from exc

    async def status(self, node):
        return await self.request(node)

    async def trace(self, node):
        return await self.request(node, trace=True)

    async def set(self, node, offset_ms, capture_enabled):
        validate_settings(offset_ms, capture_enabled)
        config = {"offset_ms": offset_ms, "capture_enabled": capture_enabled}
        before = await self.status(node)
        mutated = await self.request(node, "PUT", config)
        after = await self.status(node)
        for snapshot in (mutated, after):
            if (snapshot["instance_id"] != before["instance_id"]
                    or any(snapshot[k] != v for k, v in config.items())):
                raise ControlError("Clock replacement readback mismatch; inspect status")
        if mutated["capture_generation"] != after["capture_generation"]:
            raise ControlError("Capture generation changed; inspect status")
        return after

    async def clear(self, node):
        before = await self.status(node)
        mutated = await self.request(node, "DELETE")
        after = await self.status(node)
        for snapshot in (mutated, after):
            if (snapshot["instance_id"] != before["instance_id"]
                    or snapshot["offset_ms"] != 0 or snapshot["capture_enabled"]):
                raise ControlError("Clock clear readback mismatch; inspect status")
        return after


async def _run(args, nodes):
    async with httpx.AsyncClient(timeout=DEADLINE_S, trust_env=False,
                                 follow_redirects=False) as client:
        operator = Operator(nodes, client)
        if args.command == "set":
            return await operator.set(args.node, args.offset_ms, args.capture)
        return await getattr(operator, args.command)(args.node)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("status", "set", "trace", "clear"):
        command = commands.add_parser(name)
        command.add_argument("--node", required=True)
        if name == "set":
            command.add_argument("--offset-ms", required=True, type=int)
            command.add_argument("--capture", action="store_true")
    args = parser.parse_args(argv)
    start = time.monotonic()
    try:
        nodes = parse_nodes(os.environ.get("FTB_CLIENT_NODES", ""))
        if args.node not in nodes:
            raise ValueError("Unknown target")
        if args.command == "set":
            validate_settings(args.offset_ms, args.capture)
        snapshot = asyncio.run(_run(args, nodes))
        emit(operation=args.command, node=args.node, success=True,
             duration_s=time.monotonic()-start, snapshot=snapshot)
        return 0
    except (ValueError, ControlError, RuntimeError) as exc:
        emit(operation=args.command, node=args.node, success=False,
             duration_s=time.monotonic()-start, error=str(exc),
             recovery="Check target status before retrying; explicitly clear if needed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
