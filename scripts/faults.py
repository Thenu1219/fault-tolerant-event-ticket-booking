"""Bounded, identity-checked operator commands for trusted local fault labs."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time

import httpx

from client.retry import parse_nodes
from src.fault_tolerance.faults import FaultConfig, MAX_CONTROL_BYTES, parse_config, strict_json

PATH = "/admin/v1/faults"
EMPTY = FaultConfig().wire()


def emit(**fields):
    print(json.dumps({"utc": datetime.now(timezone.utc).isoformat(), **fields},
                     ensure_ascii=True), flush=True)


class ControlError(RuntimeError):
    """A control action or its readback could not be verified."""


class Operator:
    def __init__(self, nodes, client):
        self.nodes = dict(nodes)
        self.client = client
        self.members = sorted(nodes)

    def request(self, node, method="GET", config=None):
        start = time.monotonic()
        status = None
        try:
            with self.client.stream(method, self.nodes[node] + PATH, json=config) as reply:
                status = reply.status_code
                if status != 200:
                    raise ControlError(f"{node}: HTTP {status}")
                raw = bytearray()
                for chunk in reply.iter_bytes():
                    if len(raw) + len(chunk) > 64 * 1024 or time.monotonic() - start > 3:
                        raise ControlError(f"{node}: control reply exceeded bounds")
                    raw.extend(chunk)
            result = strict_json(bytes(raw))
            if (type(result) is not dict or result.get("node_id") != node
                    or result.get("member_ids") != self.members
                    or type(result.get("revision")) is not int or result["revision"] < 0
                    or type(result.get("counters")) is not dict):
                raise ControlError(f"{node}: identity or snapshot mismatch")
            policy = parse_config(result.get("config"), self.members, node).wire()
            if policy != result["config"]:
                raise ControlError(f"{node}: noncanonical readback")
            if method == "PUT" and policy != config:
                raise ControlError(f"{node}: replacement mismatch")
            if method == "DELETE" and policy != EMPTY:
                raise ControlError(f"{node}: clear mismatch")
            emit(node=node, method=method, status=status, snapshot=result,
                 duration_s=time.monotonic()-start, success=True)
            return result
        except (httpx.HTTPError, ValueError, KeyError, ControlError, RecursionError) as exc:
            emit(node=node, method=method, status=status, error=str(exc),
                 duration_s=time.monotonic()-start, success=False)
            raise ControlError(f"{node}: control operation failed") from exc

    def status(self):
        result, unresolved = {}, []
        for name in self.members:
            try:
                result[name] = self.request(name)
            except ControlError:
                unresolved.append(name)
        if unresolved:
            raise ControlError(f"Unverified nodes: {unresolved}")
        return result

    def set(self, node, config):
        canonical = parse_config(config, self.members, node).wire()
        self.request(node)
        self.request(node, "PUT", canonical)
        result = self.request(node)
        if result["config"] != canonical:
            raise ControlError(f"{node}: final readback mismatch")
        return result

    def clear(self, node):
        self.request(node)  # Verify identity before mutating.
        self.request(node, "DELETE")
        result = self.request(node)
        if result["config"] != EMPTY:
            raise ControlError(f"{node}: clear readback mismatch")
        return result

    def heal(self):
        unresolved = []
        for node in self.members:
            try:
                self.clear(node)
            except ControlError:
                unresolved.append(node)
        if unresolved:
            emit(operation="heal", success=False, unresolved=unresolved,
                 recovery="Manually clear/restart unresolved nodes; rerun heal and status")
            raise ControlError("Heal incomplete")
        emit(operation="heal", success=True, barrier="all_empty")

    def partition(self, groups):
        policy = parse_config({"partition_groups": groups, "rules": []},
                              self.members, self.members[0]).wire()
        first = self.status()
        if any(s["config"] not in (EMPTY, policy) for s in first.values()):
            raise ControlError("Refusing to overwrite unrelated active rules")
        start = time.monotonic()
        emit(operation="partition", marker="start", policy=policy)
        try:
            for node in self.members:
                self.request(node, "PUT", policy)
            final = self.status()
            if any(s["config"] != policy for s in final.values()):
                raise ControlError("Partition readback mismatch")
        except ControlError:
            emit(operation="partition", success=False, marker="partial_install")
            try:
                self.heal()
            except ControlError:
                pass
            raise
        emit(operation="partition", success=True, barrier="all_matching",
             duration_s=time.monotonic()-start)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status")
    commands.add_parser("heal")
    set_cmd = commands.add_parser("set")
    set_cmd.add_argument("--node", required=True)
    set_cmd.add_argument("--rule-file", required=True)
    clear = commands.add_parser("clear")
    clear.add_argument("--node", required=True)
    cut = commands.add_parser("partition")
    cut.add_argument("--groups", nargs="+", required=True)
    args = parser.parse_args(argv)
    try:
        nodes = parse_nodes(os.environ.get("FTB_CLIENT_NODES", ""))
        node = getattr(args, "node", None)
        if node is not None and node not in nodes:
            raise ValueError("Unknown target")
        config = None
        if args.command == "set":
            with Path(args.rule_file).open("rb") as source:
                raw = source.read(MAX_CONTROL_BYTES + 1)
            if len(raw) > MAX_CONTROL_BYTES:
                raise ValueError("Rule file too large")
            config = strict_json(raw)
            parse_config(config, nodes, node)
        if args.command == "partition":
            groups = [g.split(",") for g in args.groups]
            parse_config({"partition_groups": groups, "rules": []}, nodes, next(iter(nodes)))
    except (ValueError, OSError, RecursionError) as exc:
        emit(success=False, error=str(exc))
        return 2
    try:
        with httpx.Client(timeout=3, follow_redirects=False, trust_env=False) as client:
            operator = Operator(nodes, client)
            if args.command == "status":
                operator.status()
            elif args.command == "heal":
                operator.heal()
            elif args.command == "partition":
                operator.partition(groups)
            elif args.command == "set":
                operator.set(node, config)
            else:
                operator.clear(node)
    except ControlError as exc:
        emit(success=False, error=str(exc))
        return 1
    emit(operation=args.command, success=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
