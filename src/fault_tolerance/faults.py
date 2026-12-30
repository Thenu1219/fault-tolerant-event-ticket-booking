"""Volatile, deterministic peer faults for an explicitly enabled local lab."""

import asyncio
from dataclasses import dataclass
import json
from typing import Literal

from src.config import NodeConfig

MAX_CONTROL_BYTES = 16 * 1024
Phase = Literal["request", "response", "inbound", "reply"]


class PeerFaultRejected(Exception):
    """Expected peer omission, not a local runtime failure."""


def strict_json(raw: bytes):
    """Reject duplicate keys, non-finite constants and invalid UTF-8."""
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result

    def constant(_):
        raise ValueError("Invalid JSON constant")

    return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs,
                      parse_constant=constant)


@dataclass(frozen=True)
class FaultRule:
    peer_id: str
    phase: Literal["request", "response"]
    action: Literal["drop", "delay"]
    delay_ms: int | None = None


@dataclass(frozen=True)
class FaultConfig:
    partition_groups: tuple[tuple[str, ...], ...] | None = None
    rules: tuple[FaultRule, ...] = ()

    def wire(self) -> dict:
        return {
            "partition_groups": None if self.partition_groups is None else [
                list(group) for group in self.partition_groups],
            "rules": [
                {"peer_id": r.peer_id, "phase": r.phase, "action": r.action,
                 **({"delay_ms": r.delay_ms} if r.delay_ms is not None else {})}
                for r in self.rules
            ],
        }


def parse_config(value, member_ids, node_id) -> FaultConfig:
    """Validate the entire wire replacement before constructing owned values."""
    members = frozenset(member_ids)
    if node_id not in members or type(value) is not dict or set(value) != {
        "partition_groups", "rules"
    }:
        raise ValueError("Invalid fault configuration")
    groups = value["partition_groups"]
    canonical_groups = None
    if groups is not None:
        if type(groups) is not list or not 2 <= len(groups) <= len(members):
            raise ValueError("Invalid partition groups")
        seen = set()
        canonical = []
        for group in groups:
            if type(group) is not list or not group:
                raise ValueError("Empty or invalid group")
            for member in group:
                if type(member) is not str or member not in members or member in seen:
                    raise ValueError("Invalid or duplicate partition member")
                seen.add(member)
            canonical.append(tuple(sorted(group)))
        if seen != members:
            raise ValueError("Partition must contain all fixed members")
        canonical_groups = tuple(sorted(canonical))
    rows = value["rules"]
    if type(rows) is not list or len(rows) > 2 * (len(members) - 1):
        raise ValueError("Invalid rule collection")
    rules = []
    used = set()
    for row in rows:
        if (type(row) is not dict or not {"peer_id", "phase", "action"} <= set(row)
                or set(row) - {"peer_id", "phase", "action", "delay_ms"}):
            raise ValueError("Invalid rule fields")
        peer, phase, action = (row[k] for k in ("peer_id", "phase", "action"))
        delay = row.get("delay_ms")
        if (type(peer) is not str or peer not in members or peer == node_id
                or type(phase) is not str or phase not in ("request", "response")
                or type(action) is not str or action not in ("drop", "delay")
                or (peer, phase) in used):
            raise ValueError("Invalid or duplicate directed rule")
        if action == "delay":
            if type(delay) is not int or not 1 <= delay <= 5000:
                raise ValueError("Invalid delay")
        elif delay is not None:
            raise ValueError("Drop cannot include a delay")
        used.add((peer, phase))
        rules.append(FaultRule(peer, phase, action, delay))
    return FaultConfig(canonical_groups,
                       tuple(sorted(rules, key=lambda r: (r.peer_id, r.phase))))


@dataclass(frozen=True)
class FaultSnapshot:
    node_id: str
    member_ids: tuple[str, ...]
    revision: int
    config: FaultConfig
    counters: tuple[tuple[str, str, str, int], ...]

    def wire(self) -> dict:
        counts = {}
        for peer, phase, action, count in self.counters:
            counts.setdefault(peer, {}).setdefault(phase, {})[action] = count
        return {"node_id": self.node_id, "member_ids": list(self.member_ids),
                "revision": self.revision, "config": self.config.wire(),
                "counters": counts}


class FaultController:
    """One runtime-local policy; synchronous changes on its owning loop."""

    def __init__(self, config: NodeConfig):
        self._node_id = config.node_id
        self._members = tuple(sorted(config.cluster_members))
        self._config = FaultConfig()
        self._revision = 0
        self._counters: dict[tuple[str, str, str], int] = {}

    @property
    def revision(self) -> int:
        return self._revision

    def configure(self, rule: FaultConfig | dict) -> FaultConfig:
        # Revalidate typed inputs as well as untrusted JSON; no awaits or aliasing.
        if isinstance(rule, FaultConfig):
            rule = rule.wire()
        candidate = parse_config(rule, self._members, self._node_id)
        if candidate != self._config:
            self._config = candidate
            self._revision += 1
        return self._config

    def clear(self) -> None:
        self.configure(FaultConfig())

    def snapshot(self) -> FaultSnapshot:
        return FaultSnapshot(self._node_id, self._members, self._revision,
                             self._config, tuple((*key, n) for key, n in
                                                 sorted(self._counters.items())))

    def _count(self, peer, phase, action):
        key = (peer, phase, action)
        self._counters[key] = self._counters.get(key, 0) + 1

    def check(self, peer_id: str, phase: Phase, revision: int) -> None:
        if peer_id not in self._members or peer_id == self._node_id:
            raise ValueError("Unknown fault peer")
        groups = self._config.partition_groups
        if groups is not None and not any(
            self._node_id in g and peer_id in g for g in groups
        ):
            self._count(peer_id, phase, "partition")
            raise PeerFaultRejected("Peer partition")
        if revision != self._revision:
            self._count(peer_id, phase, "fence")
            raise PeerFaultRejected("Peer policy changed")

    async def _before(self, peer_id, phase, revision):
        self.check(peer_id, phase, revision)
        rule = next((r for r in self._config.rules
                     if (r.peer_id, r.phase) == (peer_id, phase)), None)
        if rule is None:
            return
        if rule.action == "drop":
            self._count(peer_id, phase, "drop")
            raise PeerFaultRejected("Injected peer omission")
        self._count(peer_id, phase, "delay")
        await asyncio.sleep(rule.delay_ms / 1000)
        self.check(peer_id, phase, revision)

    async def before_request(self, peer_id, revision):
        await self._before(peer_id, "request", revision)

    async def before_response(self, peer_id, revision):
        await self._before(peer_id, "response", revision)

    def check_inbound(self, peer_id) -> int:
        revision = self.revision
        self.check(peer_id, "inbound", revision)
        return revision

    def check_reply(self, peer_id, revision):
        self.check(peer_id, "reply", revision)
