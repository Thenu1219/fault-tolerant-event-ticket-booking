"""Read-only projections for Demo Tools."""
import asyncio
import json
from pathlib import Path

from scripts.clock_skew import Operator as ClockOperator
from scripts.faults import Operator
import httpx


async def readback(nodes):
    async with httpx.AsyncClient(trust_env=False,timeout=2) as http:
        clocks = ClockOperator(nodes,http)

        async def read(node):
            def policy():
                with httpx.Client(trust_env=False,timeout=2) as client:
                    return Operator(nodes,client).request(node)["config"]

            config, clock = await asyncio.gather(asyncio.to_thread(policy),clocks.status(node),
                                                 return_exceptions=True)
            return dict(node=node,policy=None if isinstance(config,Exception) else config,
                        offset=clock.get("offset_ms") if isinstance(clock,dict) else None,
                        capture=clock.get("capture_enabled") if isinstance(clock,dict) else None)
        return await asyncio.gather(*(read(n) for n in nodes))


def crash_progress(report):
    """Use only markers emitted by the independent verifier in the current run."""
    entry = report.get("crash")
    if not entry:
        return
    folder = Path(__file__).parent / "runs"
    file = folder / Path(entry["file"]).name
    if not file.name.endswith(".log") or not file.is_file():
        return
    details = []
    target = None
    previous = None
    with file.open(encoding="utf-8",errors="replace") as stream:
        for line in stream:
            if not line.startswith("{"):
                continue
            try:
                event = json.loads(line)
            except ValueError:
                continue
            marker = event.get("marker")
            if marker == "durable_snapshots":
                watermark = event["watermark"]
            elif marker == "docker_restart_identity":
                target = event["node"]
                details.append(f"{target} restart · fixed target {watermark}")
            elif marker == "status_sample" and target and event["status"]["node_id"] == target:
                node = event["status"]
                sample = (node["last_log_index"],node["commit_index"],node["last_applied"])
                if sample != previous:
                    details.append(f"{target} log / commit / applied · {sample}")
                    previous = sample
            elif marker == "workload_summary":
                details.append(f"Settled · {event['settled_confirmed']} confirmed · "
                               f"{event['settled_conflicts']} conflicts · {event['unresolved']} unresolved")
    entry["observations"].extend(details)
