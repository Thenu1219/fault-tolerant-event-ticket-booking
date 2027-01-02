"""Local Eventra UI. Run with the backend interpreter and -B."""
import argparse
import json
from identity import identity
import asyncio
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
import sys
from typing import Literal

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

ROOT = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT.parent))
from client.retry import BookingClient, ClientInputError
from src.common.schemas import NodeStatus


EVENT = "event-1"
FILES = {"index.html", "css/base.css", "css/customer.css", "css/dashboard.css",
         "assets/Inter.ttf", "assets/ticket.svg", "assets/naada-2027-home-hero.webp",
         "assets/naada-2027-event-details.webp"}
FILES.update(f"js/{name}.js" for name in ("app", "api", "customer", "dashboard", "components", "config"))


class Booking(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str = Field(min_length=1, max_length=256)
    client_id: str = Field(min_length=1, max_length=256)
    event_id: Literal["event-1"]
    seat_id: str = Field(pattern=r"^A(0[1-9]|[1-9][0-9]|100)$")


def deployment(size, lab=False):
    if size not in (3, 5):
        raise ValueError("Choose 3 or 5 nodes")
    return {f"node{i}": f"http://127.0.0.1:{(18000 if lab else 28000)+i}" for i in range(1, size+1)}


async def status(http, name, url):
    try:
        async with asyncio.timeout(1.3):
            response = await http.get(url + "/cluster/status")
            response.raise_for_status()
            node = NodeStatus.model_validate_json(response.content, strict=True)
            if node.node_id != name:
                raise ValueError("Identity mismatch")
            return dict(node.model_dump(), observed=datetime.now(timezone.utc).isoformat())
    except (httpx.HTTPError, TimeoutError, ValueError):
        return {"node_id": name, "observed": None}


def create_app(size, port=8028, lab=False):
    (ROOT / "runs").mkdir(exist_ok=True)
    origin_url = f"http://127.0.0.1:{port}"
    nodes = deployment(size, lab)
    activity = deque(maxlen=250)
    identities = {}

    def observe(record):
        key = record["operation_id"]
        kind = record["record_type"]
        if kind == "operation_start":
            identities[key] = record.get("request_id")
        record["request_id"] = identities.get(key)
        if kind == "operation_result":
            identities.pop(key, None)
        activity.appendleft({k: v for k, v in record.items() if k not in ("payload", "response")})

    @asynccontextmanager
    async def lifespan(app):
        app.state.scope = await asyncio.to_thread(identity, size, lab)
        async with BookingClient(nodes, observer=observe) as client, httpx.AsyncClient(
                trust_env=False, timeout=1.2) as http:
            app.state.client = client
            app.state.http = http
            yield

    app = FastAPI(lifespan=lifespan, openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1"])

    @app.middleware("http")
    async def local(request: Request, call_next):
        origin = request.headers.get("origin")
        if (origin and origin != origin_url) or request.headers.get("sec-fetch-site") == "cross-site":
            return JSONResponse({}, 403)
        if request.method == "POST" and request.headers.get("content-type","").split(";")[0] != "application/json":
            return JSONResponse({}, 415)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = "default-src 'self'; frame-ancestors 'none'; base-uri 'none'"
        return response

    @app.exception_handler(ClientInputError)
    async def invalid(request, exc):
        return JSONResponse({"category": "INVALID_REQUEST"}, 422)

    @app.get("/ui/session")
    async def session():
        return {"id": app.state.scope, "lab": lab, "size": size}

    @app.get("/ui/demo")
    async def demo():
        if not lab:
            return {"lab": False}
        report = ROOT / "runs" / (app.state.scope + ".json")
        from observations import crash_progress, readback
        data = json.loads(report.read_text()) if report.exists() else {}
        await asyncio.to_thread(crash_progress, data)
        return {"lab": True, "size": size, "report": data, "nodes": await readback(nodes)}

    @app.get("/ui/events")
    async def events():
        return await app.state.client.events()

    @app.get("/ui/seats")
    async def seats():
        return await app.state.client.seats(EVENT)

    @app.post("/ui/bookings")
    async def book(payload: Booking, request: Request):
        if request.headers.get("x-eventra-deployment") != app.state.scope:
            raise HTTPException(409, "Deployment changed. Reload before booking.")
        if await asyncio.to_thread(identity, size, lab) != app.state.scope:
            raise HTTPException(409, "Volume identity changed. Restart gateway.")
        return await app.state.client.book(payload.model_dump())

    @app.get("/ui/lookup")
    async def lookup(request_id: str):
        return await app.state.client.lookup(request_id)

    @app.get("/ui/status")
    async def cluster():
        return await asyncio.gather(*(status(app.state.http, k, v) for k, v in nodes.items()))

    @app.get("/ui/activity")
    async def observations():
        return list(activity)

    @app.get("/{path:path}")
    async def static(path: str):
        path = path or "index.html"
        if path not in FILES or not (ROOT / path).resolve().is_relative_to(ROOT):
            raise HTTPException(404)
        return FileResponse(ROOT / path)

    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, choices=(3, 5), required=True)
    parser.add_argument("--port", type=int, choices=(8028, 18028), default=8028)
    parser.add_argument("--lab", action="store_true")
    args = parser.parse_args()
    uvicorn.run(create_app(args.nodes, args.port, args.lab), host="127.0.0.1", port=args.port)
