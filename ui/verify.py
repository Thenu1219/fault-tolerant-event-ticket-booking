"""Run only against an isolated demo cluster. Consumes one available seat."""
import asyncio
import sys
import json
from uuid import uuid4
import httpx
from gateway import ROOT, BookingClient, deployment, create_app


async def check():
    for size in (3, 5):
        assert len(deployment(size)) == size
        create_app(size)
    try:
        deployment(4)
    except ValueError:
        pass
    else:
        raise AssertionError("Unexpected membership accepted")

    port = 18028 if "--alternate" in sys.argv else 8028
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}/ui/", trust_env=False, timeout=15) as client:
        client.headers["X-Eventra-Deployment"] = (await client.get("session")).json()["id"]
        async def seats():
            data = (await client.get("seats")).json()
            assert data["category"] == "DEFINITIVE" and data["outcome"] == "OK"
            return {s["seat_id"] for s in data["response"]["seats"] if s["available"]}

        async def submit(payload):
            return (await client.post("bookings", json=payload)).json()

        events = (await client.get("events")).json()
        assert any(e["event_id"] == "event-1" for e in events["response"]["events"])
        before = await seats()
        seat = sorted(before)[0]
        requests = [dict(request_id=str(uuid4()), client_id=str(uuid4()), event_id="event-1", seat_id=seat)
                    for _ in range(2)]
        results = await asyncio.gather(*(submit(p) for p in requests))
        assert all(r["category"] == "DEFINITIVE" for r in results)
        assert sorted(r["outcome"] for r in results) == ["CONFIRMED", "SEAT_ALREADY_BOOKED"]
        winner = next(r for r in results if r["outcome"] == "CONFIRMED")
        replay = await submit(winner["payload"])
        assert replay["outcome"] == "CONFIRMED" and replay["response"]["replayed"]
        assert replay["response"]["original_applied_index"] == winner["response"]["original_applied_index"]
        reuse = await submit(dict(winner["payload"], client_id=str(uuid4())))
        assert reuse["outcome"] == "ID_REUSE"
        after = await seats()
        assert after == before - {seat}
        nodes = (await client.get("status")).json()
        assert len(nodes) == (await client.get("session")).json()["size"] and all(n["observed"] for n in nodes)
        assert (await client.post("bookings", json={})).status_code == 422
        assert (await client.get(f"http://127.0.0.1:{port}/gateway.py")).status_code == 404
        assert (await client.get(f"http://127.0.0.1:{port}/cluster/status")).status_code == 404
        assert (await client.post("bookings",json=requests[0],headers={"Origin":"https://example.org"})).status_code == 403
        report = dict(events=events, before=len(before), after=len(after), competing=results,
                      replay=replay, reuse=reuse, nodes=nodes)
        (ROOT/"evidence").mkdir(exist_ok=True)
        (ROOT/"evidence"/f"results-{uuid4()}.json").write_text(json.dumps(report,indent=2))
        print("LIVE", seat, [r["outcome"] for r in results], "replay", replay["response"]["replayed"],
              "available",len(before),len(after))

    def timeout(request):
        raise httpx.ReadTimeout("synthetic timeout")

    async with BookingClient(deployment(3),transport=httpx.MockTransport(timeout)) as test:
        assert (await test.book(requests[0], budget=.2)).category == "OUTCOME_UNKNOWN"
        assert (await test.lookup(requests[0]["request_id"], budget=.2)).category == "UNAVAILABLE"
        assert (await test.seats("event-1", budget=.2)).category == "UNAVAILABLE"
        print("MOCK transport timeout passed: unknown write, unavailable reads")
    print("PASS 3/5 configuration, reject 4, validation, origin and route checks")


if __name__ == "__main__":
    asyncio.run(check())
