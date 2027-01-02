"""Run against an isolated stack. Uses a disposable gateway and real HTTP."""
import asyncio
import sys
import httpx
import uvicorn
from gateway import create_app, ROOT, FILES
from identity import identity


async def test(size, lab, port):
    server = uvicorn.Server(uvicorn.Config(create_app(size,port,lab),host="127.0.0.1",
                                          port=port, access_log=False))
    task = asyncio.create_task(server.serve())
    try:
        while not server.started:
            if task.done():
                raise RuntimeError("Gateway startup failed")
            await asyncio.sleep(.1)
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}/ui/",trust_env=False) as http:
            scope = (await http.get("session")).json()["id"]
            assert scope==identity(size,lab)
            assert (await http.get("demo")).json()["lab"] is lab
            assert (await http.post("demo",json={})).status_code == 405
            assert (await http.get(f"http://127.0.0.1:{port}/admin/v1/clock")).status_code == 404
            assert (await http.post("bookings",headers={"X-Eventra-Deployment":"old-deployment"},
                json=dict(client_id="test",request_id="stale",event_id="event-1",seat_id="A99"))).status_code==409
            print("PASS session, stale write blocked, no control routes",scope,flush=True)
            for path in ("admin/v1/clock", "admin/v1/faults"):
                assert (await http.post(f"http://127.0.0.1:{port}/"+path,json={})).status_code in (404,405)
            for file in FILES:
                assert (await http.get(f"http://127.0.0.1:{port}/"+file)).content == (ROOT/file).read_bytes()
            print("PASS static assets",len(FILES))
            if lab or "--browser" in sys.argv:
                nodes = (await http.get("status")).json()
                assert len(nodes)==size and all(n["observed"] for n in nodes)
                print(nodes,flush=True)
                process = await asyncio.create_subprocess_exec("node",str(ROOT/"browser.cjs"),str(port),str(size),sys.argv[2])
                assert await process.wait()==0
    finally:
        server.should_exit=True
        await task


if __name__=="__main__":
    asyncio.run(test(int(sys.argv[1]),sys.argv[2]=="lab",18028 if "--alternate" in sys.argv else 8028))
