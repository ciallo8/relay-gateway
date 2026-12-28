"""Run a disposable loopback server with in-process simulated deployments."""
import asyncio
import socket
import time
from collections import Counter
import httpx
import uvicorn
from gateway import create


async def main():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(create(rpm=1000), log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            while not server.started:
                if task.done():
                    await task
                    raise RuntimeError("startup failed")
                await asyncio.sleep(.02)
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{sock.getsockname()[1]}",
                    trust_env=False, headers={"Authorization": "Bearer demo-key"}) as client:
                times, nodes = [], Counter()
                async def worker():
                    for _ in range(20):
                        start = time.perf_counter()
                        r = await client.post("/v1/chat/completions", json={"model":"chat",
                            "messages":[{"role":"user","content":"test"}]})
                        r.raise_for_status()
                        assert r.json()["choices"][0]["message"]["content"] == "Demo: test"
                        times.append((time.perf_counter()-start)*1000)
                        nodes[r.headers["x-relay-node"]] += 1
                start = time.perf_counter()
                await asyncio.gather(*(worker() for _ in range(10)))
                print(nodes, "rps", round(len(times)/(time.perf_counter()-start), 2),
                      "p95_ms", round(sorted(times)[189], 2))
        finally:
            server.should_exit = True
            await task


if __name__ == "__main__":
    asyncio.run(main())
