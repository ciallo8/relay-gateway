"""Paired synthetic benchmark using HTTPX ASGI transport, no provider traffic."""
import asyncio
import json
import os
import time
from collections import Counter
from pathlib import Path
import httpx
from demo import echo
from gateway import create


async def trial(adaptive):
    async def upstream(req):
        await asyncio.sleep(.3 if req.url.host == "east.invalid" else .02)
        return echo(req)

    app = create(transport=httpx.MockTransport(upstream), adaptive=adaptive, rpm=1000)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                base_url="http://local", headers={"Authorization": "Bearer demo-key"}) as c:
            queue = iter(range(120))
            nodes, times = Counter(), []
            async def worker():
                for _ in queue:
                    start = time.perf_counter()
                    r = await c.post("/v1/chat/completions", json={"model":"chat",
                        "messages":[{"role":"user","content":"benchmark"}]})
                    r.raise_for_status()
                    times.append(round(1000*(time.perf_counter()-start), 2))
                    nodes[r.headers["x-relay-node"]] += 1
            start = time.perf_counter()
            await asyncio.gather(*(worker() for _ in range(10)))
            return dict(mode="adaptive" if adaptive else "weighted", nodes=nodes,
                        rps=round(120/(time.perf_counter()-start), 2),
                        p50=sorted(times)[59], p95=sorted(times)[113], samples_ms=times)


async def main():
    os.environ["GATEWAY_KEYS"] = "demo-key"
    results = []
    for adaptive in (False, True, True, False, False, True):
        row = await trial(adaptive)
        print({k:v for k,v in row.items() if k != "samples_ms"}, flush=True)
        results.append(row)
    Path("comparison.json").write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
