import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Depends, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from prometheus_client import CollectorRegistry, Counter, Histogram, generate_latest
from redis.asyncio import Redis
from redis.exceptions import RedisError
import anyio

from demo import NODES, echo
from routing import Pool, Target
from ledger import Ledger, Audit
from policy import Bucket
from sqlalchemy.exc import SQLAlchemyError
from fastapi.responses import FileResponse
import math


class ManagedStream(StreamingResponse):
    # Even a disconnect before the first yielded byte must release the lease.
    def __init__(self, content, cleanup, **kwargs):
        super().__init__(content, **kwargs)
        self.cleanup = cleanup

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self.body_iterator.aclose()
                finally:
                    await self.cleanup()


class Failure(Exception):
    def __init__(self, status, reason):
        self.status, self.reason = status, reason


def create(config=None, transport=None, rpm=60, redis=None, *,
           db="sqlite+aiosqlite://", daily=10000, adaptive=False, admin=None):
    demo = config is None
    nodes = [Target(**item) for item in (NODES if demo else config)]
    if not nodes or len(set(n.name for n in nodes)) != len(nodes):
        raise ValueError("Expected distinct deployment names")
    keys = os.getenv("GATEWAY_KEYS", "demo-key" if demo else "").split(",")
    if any(not k.strip() or k != k.strip() for k in keys):
        raise ValueError("Configure GATEWAY_KEYS")
    tokens = {}
    pools = {}
    for n in nodes:
        if not demo and (n.url.scheme != "https" or not os.getenv(n.key_env)):
            raise ValueError(f"Check HTTPS endpoint and credentials for {n.name}")
        tokens[n.name] = "demo" if demo else os.environ[n.key_env]
        pools.setdefault(n.alias, Pool([])).nodes.append(n)
    if daily < 1 or admin in keys:
        raise ValueError("Set positive DAILY_LIMIT and separate ADMIN_KEY")
    for pool in pools.values():
        pool.adaptive = adaptive
    limiter = Bucket(rpm, redis)
    ledger = Ledger(db)
    registry = CollectorRegistry()
    def counter(name, labels):
        return Counter("relay_" + name, name, labels, registry=registry)
    attempts = counter("attempts", ["node", "result"])
    usage = counter("tokens", ["node", "kind"])
    cost = counter("estimated_usd", ["node"])
    streams = counter("streams", ["node", "result"])
    latency = Histogram("relay_header_seconds", "Time to upstream headers", ["node"],
                        registry=registry)

    @asynccontextmanager
    async def lifespan(app):
        backend = transport or (httpx.MockTransport(echo) if demo else None)
        async with httpx.AsyncClient(transport=backend, trust_env=False,
                                     timeout=httpx.Timeout(60, connect=5)) as client:
            app.state.client = client
            try:
                await ledger.start()
                yield
            finally:
                await ledger.engine.dispose()
                if redis is not None:
                    await redis.aclose()

    app = FastAPI(title="Relay Gateway", lifespan=lifespan)

    app.add_middleware(Audit, ledger=ledger)

    async def operator(request: Request):
        if not admin or not secrets.compare_digest(request.headers.get("authorization", "").encode(),
                                                   ("Bearer " + admin).encode()):
            raise Failure(401, "Admin key required")

    @app.get("/admin")
    async def dashboard():
        return FileResponse(Path(__file__).with_name("dashboard.html"))

    @app.get("/admin/stats")
    async def stats(key=Depends(operator)):
        return {"calls": await ledger.recent(), "adaptive": adaptive, "daily": daily,
                "nodes": [{"name": n.name, "weight": n.weight, "state": pools[n.alias].state(n.name),
                           "busy": pools[n.alias].busy.get(n.name, 0)} for n in nodes]}

    @app.exception_handler(Failure)
    async def failure(request, exc):
        headers = {"Retry-After": str(max(1, math.ceil(60 / rpm)))} if exc.status == 429 else {}
        if exc.reason == "Daily quota reached":
            headers["Retry-After"] = str(86400 - int(time.time()) % 86400)
        return JSONResponse({"error": {"message": exc.reason, "type": "gateway_error"}},
                            status_code=exc.status, headers=headers)

    async def auth(request: Request):
        header = request.headers.get("authorization", "").encode()
        for k in keys:
            if secrets.compare_digest(header, ("Bearer " + k).encode()):
                return k
        raise Failure(401, "Invalid API key")

    @app.get("/health")
    async def health():
        return {"status": "ok", "demo": demo}

    @app.get("/v1/models")
    async def models(key=Depends(auth)):
        return dict(object="list", data=[dict(id=a, object="model", created=0,
                                              owned_by="relay") for a in pools])

    @app.get("/metrics")
    async def metrics(key=Depends(operator)):
        return Response(generate_latest(registry), media_type="text/plain; version=0.0.4")

    def record(node, data, row):
        info = data.get("usage")
        if isinstance(info, dict):
            for kind, price in [("prompt", node.input_price), ("completion", node.output_price)]:
                value = info.get(kind + "_tokens")
                if type(value) is int and 0 <= value < 10**12:
                    row["tokens"] = (row.get("tokens") or 0) + value
                    row["usd"] = (row.get("usd") or 0) + value * price / 1e6
                    usage.labels(node.name, kind).inc(value)
                    cost.labels(node.name).inc(value * price / 1e6)

    async def events(resp, node, pool, row):
        result = "cancelled"
        try:
            async for line in resp.aiter_lines():
                if line.startswith("data:"):
                    raw = line[5:].strip()
                    if raw == "[DONE]":
                        result = "done"
                        yield "data: [DONE]\n\n"
                        return
                    chunk = json.loads(raw)
                    if not isinstance(chunk, dict) or "error" in chunk:
                        raise ValueError()
                    record(node, chunk, row)
                yield line + "\n"
            raise ValueError()
        except (httpx.HTTPError, ValueError):
            result = "broken"
            pool.cool(node)
            yield 'data: {"error":{"message":"upstream interrupted"}}\n\n'
        finally:
            row["result"] = result
            streams.labels(node.name, result).inc()

    @app.post("/v1/chat/completions")
    async def chat(request: Request, key=Depends(auth)):
        try:
            body = await request.json()
            json.dumps(body, allow_nan=False, ensure_ascii=False).encode()
        except ValueError:
            raise Failure(400, "Invalid JSON")
        if not isinstance(body, dict) or not isinstance(body.get("model"), str):
            raise Failure(400, "Expected model")
        messages = body.get("messages")
        if (not isinstance(messages, list) or not messages
                or not all(isinstance(m, dict) and isinstance(m.get("role"), str) for m in messages)
                or type(body.get("stream", False)) is not bool
                or not isinstance(body.get("stream_options") or {}, dict)):
            raise Failure(400, "Invalid messages or stream options")
        pool = pools.get(body["model"])
        if not pool:
            raise Failure(404, "Unknown model")
        try:
            if not await limiter.allow(key):
                raise Failure(429, "Request limit reached")
        except RedisError:
            raise Failure(503, "Rate limiter unavailable")
        try:
            request.state.uid = await ledger.admit(key, body["model"], daily)
        except SQLAlchemyError:
            raise Failure(503, "Ledger unavailable")
        if not request.state.uid:
            raise Failure(429, "Daily quota reached")
        row = request.state.audit
        tried = set()
        client = app.state.client
        while len(tried) < 3 and (node := pool.pick(tried)):
            tried.add(node.name)
            row.update(node=node.name, attempts=len(tried))
            success = False
            resp = None
            handed_off = False
            try:
                req = client.build_request("POST", str(node.url), json={**body, "model": node.model},
                headers={"Authorization": "Bearer " + tokens[node.name]})
                req.headers.pop("cookie", None)
                with latency.labels(node.name).time():
                    resp = await client.send(req, stream=True)
                code = resp.status_code
                attempts.labels(node.name, str(code)).inc()
                if code in (408, 429) or code >= 500:
                    pool.cool(node)
                    continue
                if code != 200:
                    raise Failure(code if code in (400, 413, 422) else 502, "Upstream rejected request")
                headers = {"X-Relay-Node": node.name, "X-Relay-Attempts": str(len(tried))}
                if body.get("stream"):
                    if not resp.headers.get("content-type", "").startswith("text/event-stream"):
                        raise Failure(502, "Expected SSE")
                    async def cleanup():
                        if row["result"] in ("200", "aborted"):
                            row["result"] = "cancelled"
                        pool.release(node, row["result"] == "done")
                        await resp.aclose()

                    handed_off = True
                    return ManagedStream(events(resp, node, pool, row), cleanup, media_type="text/event-stream",
                        headers={**headers, "Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
                await resp.aread()
                data = resp.json()
                if not isinstance(data, dict) or not isinstance(data.get("choices"), list):
                    raise Failure(502, "Invalid upstream response")
                record(node, data, row)
                success = True
                return JSONResponse(data, headers=headers)
            except (httpx.ConnectError, httpx.ConnectTimeout):
                attempts.labels(node.name, "connect_error").inc()
                pool.cool(node)
            except (httpx.HTTPError, ValueError):
                raise Failure(502, "Upstream response failed")
            finally:
                if not handed_off:
                    pool.release(node, success)
                if resp is not None and not handed_off:
                    await resp.aclose()
        raise Failure(503, "No available deployment")

    return app


def build():
    path = os.getenv("RELAY_CONFIG")
    url = os.getenv("REDIS_URL")
    config = json.loads(Path(path).read_text(encoding="utf-8-sig")) if path else None
    if path and not isinstance(config, list):
        raise ValueError("RELAY_CONFIG must contain a list")
    return create(config,
                  rpm=int(os.getenv("RPM", "60")), redis=Redis.from_url(url, socket_timeout=3) if url else None,
                  daily=int(os.getenv("DAILY_LIMIT", "10000")),
                  db=os.getenv("DATABASE_URL", "sqlite+aiosqlite:///relay.db"),
                  adaptive=os.getenv("ROUTING") == "adaptive",
                  admin=os.getenv("ADMIN_KEY", "demo-admin" if not path else None))
