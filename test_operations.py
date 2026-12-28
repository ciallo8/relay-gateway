import asyncio
import os
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis
from demo import NODES, echo
from gateway import create
from policy import Bucket
from routing import Pool, Target
from test_gateway import PATH, BODY, AUTH

ADMIN = {"Authorization":"Bearer monitor"}


@pytest.fixture(autouse=True)
def clear(monkeypatch):
    monkeypatch.delenv("GATEWAY_KEYS", raising=False)


def test_roles():
    with TestClient(create(admin="monitor"), headers=AUTH) as c:
        assert "RELAY" in c.get("/admin").text
        for path in ["/metrics", "/admin/stats"]:
            assert c.get(path).status_code == 401
            assert c.get(path, headers=ADMIN).status_code == 200
        assert c.post(PATH, json=BODY, headers=ADMIN).status_code == 401


def test_restart_and_privacy(tmp_path):
    db = "sqlite+aiosqlite:///" + (tmp_path / "audit.db").as_posix()
    with TestClient(create(admin="monitor", daily=1, db=db), headers=AUTH) as c:
        payload = dict(BODY, messages=[dict(role="user", content="private-prompt")])
        uid = c.post(PATH, json=payload).headers["x-request-id"]
    with TestClient(create(admin="monitor", daily=1, db=db), headers=AUTH) as c:
        assert c.post(PATH, json=BODY).status_code == 429
        stats = c.get("/admin/stats", headers=ADMIN)
        assert "private-prompt" not in stats.text and "demo-key" not in stats.text
        row, = stats.json()["calls"]
        assert row["tokens"] == 8 and row["id"] == uid and row["usd"] == pytest.approx(.000011)


def test_admission():
    async def run():
        app = create(daily=5, admin="monitor")
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                    base_url="http://local", headers=AUTH) as c:
                responses = await asyncio.gather(*(c.post(PATH, json=BODY) for _ in range(25)))
                codes = [r.status_code for r in responses]
                assert codes.count(200) == 5 and codes.count(429) == 20
    asyncio.run(run())


def test_stream_and_failover():
    def upstream(req):
        if req.url.host == "east.invalid":
            return httpx.Response(503)
        return echo(req)
    with TestClient(create(admin="monitor", daily=1,
            transport=httpx.MockTransport(upstream)), headers=AUTH) as c:
        c.post(PATH, json=dict(BODY, stream=True, stream_options={"include_usage":True}))
        s = c.get("/admin/stats", headers=ADMIN).json()
        row, = s["calls"]
        assert (row["result"], row["attempts"], row["tokens"]) == ("done", 2, 8)
        assert [n["busy"] for n in s["nodes"]] == [0, 0]
        assert s["nodes"][0]["state"] == "open"


def test_single_probe():
    p = Pool([Target(**NODES[0])])
    n = p.pick(set())
    p.cool(n)
    p.release(n, False)
    assert p.pick(set()) is None
    p.until[n.name] = 0
    assert p.pick(set()) == n and p.pick(set()) is None
    p.release(n, False)
    assert p.state(n.name) == "open"
    p.until[n.name] = 0
    assert p.pick(set()) == n
    p.release(n, True)
    assert p.state(n.name) == "closed"


def test_adaptive():
    p = Pool([Target(**n) for n in NODES], adaptive=True)
    assert p.pick(set()).name == "east"
    for _ in range(8):
        n = p.pick(set())
        assert n.name == "west"
        p.release(n, True)


def test_refill():
    b = Bucket(10)
    assert not b.refill((0, 100), 105)[0]
    assert b.refill((0, 100), 106) == (True, (0, 106))
    assert b.refill((0, 100), 500) == (True, (9, 500))


@pytest.mark.skipif(not os.getenv("TEST_POSTGRES") or not os.getenv("TEST_REDIS"),
                    reason="requires dedicated PostgreSQL and Redis")
def test_services(monkeypatch):
    token = uuid.uuid4().hex
    monkeypatch.setenv("GATEWAY_KEYS", token)
    async def run():
        redis = Redis.from_url(os.environ["TEST_REDIS"])
        bucket = Bucket(1, redis)
        assert await bucket.allow(token + "x")
        assert not await Bucket(1, redis).allow(token + "x")
        app = create(db=os.environ["TEST_POSTGRES"], daily=3, admin="monitor")
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                    base_url="http://local", headers={"Authorization":"Bearer " + token}) as c:
                rs = await asyncio.gather(*(c.post(PATH, json=BODY) for _ in range(10)))
                assert sorted(r.status_code for r in rs) == [200]*3 + [429]*7
        await redis.aclose()
    asyncio.run(run())
