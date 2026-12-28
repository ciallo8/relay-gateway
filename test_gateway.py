import httpx
import pytest
from fakeredis import FakeAsyncRedis
from fastapi.testclient import TestClient
from gateway import create
from demo import echo, NODES

PATH = "/v1/chat/completions"
BODY = {"model": "chat", "messages": [{"role": "user", "content": "hi"}]}
AUTH = {"Authorization": "Bearer demo-key"}


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    monkeypatch.delenv("GATEWAY_KEYS", raising=False)


def test_access():
    with TestClient(create()) as c:
        assert c.get("/health").json()["demo"]
        for path in ["/metrics", "/v1/models"]:
            assert c.get(path).status_code == 401
        assert c.post(PATH, json=BODY).status_code == 401
        c.headers.update(AUTH)
        assert c.get("/v1/models").json()["data"][0]["id"] == "chat"
        assert c.post(PATH, json={}).status_code == 400
        assert c.post(PATH, json=dict(BODY, model="other")).status_code == 404


def test_weights():
    with TestClient(create(), headers=AUTH) as c:
        assert [c.post(PATH, json=BODY).headers["x-relay-node"] for _ in range(6)] == [
            "east", "west", "east"] * 2


@pytest.mark.parametrize("shared", [False, True])
def test_limit(shared, monkeypatch):
    monkeypatch.setenv("GATEWAY_KEYS", "demo-key,b")
    with TestClient(create(rpm=1, redis=FakeAsyncRedis() if shared else None), headers=AUTH) as c:
        assert c.post(PATH, json=BODY).status_code == 200
        assert c.post(PATH, json=BODY).status_code == 429
        assert c.post(PATH, json=BODY, headers={"Authorization": "Bearer b"}).status_code == 200


@pytest.mark.parametrize("status", [429, 503])
def test_switch(status):
    def backend(req):
        return httpx.Response(status) if req.url.host == "east.invalid" else echo(req)
    with TestClient(create(transport=httpx.MockTransport(backend)), headers=AUTH) as c:
        r = c.post(PATH, json=BODY)
        assert r.headers["x-relay-attempts"] == "2"
        assert r.headers["x-relay-node"] == "west"
        assert c.post(PATH, json=BODY).headers["x-relay-attempts"] == "1"


@pytest.mark.parametrize("status,expected,count", [(400, 400, 1), (503, 503, 2)])
def test_errors(status, expected, count):
    calls = []
    def backend(req):
        calls.append(req)
        return httpx.Response(status, text="secret")
    with TestClient(create(transport=httpx.MockTransport(backend)), headers=AUTH) as c:
        r = c.post(PATH, json=BODY)
        assert r.status_code == expected and len(calls) == count and "secret" not in r.text


def test_stream_metrics():
    with TestClient(create(admin="admin"), headers=AUTH) as c:
        r = c.post(PATH, json=dict(BODY, stream=True, stream_options={"include_usage": True}))
        assert "Demo: hi" in r.text and r.text.endswith("data: [DONE]\n\n")
        metrics = c.get("/metrics", headers={"Authorization":"Bearer admin"}).text
        assert 'relay_estimated_usd_total{node="east"} 1.1e-05' in metrics


def test_interrupted():
    calls = []
    def backend(req):
        calls.append(req)
        return httpx.Response(200, text='data: {"choices":[]}\n\n',
                              headers={"content-type": "text/event-stream"})
    with TestClient(create(transport=httpx.MockTransport(backend)), headers=AUTH) as c:
        r = c.post(PATH, json=dict(BODY, stream=True))
        assert "interrupted" in r.text and "[DONE]" not in r.text and len(calls) == 1


def test_live_mapping(monkeypatch):
    monkeypatch.setenv("GATEWAY_KEYS", "demo-key")
    monkeypatch.setenv("DEMO", "provider")
    def backend(req):
        assert req.headers["authorization"] == "Bearer provider"
        assert b'"echo"' in req.content
        return echo(req)
    with TestClient(create(NODES, httpx.MockTransport(backend)), headers=AUTH) as c:
        assert c.post(PATH, json=BODY).status_code == 200
