from starlette.requests import ClientDisconnect
import asyncio
import json
import httpx
from gateway import create
from test_gateway import BODY, PATH


def test_disconnect_before_first_byte(monkeypatch):
    monkeypatch.delenv("GATEWAY_KEYS", raising=False)
    async def run():
        app = create(admin="monitor")
        async with app.router.lifespan_context(app):
            scope = dict(type="http", method="POST", path=PATH, query_string=b"",
                         asgi={"version":"3.0","spec_version":"2.4"},
                         headers=[(b"authorization", b"Bearer demo-key")])
            async def receive():
                return dict(type="http.request", body=json.dumps(dict(BODY,stream=True)).encode())
            async def send(message):
                raise OSError("client disconnected")
            try:
                await app(scope,receive,send)
            except ClientDisconnect:
                pass
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url="http://local") as c:
                s = (await c.get("/admin/stats", headers={"Authorization":"Bearer monitor"})).json()
                assert s["calls"][0]["result"] == "cancelled"
                assert all(n["busy"] == 0 for n in s["nodes"])
    asyncio.run(run())
