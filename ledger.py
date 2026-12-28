"""Persist admission before dispatch. Finalize once the ASGI response ends."""
import hashlib
import logging
import time
import uuid
from datetime import datetime, timezone

import anyio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.dialects import postgresql, sqlite

meta = sa.MetaData()
quota = sa.Table("quota", meta,
    sa.Column("tenant", sa.String(32), primary_key=True),
    sa.Column("day", sa.String(10), primary_key=True),
    sa.Column("used", sa.Integer, nullable=False))
calls = sa.Table("calls", meta,
    sa.Column("id", sa.String(32), primary_key=True),
    sa.Column("started", sa.Float, index=True),
    sa.Column("tenant", sa.String(32)),
    sa.Column("alias", sa.Text),
    sa.Column("node", sa.Text),
    sa.Column("attempts", sa.Integer),
    sa.Column("result", sa.Text),
    sa.Column("ms", sa.Float),
    sa.Column("tokens", sa.BigInteger),
    sa.Column("usd", sa.Float))


class Ledger:
    def __init__(self, url):
        self.engine = create_async_engine(url, pool_pre_ping=True)
        self.insert = (postgresql if self.engine.dialect.name == "postgresql" else sqlite).insert
        self.lock = anyio.Lock() if self.engine.dialect.name == "sqlite" else None

    async def start(self):
        async with self.engine.begin() as conn:
            await conn.run_sync(meta.create_all)

    async def execute(self, fn):
        async def transaction():
            async with self.engine.begin() as conn:
                return await fn(conn)
        if self.lock is None:
            return await transaction()
        async with self.lock:
            return await transaction()

    async def admit(self, key, alias, limit):
        tenant = hashlib.sha256(key.encode()).hexdigest()[:32]
        day = datetime.now(timezone.utc).date().isoformat()
        async def reserve(conn):
            statement = self.insert(quota).values(tenant=tenant, day=day, used=1)
            statement = statement.on_conflict_do_update(
                index_elements=["tenant", "day"], set_={"used": quota.c.used + 1},
                where=quota.c.used < limit).returning(quota.c.used)
            if (await conn.scalar(statement)) is None:
                return None
            uid = uuid.uuid4().hex
            await conn.execute(calls.insert().values(id=uid, started=time.time(),
                tenant=tenant, alias=alias, result="pending", attempts=0))
            return uid
        return await self.execute(reserve)

    async def finish(self, uid, row):
        await self.execute(lambda conn: conn.execute(
            calls.update().where(calls.c.id == uid).values(**row)))

    async def recent(self):
        async def read(conn):
            result = await conn.execute(sa.select(calls).order_by(calls.c.started.desc()).limit(100))
            return [dict(row) for row in result.mappings()]
        return await self.execute(read)


class Audit:
    def __init__(self, app, ledger):
        self.app, self.ledger = app, ledger

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] != "/v1/chat/completions":
            return await self.app(scope, receive, send)
        state = scope.setdefault("state", {})
        row = state["audit"] = dict(attempts=0, result="aborted")
        start = time.perf_counter()

        async def emit(msg):
            if msg["type"] == "http.response.start" and state.get("uid"):
                row["result"] = str(msg["status"])
                msg["headers"].append((b"x-request-id", state["uid"].encode()))
            await send(msg)
        try:
            await self.app(scope, receive, emit)
        finally:
            if state.get("uid"):
                row["ms"] = round((time.perf_counter() - start) * 1000, 2)
                with anyio.move_on_after(5, shield=True):
                    try:
                        await self.ledger.finish(state["uid"], row)
                    except sa.exc.SQLAlchemyError:
                        logging.error("Audit pending: %s", state["uid"])
