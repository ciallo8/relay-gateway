import hashlib
import time
from redis.exceptions import WatchError, RedisError


class Bucket:
    def __init__(self, rpm, redis=None):
        if rpm <= 0:
            raise ValueError("RPM must be positive")
        self.rpm, self.redis = rpm, redis
        self.local = {}

    def refill(self, previous, now):
        tokens, stamp = previous or (self.rpm, now)
        balance = min(self.rpm, tokens + max(0, now - stamp) * self.rpm / 60)
        ok = balance >= 1
        return ok, (balance - int(ok), max(stamp, now))

    async def allow(self, key):
        if self.redis is None:
            ok, self.local[key] = self.refill(self.local.get(key), time.monotonic())
            return ok
        slot = "relay:bucket:" + hashlib.sha256(key.encode()).hexdigest()
        for _ in range(20):
            async with self.redis.pipeline() as pipe:
                try:
                    await pipe.watch(slot)
                    raw = await pipe.get(slot)
                    sec, micro = await pipe.time()
                    prev = tuple(map(float, raw.split())) if raw else None
                    ok, (tokens, stamp) = self.refill(prev, sec + micro / 1e6)
                    if not ok:
                        return False
                    pipe.multi()
                    pipe.set(slot, f"{tokens} {stamp}", ex=120)
                    await pipe.execute()
                    return True
                except WatchError:
                    continue
        raise RedisError("bucket contention")
