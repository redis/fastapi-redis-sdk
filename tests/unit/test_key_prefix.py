"""Every key starts with ``REDIS_PREFIX``, whether it is set or left at ``rf``.

Each test runs twice: with the default prefix and with a custom one.  The
cache tests also check that a write, a read and both kinds of eviction agree
on the key, and that an eviction leaves keys under another prefix alone.
"""

from __future__ import annotations

from collections.abc import Generator

import fakeredis.aioredis
import pytest
from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient

from redis_fastapi import AsyncRedisDep
from redis_fastapi.cache import cache, cache_evict, cache_put, default_key_builder
from redis_fastapi.cache_backend import CacheBackend
from redis_fastapi.config import get_settings
from redis_fastapi.deps import SessionStoreDep, _get_pool_state, get_async_redis
from redis_fastapi.ratelimit_backend import RateLimitBackend
from redis_fastapi.session_backend import RedisSessionStore
from redis_fastapi.sessions import add_redis_sessions
from redis_fastapi.setup import FastAPIRedis

pytestmark = pytest.mark.unit

# A key under another prefix, which no eviction here may touch.
_FOREIGN = "other:c:{items}:items:1"


@pytest.fixture(params=[None, "app"], ids=["default", "custom"])
def prefix(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Generator[str, None, None]:
    """The value of ``REDIS_PREFIX`` for the test, or ``rf`` when unset."""
    get_settings.cache_clear()
    if request.param is not None:
        monkeypatch.setenv("REDIS_PREFIX", request.param)
    monkeypatch.setenv("REDIS_SESSION_COOKIE_HTTPS_ONLY", "false")
    get_settings.cache_clear()
    yield request.param or "rf"
    get_settings.cache_clear()


def _cache_app(fake: fakeredis.aioredis.FakeRedis, keys: list[str]) -> FastAPI:
    """Routes that read, write through and evict the same entries."""

    def spy(request: Request, **kw: str) -> str:
        key = default_key_builder(request, **kw)
        keys.append(key)
        return key

    app = FastAPI()
    FastAPIRedis(app).caching()
    group = {"eviction_group": "items"}

    @app.get(
        "/items/{i}", dependencies=[Depends(cache(ttl=300, key_builder=spy, **group))]
    )
    async def read(i: int) -> dict:
        return {"v": "read"}

    @app.put("/items/{i}", dependencies=[Depends(cache_put(ttl=300, **group))])
    async def write(i: int) -> dict:
        return {"v": "put"}

    @app.delete(
        "/items/{i}",
        dependencies=[Depends(cache_evict(key_builder=default_key_builder, **group))],
    )
    async def delete(i: int) -> dict:
        return {}

    @app.post("/items/clear", dependencies=[Depends(cache_evict(**group))])
    async def clear() -> dict:
        return {}

    @app.post("/foreign")
    async def seed(redis: AsyncRedisDep) -> dict:
        await redis.set(_FOREIGN, "keep")
        return {}

    @app.get("/foreign")
    async def foreign(redis: AsyncRedisDep) -> dict:
        return {"exists": bool(await redis.exists(_FOREIGN))}

    async def _fake() -> fakeredis.aioredis.FakeRedis:
        return fake

    app.dependency_overrides[get_async_redis] = _fake
    return app


class TestTheCacheUsesRedisPrefix:
    def test_read_and_write_through_share_the_key(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        keys: list[str] = []
        with TestClient(_cache_app(fake_async_redis, keys)) as c:
            c.get("/items/1")
            c.put("/items/1")
            r = c.get("/items/1")
        assert keys[0] == f"{prefix}:c:{{items}}:items:1"
        assert r.headers["X-Redis-Cache"] == "HIT"
        assert r.json() == {"v": "put"}

    def test_eviction_by_key_removes_that_entry_only(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        with TestClient(_cache_app(fake_async_redis, [])) as c:
            c.post("/foreign")
            c.get("/items/1")
            c.get("/items/2")
            c.delete("/items/1")
            assert c.get("/items/1").headers["X-Redis-Cache"] == "MISS"
            assert c.get("/items/2").headers["X-Redis-Cache"] == "HIT"
            assert c.get("/foreign").json() == {"exists": True}

    def test_eviction_by_group_stays_under_the_prefix(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        with TestClient(_cache_app(fake_async_redis, [])) as c:
            c.post("/foreign")
            c.get("/items/1")
            c.get("/items/2")
            c.post("/items/clear")
            assert c.get("/items/1").headers["X-Redis-Cache"] == "MISS"
            assert c.get("/items/2").headers["X-Redis-Cache"] == "MISS"
            assert c.get("/foreign").json() == {"exists": True}

    async def test_the_backend_shares_the_keys_of_cache(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        await fake_async_redis.set(_FOREIGN, "keep")
        backend = CacheBackend(fake_async_redis)
        await backend.set("k", "v", eviction_group="items")
        assert await fake_async_redis.exists(f"{prefix}:c:{{items}}:k")

        assert await backend.delete_group("items") == 1
        assert await fake_async_redis.exists(_FOREIGN)


class TestTheOtherFeaturesUseRedisPrefix:
    def test_rate_limit_counters(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        key = RateLimitBackend(fake_async_redis)._build_key("1.2.3.4", scope="s")
        assert key == f"{prefix}:r:s:1.2.3.4"

    def test_a_session_store_built_directly(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        store = RedisSessionStore(fake_async_redis)
        assert store.session_key("abc") == f"{prefix}:s:abc"

    def test_the_session_store_of_each_request(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis, prefix: str
    ) -> None:
        app = FastAPI()
        add_redis_sessions(app)
        _get_pool_state(app).async_pool = fake_async_redis.connection_pool
        keys: list[str] = []

        @app.get("/probe")
        async def probe(store: SessionStoreDep) -> dict:
            keys.append(store.session_key("x"))
            return {}

        with TestClient(app) as client:
            client.get("/probe")
        assert keys == [f"{prefix}:s:x"]
