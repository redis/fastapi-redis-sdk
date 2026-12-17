"""Tests for what the cache middleware writes to Redis in each state.

- ``FORWARDING`` with no pending cache operation: nothing is written.
- ``FORWARDING`` after a storage refusal at the start: nothing is written, and
  the response is marked ``BYPASS``.
- ``FINISHED``: the entry holds the whole body, and the next request is a
  ``HIT``.

``TestClient`` is not used: it ignores message types other than start, body
and debug (such as trailers), and it only shows the final response.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator

import pytest
import redis as sync_redis
from fastapi import Depends, FastAPI, Response
from starlette.types import Message, Receive, Scope, Send

from redis_fastapi.cache import cache
from redis_fastapi.config import CACHE_STATUS_HEADER
from redis_fastapi.setup import FastAPIRedis
from tests.conftest import requires_redis

STATUS_HEADER = CACHE_STATUS_HEADER.lower().encode()

TRAILERS: Message = {
    "type": "http.response.trailers",
    "headers": [(b"x-checksum", b"deadbeef")],
    "more_trailers": False,
}


class _ScriptedResponse(Response):
    """Send a fixed start and a fixed list of messages after it."""

    def __init__(
        self,
        messages: list[Message],
        *,
        media_type: str = "application/json",
        trailers: bool = False,
    ) -> None:
        super().__init__(status_code=200, media_type=media_type)
        self._messages = messages
        self._trailers = trailers

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        start: Message = {
            "type": "http.response.start",
            "status": self.status_code,
            "headers": self.raw_headers,
        }
        if self._trailers:
            start["trailers"] = True
        await send(start)
        for message in self._messages:
            await send(dict(message))


def _body(data: bytes, *, more: bool = False) -> Message:
    return {"type": "http.response.body", "body": data, "more_body": more}


def _build_app() -> FastAPI:
    app = FastAPI()
    FastAPIRedis(app).lifespan().caching()
    cached = [Depends(cache(ttl=300))]

    @app.get("/plain")
    async def plain() -> Response:
        return _ScriptedResponse([_body(b'{"value": 1}')])

    @app.get("/chunked", dependencies=cached)
    async def chunked() -> Response:
        return _ScriptedResponse(
            [_body(b'{"value":', more=True), _body(b" 1", more=True), _body(b"}")]
        )

    @app.get("/push", dependencies=cached)
    async def push() -> Response:
        return _ScriptedResponse(
            [
                {"type": "http.response.push", "path": "/style.css", "headers": []},
                _body(b"<p>page</p>"),
            ],
            media_type="text/html",
        )

    @app.get("/trailers", dependencies=cached)
    async def trailers() -> Response:
        return _ScriptedResponse([_body(b'{"value": 1}'), TRAILERS], trailers=True)

    @app.get("/events", dependencies=cached)
    async def events() -> Response:
        return _ScriptedResponse(
            [_body(b"data: 1\n\n", more=True), _body(b"")],
            media_type="text/event-stream",
        )

    return app


async def _call(app: FastAPI, path: str) -> list[Message]:
    """Run one GET through the raw ASGI interface, recording every send()."""
    sent: list[Message] = []
    scope: Scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "2",
        "method": "GET",
        "scheme": "https",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"testserver")],
        "client": ("testclient", 50000),
        "server": ("testserver", 443),
        "extensions": {
            "http.response.push": {},
            "http.response.trailers": {},
        },
    }

    async def receive() -> Message:
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message: Message) -> None:
        sent.append(message)

    await app(scope, receive, send)
    return sent


def _headers(message: Message) -> dict[bytes, bytes]:
    return {name.lower(): value for name, value in message.get("headers", [])}


def _start(sent: list[Message]) -> Message:
    return next(m for m in sent if m["type"] == "http.response.start")


@pytest.fixture()
async def states_app(real_redis: sync_redis.Redis) -> AsyncIterator[FastAPI]:
    """App with lifespan-managed pools against a freshly flushed Redis."""
    real_redis.flushdb()
    app = _build_app()
    async with app.router.lifespan_context(app):
        yield app


@requires_redis
@pytest.mark.integration
class TestForwardingWithoutPendingOperation:
    async def test_nothing_is_written(
        self, states_app: FastAPI, real_redis: sync_redis.Redis
    ) -> None:
        sent = await _call(states_app, "/plain")

        assert STATUS_HEADER not in _headers(_start(sent))
        assert real_redis.keys("*") == []


@requires_redis
@pytest.mark.integration
class TestForwardingAfterStorageRefusalAtTheStart:
    async def test_trailers_reach_the_client_and_nothing_is_written(
        self, states_app: FastAPI, real_redis: sync_redis.Redis
    ) -> None:
        sent = await _call(states_app, "/trailers")

        assert [m["type"] for m in sent] == [
            "http.response.start",
            "http.response.body",
            "http.response.trailers",
        ]
        assert _start(sent)["trailers"] is True
        assert _headers(_start(sent))[STATUS_HEADER] == b"BYPASS"
        assert sent[2] == TRAILERS
        assert real_redis.keys("*") == []

    async def test_event_stream_is_not_written(
        self, states_app: FastAPI, real_redis: sync_redis.Redis
    ) -> None:
        sent = await _call(states_app, "/events")

        assert _headers(_start(sent))[STATUS_HEADER] == b"BYPASS"
        assert real_redis.keys("*") == []


@requires_redis
@pytest.mark.integration
class TestFinishedAfterBuffering:
    async def test_entry_holds_the_whole_body(
        self, states_app: FastAPI, real_redis: sync_redis.Redis
    ) -> None:
        sent = await _call(states_app, "/chunked")

        headers = _headers(_start(sent))
        assert headers[STATUS_HEADER] == b"MISS"
        [key] = real_redis.keys("*")
        entry = json.loads(real_redis.get(key))
        assert entry["body"] == '{"value": 1}'
        assert entry["etag"] == headers[b"etag"].decode()
        assert ["content-type", "application/json"] in entry["headers"]

        again = await _call(states_app, "/chunked")
        assert _headers(_start(again))[STATUS_HEADER] == b"HIT"

    async def test_push_does_not_stop_caching(
        self, states_app: FastAPI, real_redis: sync_redis.Redis
    ) -> None:
        """push is forwarded before the buffered start; the page is stored."""
        sent = await _call(states_app, "/push")

        assert [m["type"] for m in sent] == [
            "http.response.push",
            "http.response.start",
            "http.response.body",
        ]
        assert _headers(_start(sent))[STATUS_HEADER] == b"MISS"
        assert len(real_redis.keys("*")) == 1
