"""Tests for how the cache middleware handles ASGI response messages.

``SHAPES`` lists message sequences that real apps and servers send, such as a
body in chunks (uvicorn), trailers (Hypercorn) or ``pathsend`` (Granian). No
server runs; each row is the messages the server would see. Each row goes
through ``CacheResponseCaptureMiddleware`` in two modes:

- not cached (no pending cache operation): the middleware must pass every
  message through unchanged, as soon as it is sent;
- cached (a pending cache operation, as ``cache()`` sets on a miss): the output
  must pass ``assert_invariants``, and the response must be stored and marked
  as the row says.

The middleware wraps a small ASGI app that sends the row's messages.
``TestClient`` is not used: it ignores message types other than start, body and
debug (such as trailers), and it only shows the final response, not the order
or timing of the messages the middleware sent.

To cover a new message type, add a row to ``SHAPES``.

See https://github.com/redis/fastapi-redis-sdk/issues/105.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass

import fakeredis.aioredis
import pytest
from fastapi import Depends, FastAPI
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient
from starlette.types import Message, Receive, Scope, Send

from redis_fastapi.cache import (
    MAX_CACHEABLE_BODY_SIZE,
    OWNED_HEADERS,
    CachePending,
    CacheResponseCaptureMiddleware,
    cache,
)
from redis_fastapi.config import CACHE_STATUS_HEADER
from redis_fastapi.deps import get_async_redis
from redis_fastapi.sessions import Session
from redis_fastapi.setup import FastAPIRedis

START = "http.response.start"
BODY = "http.response.body"
STATUS_HEADER = CACHE_STATUS_HEADER.lower().encode()
KEY = "rf:c:shape"

# Message types allowed before the start. push is sent after the start in the
# ASGI spec, but the middleware forwards it before a buffered start.
BEFORE_START = {"http.response.debug", "http.response.early_hint", "http.response.push"}


def start(
    content_type: bytes = b"application/json",
    *,
    status: int = 200,
    trailers: bool | None = None,
) -> Message:
    message: Message = {
        "type": START,
        "status": status,
        "headers": [(b"content-type", content_type)],
    }
    if trailers is not None:
        message["trailers"] = trailers
    return message


def body(data: bytes, *, more: bool = False) -> Message:
    return {"type": BODY, "body": data, "more_body": more}


def zerocopysend(*, more: bool) -> Message:
    return {"type": "http.response.zerocopysend", "file": 7, "more_body": more}


DEBUG: Message = {"type": "http.response.debug", "info": {"template": "t"}}
EARLY_HINT: Message = {"type": "http.response.early_hint", "links": [b"</a.css>"]}
PUSH: Message = {"type": "http.response.push", "path": "/a.css", "headers": []}
PATHSEND: Message = {"type": "http.response.pathsend", "path": "/report.json"}
TRAILERS: Message = {"type": "http.response.trailers", "headers": [(b"x-sum", b"1")]}
UNKNOWN: Message = {"type": "http.response.something_new"}


@dataclass(frozen=True)
class Shape:
    """One message sequence and what happens to it when it is cached."""

    name: str
    messages: tuple[Message, ...]
    stored: bool
    # False when the start is refused: every message must be sent right away.
    buffered: bool = True
    # Mark the session as read just before the app sends this message.
    session_read_before: int | None = None

    @property
    def marker(self) -> bytes:
        return b"MISS" if self.stored else b"BYPASS"


SHAPES: list[Shape] = [
    # Stored.
    Shape("uvicorn-single-body", (start(), body(b"{}")), stored=True),
    Shape(
        "uvicorn-chunked",
        (start(), body(b"{", more=True), body(b"}", more=True), body(b"")),
        stored=True,
    ),
    Shape("template-response", (DEBUG, start(), body(b"{}")), stored=True),
    Shape("early-hint", (EARLY_HINT, start(), body(b"{}")), stored=True),
    Shape("push", (start(), PUSH, body(b"{}")), stored=True),
    Shape("trailers-after-final-body", (start(), body(b"{}"), TRAILERS), stored=True),
    # Refused at the start: sent right away.
    Shape(
        "hypercorn-trailers",
        (start(trailers=True), body(b"{}"), TRAILERS),
        stored=False,
        buffered=False,
    ),
    Shape(
        "server-sent-events",
        (start(b"text/event-stream"), body(b"data: 1\n\n", more=True), body(b"")),
        stored=False,
        buffered=False,
    ),
    Shape(
        "status-404",
        (start(status=404), body(b"{}")),
        stored=False,
        buffered=False,
    ),
    Shape(
        "session-read-before-start",
        (start(status=404), body(b"{}")),
        stored=False,
        buffered=False,
        session_read_before=0,
    ),
    # Refused at the final body.
    Shape(
        "over-the-size-limit",
        (
            start(b"text/plain"),
            body(b"a" * MAX_CACHEABLE_BODY_SIZE, more=True),
            body(b"b", more=True),
            body(b""),
        ),
        stored=False,
    ),
    Shape("body-not-utf8", (start(b"text/plain"), body(b"\xff")), stored=False),
    Shape(
        "session-read-during-body",
        (start(), body(b"{", more=True), body(b"}")),
        stored=False,
        session_read_before=2,
    ),
    # Flushed by a message the middleware doesn't store.
    Shape("granian-pathsend", (start(), PATHSEND), stored=False),
    Shape(
        "zerocopysend-parts",
        (start(), zerocopysend(more=True), zerocopysend(more=False)),
        stored=False,
    ),
    Shape(
        "trailers-after-buffered-chunk",
        (start(), body(b"{}", more=True), TRAILERS),
        stored=False,
    ),
    Shape(
        "unknown-message",
        (start(), body(b"{", more=True), UNKNOWN, body(b"}")),
        stored=False,
    ),
]


@dataclass
class Run:
    sent: list[Message]
    out: list[Message]
    # How many messages had reached the server after each app send().
    seen_after: list[int]


def _scope() -> Scope:
    return {
        "type": "http",
        "method": "GET",
        "scheme": "https",
        "path": "/shape",
        "query_string": b"",
        "headers": [(b"host", b"testserver")],
        "server": ("testserver", 443),
        "app": None,
        "session": Session(),
    }


async def _receive() -> Message:
    return {"type": "http.request", "body": b"", "more_body": False}


async def _run(
    messages: tuple[Message, ...],
    *,
    redis: fakeredis.aioredis.FakeRedis | None,
    session_read_before: int | None = None,
) -> Run:
    """Send *messages* through the middleware and record both sides.

    With *redis*, a cache operation is pending, as after a ``cache()`` miss.
    """
    sent = [copy.deepcopy(m) for m in messages]
    out: list[Message] = []
    seen_after: list[int] = []

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        if redis is not None:
            pending = CachePending(key=KEY, ttl=300, redis=redis)
            scope.setdefault("state", {})["redis_cache_pending"] = pending
        for i, message in enumerate(messages):
            if i == session_read_before:
                scope["session"].mark_accessed()
            await send(copy.deepcopy(message))
            seen_after.append(len(out))

    async def server_send(message: Message) -> None:
        out.append(message)

    await CacheResponseCaptureMiddleware(app)(_scope(), _receive, server_send)
    return Run(sent=sent, out=out, seen_after=seen_after)


def _headers(message: Message) -> dict[bytes, bytes]:
    return dict(message.get("headers", []))


def _the_start(messages: list[Message]) -> Message:
    return next(m for m in messages if m["type"] == START)


def _bodies(messages: list[Message]) -> list[Message]:
    return [m for m in messages if m["type"] == BODY]


def assert_invariants(run: Run) -> None:
    """Assert the rules every response must keep when it is cached."""
    types = [m["type"] for m in run.out]

    # Exactly one start; only debug, early_hint and push before it.
    assert types.count(START) == 1, types
    assert set(types[: types.index(START)]) <= BEFORE_START, types

    # Every body byte arrives once, in order, and the body ends as the app
    # ended it. Buffered chunks may be merged.
    sent_bodies, out_bodies = _bodies(run.sent), _bodies(run.out)
    assert b"".join(m["body"] for m in out_bodies) == b"".join(
        m["body"] for m in sent_bodies
    )
    if sent_bodies:
        last_out, last_sent = out_bodies[-1], sent_bodies[-1]
        assert last_out.get("more_body", False) == last_sent.get("more_body", False)
    else:
        assert out_bodies == []

    # The start keeps every key the app set. Only headers change: the headers
    # this cache owns may be replaced, every other one is kept.
    app_start, out_start = _the_start(run.sent), _the_start(run.out)
    assert {**out_start, "headers": None} == {**app_start, "headers": None}
    for name, value in app_start["headers"]:
        if name not in OWNED_HEADERS:
            assert (name, value) in out_start["headers"], name

    # Every other message arrives unchanged and in order.
    assert [m for m in run.out if m["type"] not in (START, BODY)] == [
        m for m in run.sent if m["type"] not in (START, BODY)
    ]


def _sent_right_away(run: Run) -> bool:
    return run.seen_after == list(range(1, len(run.sent) + 1))


@pytest.mark.unit
@pytest.mark.parametrize("shape", SHAPES, ids=lambda s: s.name)
class TestShapes:
    async def test_not_cached(self, shape: Shape) -> None:
        """Every message passes through unchanged, as soon as it is sent."""
        run = await _run(
            shape.messages, redis=None, session_read_before=shape.session_read_before
        )

        assert run.out == run.sent
        assert _sent_right_away(run)

    async def test_cached(
        self, shape: Shape, fake_async_redis: fakeredis.aioredis.FakeRedis
    ) -> None:
        run = await _run(
            shape.messages,
            redis=fake_async_redis,
            session_read_before=shape.session_read_before,
        )
        headers = _headers(_the_start(run.out))

        assert_invariants(run)
        assert bool(await fake_async_redis.exists(KEY)) is shape.stored
        assert headers[STATUS_HEADER] == shape.marker
        if shape.session_read_before is not None:
            assert headers[b"cache-control"] == b"private, no-store"
        if not shape.buffered:
            assert _sent_right_away(run)


@pytest.mark.unit
class TestStartIsCopied:
    @pytest.mark.parametrize("last", [body(b"{}"), PATHSEND], ids=["stored", "flushed"])
    async def test_unknown_start_key_survives(
        self, last: Message, fake_async_redis: fakeredis.aioredis.FakeRedis
    ) -> None:
        run = await _run(({**start(), "x-key": 1}, last), redis=fake_async_redis)

        assert _the_start(run.out)["x-key"] == 1

    async def test_app_start_is_not_changed(
        self, fake_async_redis: fakeredis.aioredis.FakeRedis
    ) -> None:
        app_start = start()

        async def app(scope: Scope, receive: Receive, send: Send) -> None:
            pending = CachePending(key=KEY, ttl=300, redis=fake_async_redis)
            scope.setdefault("state", {})["redis_cache_pending"] = pending
            await send(app_start)
            await send(body(b"{}"))

        async def server_send(message: Message) -> None:
            pass

        await CacheResponseCaptureMiddleware(app)(_scope(), _receive, server_send)

        assert app_start == start()


@pytest.mark.unit
async def test_second_start_follows_the_first(
    fake_async_redis: fakeredis.aioredis.FakeRedis,
) -> None:
    """An app bug: both starts reach the server, which rejects the second."""
    second = start(b"text/plain")

    run = await _run((start(), second, body(b"{}")), redis=fake_async_redis)

    assert run.out[1:] == [second, body(b"{}")]
    assert _headers(run.out[0])[b"content-type"] == b"application/json"
    assert await fake_async_redis.keys("*") == []


@pytest.mark.unit
def test_endpoint_error_while_buffering_gives_a_clean_500(
    fake_async_redis: fakeredis.aioredis.FakeRedis,
) -> None:
    """Nothing was sent yet, so Starlette's error middleware can answer."""
    app = FastAPI()
    FastAPIRedis(app).caching()

    async def rows():
        yield b"id\n"
        raise RuntimeError("database went away")

    @app.get("/report", dependencies=[Depends(cache(ttl=300))])
    async def report() -> StreamingResponse:
        return StreamingResponse(rows(), media_type="text/csv")

    async def _redis() -> fakeredis.aioredis.FakeRedis:
        return fake_async_redis

    app.dependency_overrides[get_async_redis] = _redis
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/report")

    assert response.status_code == 500
    assert STATUS_HEADER.decode() not in response.headers
