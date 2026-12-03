"""Integration tests for Redis Streams over SSE against a real Redis server.

Every test runs on Redis 7.4 and later: the feature has no capability probe.

Responses that end by themselves (an ``until`` entry, a deadline, the longest
connection time) are driven through ``TestClient``.  ``TestClient`` runs a
streaming response to its end before it returns, so a live response is served
on the test's own event loop instead and read as it arrives (``_Live``).  A
few tests use ``read()`` directly, where HTTP would only add noise.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import time
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import redis.asyncio as async_redis
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoPermissionError

from redis_fastapi import (
    FastAPIRedis,
    RedisStreams,
    SessionDep,
    SessionStoreDep,
    SSEEvent,
    StreamCapacityExceeded,
    StreamCredentialExpired,
    StreamCursorAhead,
    StreamEntry,
    StreamInvalidCursor,
    StreamNotFound,
    StreamsDep,
    StreamStoreError,
    StreamSubscription,
    StreamTick,
    StreamWrongType,
    session_expiry,
)
from redis_fastapi.config import get_settings
from tests.conftest import REDIS_URL, requires_query_engine, requires_redis
from tests.stream_support import (
    add,
    collect,
    drop_connection,
    parse_sse,
    patch_live_read,
)

pytestmark = [pytest.mark.integration, requires_redis]


# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


@pytest.fixture()
def name() -> str:
    """A feed name of the test's own."""
    return uuid.uuid4().hex[:12]


@pytest.fixture()
def key(name: str) -> str:
    """A stream key of the test's own, outside the SDK's prefix."""
    return f"it-streams:{name}"


@pytest.fixture()
async def streams(
    settings_env: Callable[..., None], real_async_redis: async_redis.Redis
) -> AsyncIterator[RedisStreams]:
    """A ``RedisStreams`` on a real async client, outside any app."""
    instance = RedisStreams(lambda: real_async_redis)
    yield instance
    await instance.aclose()


def _is_end(entry: StreamEntry) -> bool:
    return entry.fields.get("event") == "end"


def _app(**options: Any) -> FastAPI:
    """An app with one feed route.  *options* go to ``sse()``."""
    app = FastAPI()
    FastAPIRedis(app).lifespan().streams()

    @app.get("/feeds/{name}")
    async def feed(
        name: str,
        request: Request,
        streams: StreamsDep,
        expires_in: float | None = None,
    ) -> Any:
        deadline = (
            datetime.now(timezone.utc) + timedelta(seconds=expires_in)
            if expires_in is not None
            else None
        )
        return await streams.sse(
            streams.key("feed", name), request=request, deadline=deadline, **options
        )

    return app


def _feed_key(name: str) -> str:
    """The key the app's route reads for *name*."""
    return f"{get_settings().pattern_prefix('stream')}:feed:{name}"


def _seed(redis: Any, key: str, count: int, end: bool = True) -> list[str]:
    """Add *count* ``delta`` entries, then an ``end`` entry.  Returns the IDs."""
    ids = [
        redis.xadd(key, {"event": "delta", "data": json.dumps({"i": i})})
        for i in range(count)
    ]
    if end:
        ids.append(redis.xadd(key, {"event": "end", "data": "{}"}))
    return ids


def _read(
    client: TestClient, url: str, headers: dict[str, str] | None = None
) -> tuple[int, list[dict[str, str]]]:
    """Read a response to its end.  Returns the status and the frames.

    The ``retry:`` frame every SSE response begins with is left out.
    """
    response = client.get(url, headers=headers or {})
    frames = parse_sse(response.text) if response.status_code == 200 else []
    if response.status_code == 200:
        assert "retry" in frames[0]
    return response.status_code, frames[1:]


def _events(frames: list[dict[str, str]]) -> list[dict[str, str]]:
    """The frames a client dispatches: those with data."""
    return [frame for frame in frames if "data" in frame]


def _ids(frames: list[dict[str, str]]) -> list[str]:
    return [frame["id"] for frame in frames if "id" in frame]


_ASGI = {"type": "http", "asgi": {"spec_version": "2.4"}}


async def _wait_forever() -> Any:
    await asyncio.sleep(3600)


def _get(query: str = "", last_event_id: str | None = None) -> Request:
    headers = (
        [(b"last-event-id", last_event_id.encode())]
        if last_event_id is not None
        else []
    )
    return Request({"type": "http", "headers": headers, "query_string": query.encode()})


class _Live:
    """One SSE response served on the test's event loop, read as it arrives.

    Leaving the ``async with`` drops the connection, as a client would.
    """

    def __init__(self, response: Any) -> None:
        self.response = response
        self.status: int | None = None
        self.chunks: list[str] = []
        self._changed = asyncio.Event()
        self.task: asyncio.Future[Any] | None = None

    async def _send(self, message: Any) -> None:
        if message["type"] == "http.response.start":
            self.status = message["status"]
        elif message.get("body"):
            self.chunks.append(message["body"].decode())
        self._changed.set()

    async def __aenter__(self) -> _Live:
        self.task = asyncio.ensure_future(
            self.response(_ASGI, _wait_forever, self._send)
        )
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        assert self.task is not None
        await drop_connection(self.task)

    @property
    def frames(self) -> list[dict[str, str]]:
        """Every frame so far, without the ``retry:`` frame."""
        return [f for f in parse_sse("".join(self.chunks)) if "retry" not in f]

    async def until(
        self, ready: Callable[[list[dict[str, str]]], bool], timeout: float = 5
    ) -> list[dict[str, str]]:
        """Wait until *ready* accepts the frames so far, and return them."""
        deadline = time.monotonic() + timeout
        while not ready(self.frames):
            self._changed.clear()
            left = deadline - time.monotonic()
            assert left > 0, f"never ready; frames so far: {self.frames}"
            try:
                await asyncio.wait_for(self._changed.wait(), left)
            except asyncio.TimeoutError:
                pass
        return self.frames

    async def ended(self, timeout: float = 5) -> None:
        """Wait for the server to end the response."""
        assert self.task is not None
        await asyncio.wait_for(asyncio.shield(self.task), timeout)


async def _next(subscription: StreamSubscription, timeout: float = 5) -> Any:
    return await asyncio.wait_for(subscription.__anext__(), timeout)


# ---------------------------------------------------------------------------
# End to end over HTTP
# ---------------------------------------------------------------------------


class TestHttp:
    def test_replay_then_exact_resume(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 5)
        with TestClient(_app(until=_is_end)) as client:
            response = client.get(f"/feeds/{name}")
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            assert response.headers["cache-control"] == "no-store"
            retry = parse_sse(response.text)[0]["retry"]
            assert 1000 <= int(retry) <= 3000

            status, frames = _read(client, f"/feeds/{name}")
            assert status == 200
            assert [f["event"] for f in frames] == ["delta"] * 5 + ["end"]
            assert [json.loads(f["data"]) for f in frames[:5]] == [
                {"i": i} for i in range(5)
            ]
            assert _ids(frames) == ids  # the entry ID is the SSE id

            _, resumed = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[1]})
            assert _ids(resumed) == ids[2:]  # exactly the rest, no repeat

    def test_header_beats_query_and_query_works_alone(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 4)
        url = f"/feeds/{name}"
        with TestClient(_app(until=_is_end)) as client:
            # A newer header beats an older query: nothing replays twice.
            _, by_header = _read(
                client, f"{url}?after={ids[0]}", {"Last-Event-ID": ids[2]}
            )
            assert _ids(by_header) == ids[3:]
            # The query is used only without the header.
            _, by_query = _read(client, f"{url}?after={ids[2]}")
            assert _ids(by_query) == ids[3:]
            _, by_older_header = _read(
                client, f"{url}?after={ids[2]}", {"Last-Event-ID": ids[0]}
            )
            assert _ids(by_older_header) == ids[1:]

    def test_every_page_arrives_once_and_in_order(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        # The first page comes from the connect transaction and the rest from
        # the read loop: a full first page must not end the read or repeat.
        settings_env(stream_replay_page=2)
        ids = _seed(real_redis, _feed_key(name), 6)
        with TestClient(_app(until=_is_end)) as client:
            _, frames = _read(client, f"/feeds/{name}")
            assert _ids(frames) == ids
            _, resumed = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[1]})
            assert _ids(resumed) == ids[2:]

    def test_until_sends_the_event_then_204_on_reconnect(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 2)
        after_end = real_redis.xadd(_feed_key(name), {"event": "late", "data": "{}"})
        app = _app(until=_is_end)
        with TestClient(app) as client:
            _, frames = _read(client, f"/feeds/{name}")
            assert frames[-1]["event"] == "end" and frames[-1]["id"] == ids[-1]
            assert after_end not in _ids(frames)  # nothing after the last entry

            response = client.get(f"/feeds/{name}", headers={"Last-Event-ID": ids[-1]})
            assert response.status_code == 204 and response.content == b""
            assert app.state._redis_streams._readers == 0

    def test_a_missing_key_is_404(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        with TestClient(_app()) as client:
            response = client.get(f"/feeds/{name}")
            assert response.status_code == 404
            assert response.json()["code"] == "stream_not_found"
            assert set(response.json()) == {"detail", "code"}
            # Also with a cursor: the key decides, not the cursor.
            assert client.get(f"/feeds/{name}?after=1-0").status_code == 404

    def test_a_key_of_another_type_is_500(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        real_redis.set(_feed_key(name), "not-a-stream")
        with TestClient(_app()) as client:
            response = client.get(f"/feeds/{name}")
            assert response.status_code == 500
            assert response.json()["code"] == "stream_wrong_type"
            # "wait" is for a key that does not exist, not for a wrong one.
        with TestClient(_app(if_missing="wait", start="last")) as client:
            assert client.get(f"/feeds/{name}").status_code == 500

    def test_a_cursor_ahead_of_the_stream_is_409(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 1)
        ms, seq = ids[-1].split("-")
        with TestClient(_app(until=_is_end)) as client:
            far = f"{int(time.time() * 1000) + 10**9}-0"
            response = client.get(f"/feeds/{name}?after={far}")
            assert response.status_code == 409
            assert response.json()["code"] == "cursor_ahead"
            # One past the last entry is ahead too; the last entry is not.
            just_ahead = f"{ms}-{int(seq) + 1}"
            assert (
                client.get(
                    f"/feeds/{name}", headers={"Last-Event-ID": just_ahead}
                ).status_code
                == 409
            )
            assert client.get(f"/feeds/{name}?after={ids[-1]}").status_code == 204

    @pytest.mark.parametrize(
        ("query", "headers"),
        [
            ("after=$", {}),
            ("after=123", {}),
            ("after=%2B", {}),
            (f"after={2**64}-0", {}),
            ("after=1-0&after=2-0", {}),
            ("", {"Last-Event-ID": "junk"}),
            ("after=junk", {"Last-Event-ID": "1-0"}),  # the loser is checked too
        ],
    )
    def test_invalid_cursors_are_422(
        self,
        settings_env: Callable[..., None],
        real_redis: Any,
        name: str,
        query: str,
        headers: dict[str, str],
    ) -> None:
        settings_env()
        _seed(real_redis, _feed_key(name), 1)
        with TestClient(_app(until=_is_end)) as client:
            response = client.get(f"/feeds/{name}?{query}", headers=headers)
            assert response.status_code == 422
            assert response.json()["code"] == "invalid_cursor"

    def test_an_invalid_key_part_is_422(
        self, settings_env: Callable[..., None], real_redis: Any
    ) -> None:
        settings_env()
        with TestClient(_app()) as client:
            for bad in ("bad name", "a:b", "{tag}"):
                response = client.get(f"/feeds/{bad}")
                assert response.status_code == 422
                assert response.json()["code"] == "invalid_stream_name"

    def test_trimmed_history_continues_from_the_oldest_entry(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        key = _feed_key(name)
        ids = _seed(real_redis, key, 5)
        assert real_redis.xtrim(key, maxlen=3, approximate=False) == 3
        with TestClient(_app(until=_is_end)) as client:
            # A cursor older than the oldest entry: 200, not an error.
            status, frames = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[0]})
            assert status == 200 and _ids(frames) == ids[3:]
            # A cursor that was itself trimmed, and no cursor at all.
            _, frames = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[2]})
            assert _ids(frames) == ids[3:]
            _, frames = _read(client, f"/feeds/{name}")
            assert _ids(frames) == ids[3:]

    def test_a_deleted_entry_is_not_sent(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        key = _feed_key(name)
        ids = _seed(real_redis, key, 5)
        assert real_redis.xdel(key, ids[2]) == 1
        with TestClient(_app(until=_is_end)) as client:
            status, frames = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[0]})
            assert status == 200
            assert _ids(frames) == [ids[1], ids[3], ids[4], ids[5]]
            # The deleted entry as the cursor: the rest still follows it.
            _, frames = _read(client, f"/feeds/{name}", {"Last-Event-ID": ids[2]})
            assert _ids(frames) == ids[3:]

    def test_the_default_format(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        key = _feed_key(name)
        named = real_redis.xadd(key, {"event": "delta", "data": '{"text":"hi"}'})
        plain = real_redis.xadd(key, {"data": "just data"})
        other = real_redis.xadd(key, {"kind": "raw", "n": "1"})
        real_redis.xadd(key, {"event": "end", "data": ""})
        with TestClient(_app(until=_is_end)) as client:
            response = client.get(f"/feeds/{name}")
            # The exact frame the design promises for an event/data entry.
            assert f'id: {named}\nevent: delta\ndata: {{"text":"hi"}}\n\n' in (
                response.text
            )
            frames = parse_sse(response.text)[1:]
            assert frames[1] == {"id": plain, "data": "just data"}  # no event line
            assert frames[2]["id"] == other and "event" not in frames[2]
            assert json.loads(frames[2]["data"]) == {"kind": "raw", "n": "1"}
            assert frames[3]["event"] == "end" and frames[3]["data"] == ""

    def test_a_custom_format(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        key = _feed_key(name)
        ids = [
            real_redis.xadd(key, {"kind": "note", "text": f"n{i}"}) for i in range(2)
        ]
        ids.append(real_redis.xadd(key, {"event": "end"}))

        def shout(entry: StreamEntry) -> SSEEvent:
            # The id it sets is ignored: the SDK always sends the entry ID.
            return SSEEvent(
                entry.fields.get("text", "").upper(),
                entry.fields.get("kind", "end"),
                id="9-9",
            )

        with TestClient(_app(until=_is_end, format=shout)) as client:
            _, frames = _read(client, f"/feeds/{name}")
        assert frames == [
            {"id": ids[0], "event": "note", "data": "N0"},
            {"id": ids[1], "event": "note", "data": "N1"},
            {"id": ids[2], "event": "end", "data": ""},
        ]

    def test_a_skipped_last_entry_still_ends_the_stream(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 2)

        def no_end(entry: StreamEntry) -> SSEEvent | None:
            return None if _is_end(entry) else SSEEvent(entry.fields["data"])

        with TestClient(_app(until=_is_end, format=no_end)) as client:
            _, frames = _read(client, f"/feeds/{name}")
            assert _ids(frames) == ids and "data" not in frames[-1]
            again = client.get(f"/feeds/{name}", headers={"Last-Event-ID": ids[-1]})
            assert again.status_code == 204

    def test_an_entry_cannot_inject_a_frame(
        self,
        settings_env: Callable[..., None],
        real_redis: Any,
        name: str,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # Another producer wrote these: the reader cannot refuse them.
        settings_env()
        key = _feed_key(name)
        text = "line one\nid: 9-9\n\nevent: forged\r\ndata: more"
        multi = real_redis.xadd(key, {"event": "note", "data": text})
        bad = real_redis.xadd(key, {"event": "x\nid: 9-9\n\ndata: forged", "data": "d"})
        long = real_redis.xadd(key, {"event": "e" * 129, "data": "d"})
        end = real_redis.xadd(key, {"event": "end", "data": "{}"})
        with TestClient(_app(until=_is_end)) as client:
            response = client.get(f"/feeds/{name}")
        frames = parse_sse(response.text)[1:]
        # The data arrives whole, as one event, with CRLF read as one break.
        assert frames[0] == {
            "id": multi,
            "event": "note",
            "data": text.replace("\r\n", "\n"),
        }
        # An entry with an unsafe name is reduced to its ID: no event, and
        # the client's cursor still moves past it.
        assert frames[1:] == [
            {"id": bad},
            {"id": long},
            {"id": end, "event": "end", "data": "{}"},
        ]
        # Nothing an entry carried became a line of its own.
        lines = response.text.split("\n")
        for forged in ("id: 9-9", "event: forged", "data: forged", "data: more"):
            assert forged not in lines
        assert caplog.text.count("event name would break its frame") == 2

    def test_a_deadline_already_passed_is_401(
        self,
        settings_env: Callable[..., None],
        real_redis: Any,
        name: str,
        sent: dict[str, int],
    ) -> None:
        settings_env()
        _seed(real_redis, _feed_key(name), 1)
        with TestClient(_app()) as client:
            sent.clear()
            response = client.get(f"/feeds/{name}?expires_in=-1")
            assert response.status_code == 401
            assert response.json()["code"] == "credential_expired"
            assert sent == {}  # answered before Redis

    def test_a_deadline_ends_the_response_with_no_event(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        # The default 15 s heartbeat: the deadline cuts the blocking read
        # short, so the response closes on time and not at the next heartbeat.
        settings_env()
        ids = _seed(real_redis, _feed_key(name), 2, end=False)
        app = _app()
        with TestClient(app) as client:
            started = time.monotonic()
            status, frames = _read(client, f"/feeds/{name}?expires_in=0.5")
            assert 0.4 <= time.monotonic() - started < 3
            assert status == 200
            # Nothing but the entries: no closing event, and no ping.
            assert frames == _events(frames) and _ids(frames) == ids
            assert app.state._redis_streams._readers == 0

    def test_the_longest_connection_time_ends_the_response_with_no_event(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env(stream_max_connection_duration=1)
        ids = _seed(real_redis, _feed_key(name), 2, end=False)
        app = _app()
        with TestClient(app) as client:
            started = time.monotonic()
            status, frames = _read(client, f"/feeds/{name}")
            assert 0.9 <= time.monotonic() - started < 4
            assert status == 200 and _ids(frames) == ids and len(frames) == 2
            assert app.state._redis_streams._readers == 0

    def test_at_the_reader_cap_503_costs_redis_nothing(
        self,
        settings_env: Callable[..., None],
        real_redis: Any,
        name: str,
        sent: dict[str, int],
    ) -> None:
        settings_env(stream_max_readers=2)
        _seed(real_redis, _feed_key(name), 1)
        app = _app(until=_is_end)
        with TestClient(app) as client:
            assert client.get(f"/feeds/{name}").status_code == 200
            app.state._redis_streams._readers = 2  # two live readers
            sent.clear()
            response = client.get(f"/feeds/{name}")
            assert response.status_code == 503
            assert response.headers["retry-after"] == "5"
            assert response.json()["code"] == "stream_capacity_exceeded"
            assert sent == {}  # not one command
            # The count itself works: a reader under the cap does reach Redis.
            app.state._redis_streams._readers = 0
            assert client.get(f"/feeds/{name}").status_code == 200
            assert sent["type"] == 1 and sent["exec"] == 1
            assert app.state._redis_streams._readers == 0

    def test_refused_requests_hold_no_slot(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env(stream_max_readers=1)
        ids = _seed(real_redis, _feed_key(name), 1)
        real_redis.set(_feed_key(f"{name}x"), "not-a-stream")
        app = _app(until=_is_end)
        with TestClient(app) as client:
            for _ in range(2):  # each would take the only slot for good
                assert client.get(f"/feeds/{name}-none").status_code == 404
                assert client.get(f"/feeds/{name}x").status_code == 500
                assert client.get(
                    f"/feeds/{name}?after=9999999999999-0"
                ).status_code == (409)
                assert client.get(f"/feeds/{name}?after=junk").status_code == 422
                assert client.get(f"/feeds/{name}?expires_in=-1").status_code == 401
                assert client.get(f"/feeds/{name}?after={ids[-1]}").status_code == 204
                assert client.get(f"/feeds/{name}").status_code == 200
            assert app.state._redis_streams._readers == 0

    def test_a_restarted_lifespan_serves_again(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        settings_env()
        _seed(real_redis, _feed_key(name), 1)
        app = _app(until=_is_end)
        for _ in range(2):
            with TestClient(app) as client:
                assert client.get(f"/feeds/{name}").status_code == 200
            assert app.state._redis_streams._closing is True

    @requires_query_engine  # revoke_all() finds the sessions with a search
    def test_a_revoked_session_fails_on_the_reconnect(
        self, settings_env: Callable[..., None], real_redis: Any, name: str
    ) -> None:
        # Access is checked when a connection opens; a session revoked while
        # it is open is caught when the client reconnects, which happens at
        # least every stream_max_connection_duration.
        settings_env(stream_max_connection_duration=1, session_cookie_https_only=False)
        app = FastAPI()
        FastAPIRedis(app).lifespan().sessions().streams()

        def subject_of(session: SessionDep) -> str:
            subject = session.get("user_id")
            if not subject:
                raise HTTPException(status_code=401)
            return str(subject)

        @app.post("/sign-in")
        async def sign_in(session: SessionDep) -> Any:
            session["user_id"] = "alex"
            return {}

        @app.get("/notifications")
        async def notifications(
            request: Request, streams: StreamsDep, subject: str = Depends(subject_of)
        ) -> Any:
            return await streams.sse(
                streams.key("notify", name, subject),
                request=request,
                start="last",
                if_missing="wait",
                deadline=session_expiry(request),
            )

        @app.delete("/sessions")
        async def revoke(store: SessionStoreDep) -> Any:
            return {"revoked": await store.revoke_all("alex")}

        with TestClient(app) as client:
            assert client.get("/notifications").status_code == 401
            client.post("/sign-in")
            status, frames = _read(client, "/notifications")
            assert status == 200 and _events(frames) == []  # closed at the cap
            assert client.delete("/sessions").json()["revoked"] >= 1
            assert client.get("/notifications").status_code == 401


# ---------------------------------------------------------------------------
# Live responses, read as they arrive
# ---------------------------------------------------------------------------


class TestLive:
    async def test_replay_then_live_in_one_response(
        self,
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        sent: dict[str, int],
    ) -> None:
        old = [await add(real_async_redis, key, {"data": f"old{i}"}) for i in range(3)]
        sent.clear()
        async with _Live(await streams.sse(key, request=_get())) as live:
            frames = await live.until(lambda f: len(f) >= 3)
            assert live.status == 200
            assert _ids(frames) == old
            # The replay page the connect transaction read is one send.
            assert live.chunks[0].startswith("retry: ")
            assert live.chunks[1].count("data: ") == 3

            new = [
                await add(real_async_redis, key, {"data": f"new{i}"}) for i in range(2)
            ]
            frames = await live.until(lambda f: len(f) >= 5)
            assert _ids(frames) == old + new
            assert [f["data"] for f in frames[3:]] == ["new0", "new1"]
            assert streams._readers == 1
        assert streams._readers == 0  # the client dropped: the slot is free
        # One transaction for the checks and the first page, then XREAD only:
        # no second lookup between the replay and the live tail.
        reads = sent.pop("xread")
        assert 1 <= reads <= 4
        assert sent == {
            "multi": 1,
            "type": 1,
            "xinfo|stream": 1,
            "xrange": 2,
            "exec": 1,
            "xadd": 2,
        }

    async def test_the_longest_connection_time_ends_an_idle_response_by_itself(
        self,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        sent: dict[str, int],
    ) -> None:
        # The HTTP test of the limit, in TestHttp, checks the response.  This
        # one checks how it ends on a quiet stream with the default 15 s
        # heartbeat: the blocking read gets the limit as its deadline and
        # returns by itself, so no command is cancelled.
        settings_env(stream_max_connection_duration=1)
        assert get_settings().stream_heartbeat_interval == 15
        old = await add(real_async_redis, key, {"data": "old"})
        connection = await real_async_redis.client_id()
        sent.clear()

        started = time.monotonic()
        async with _Live(await streams.sse(key, request=_get())) as live:
            await live.ended(timeout=5)
            elapsed = time.monotonic() - started
            assert live.task is not None
            assert not live.task.cancelled() and live.task.exception() is None

        assert 0.9 <= elapsed < 5
        assert live.status == 200
        assert _events(live.frames) == [{"id": old, "data": "old"}]  # no closing event
        assert streams._readers == 0
        # One read waited out the limit; it did not loop.
        assert 1 <= sent.pop("xread") <= 2
        assert sent == {
            "multi": 1,
            "type": 1,
            "xinfo|stream": 1,
            "xrange": 2,
            "exec": 1,
        }
        # redis-py drops a connection whose command was cancelled.  The next
        # command runs at once, on the connection the read used.
        sent.clear()
        started = time.monotonic()
        assert await real_async_redis.client_id() == connection
        assert await real_async_redis.xlen(key) == 1
        assert time.monotonic() - started < 1
        assert sent == {"xlen": 1}

    async def test_start_last_sends_only_what_comes_after(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        old = [await add(real_async_redis, key, {"data": f"old{i}"}) for i in range(3)]
        async with _Live(await streams.sse(key, request=_get(), start="last")) as live:
            frames = await live.until(lambda f: len(f) >= 1)
            assert frames == [{"id": old[-1]}]  # the resolved cursor, no event
            new = await add(real_async_redis, key, {"data": "new"})
            frames = await live.until(lambda f: len(f) >= 2)
            assert frames[1] == {"id": new, "data": "new"}

    async def test_start_last_a_client_that_drops_early_misses_nothing(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        await add(real_async_redis, key, {"data": "old"})
        async with _Live(await streams.sse(key, request=_get(), start="last")) as live:
            (frame,) = await live.until(lambda f: len(f) >= 1)
            assert "data" not in frame
            resolved = frame["id"]
        # The client dropped before its first event.  Entries arrive now.
        between = [
            await add(real_async_redis, key, {"data": f"b{i}"}) for i in range(2)
        ]
        # It reconnects with the only ID it has, and gets what it missed.
        request = _get(last_event_id=resolved)
        async with _Live(await streams.sse(key, request=request, start="last")) as live:
            frames = await live.until(lambda f: len(f) >= 2)
            assert _ids(frames) == between
        # Without that ID, "last" would resolve again, past those entries.
        async with _Live(await streams.sse(key, request=_get(), start="last")) as live:
            assert await live.until(lambda f: len(f) >= 1) == [{"id": between[-1]}]

    async def test_skipped_entries_move_the_cursor_and_are_not_replayed(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        kept = await add(real_async_redis, key, {"event": "delta", "data": "a"})
        await add(real_async_redis, key, {"event": "internal", "data": "x"})
        hidden = await add(real_async_redis, key, {"event": "internal", "data": "y"})
        formatted: list[str] = []

        def public(entry: StreamEntry) -> SSEEvent | None:
            formatted.append(entry.id)
            if entry.fields["event"] == "internal":
                return None
            return SSEEvent(entry.fields["data"], entry.fields["event"])

        response = await streams.sse(key, request=_get(), format=public)
        async with _Live(response) as live:
            frames = await live.until(lambda f: len(f) >= 2)
            # The event, then one id-only frame for the skipped entries.
            assert frames == [
                {"id": kept, "event": "delta", "data": "a"},
                {"id": hidden},
            ]
            assert len(formatted) == 3

            # Skipped live entries move the cursor too, one frame per read.
            live_hidden = await add(
                real_async_redis, key, {"event": "internal", "data": "z"}
            )
            frames = await live.until(lambda f: len(f) >= 3)
            assert frames[2] == {"id": live_hidden}

        # The client's cursor is the last entry read, so a reconnect reads
        # none of the skipped entries again.
        formatted.clear()
        later = await add(real_async_redis, key, {"event": "delta", "data": "b"})
        request = _get(last_event_id=live_hidden)
        response = await streams.sse(key, request=request, format=public)
        async with _Live(response) as live:
            frames = await live.until(lambda f: len(f) >= 1)
            assert frames == [{"id": later, "event": "delta", "data": "b"}]
        assert formatted == [later]

    async def test_a_cursor_beats_start_last(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        ids = [await add(real_async_redis, key, {"data": str(i)}) for i in range(3)]
        request = _get(query=f"after={ids[0]}")
        async with _Live(await streams.sse(key, request=request, start="last")) as live:
            frames = await live.until(lambda f: len(f) >= 2)
            assert _ids(frames) == ids[1:]  # and no id-only frame first

    async def test_if_missing_wait_follows_a_key_that_appears_later(
        self, streams: RedisStreams, real_async_redis: Any, key: str
    ) -> None:
        with pytest.raises(StreamNotFound):
            await streams.sse(key, request=_get())
        response = await streams.sse(key, request=_get(), if_missing="wait")
        async with _Live(response) as live:
            await live.until(lambda f: live.status == 200)
            assert live.frames == []
            assert await real_async_redis.exists(key) == 0  # a reader never writes
            first = await add(real_async_redis, key, {"data": "first"})
            frames = await live.until(lambda f: len(f) >= 1)
            assert frames == [{"id": first, "data": "first"}]

    async def test_wait_with_start_last_on_a_missing_key(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        response = await streams.sse(
            key, request=_get(), if_missing="wait", start="last"
        )
        async with _Live(response) as live:
            assert await live.until(lambda f: len(f) >= 1) == [{"id": "0-0"}]
        first = await add(real_async_redis, key, {"data": "first"})
        request = _get(last_event_id="0-0")
        response = await streams.sse(
            key, request=request, if_missing="wait", start="last"
        )
        async with _Live(response) as live:
            frames = await live.until(lambda f: len(f) >= 1)
            assert frames == [{"id": first, "data": "first"}]

    async def test_wait_keeps_the_cursor_of_a_missing_key(
        self, streams: RedisStreams, key: str
    ) -> None:
        # The key expired or is not there yet: no 409, whatever the cursor.
        far = f"{int(time.time() * 1000) + 10**9}-0"
        async with await streams.read(key, after=far, if_missing="wait") as waiting:
            assert waiting.cursor == far and waiting.ended_by is None

    async def test_a_quiet_stream_gets_pings(
        self,
        real_async_redis: Any,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        key: str,
    ) -> None:
        settings_env(stream_heartbeat_interval=1)
        first = await add(real_async_redis, key, {"data": "a"})
        async with _Live(await streams.sse(key, request=_get())) as live:
            started = time.monotonic()
            frames = await live.until(lambda f: len(f) >= 2)
            assert frames == [{"id": first, "data": "a"}, {"comment": ": ping"}]
            assert 0.8 <= time.monotonic() - started < 3
            assert live.chunks[-1] == ": ping\n\n"

    async def test_a_slow_consumer_is_closed_and_resumes_from_its_last_entry(
        self,
        real_async_redis: Any,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        key: str,
    ) -> None:
        # Closed by the send timeout, a client reconnects with the last ID it
        # received and gets exactly what came after it.
        settings_env(stream_send_timeout=1)
        for i in range(3):
            await add(real_async_redis, key, {"data": str(i)})
        received: list[bytes] = []
        got_page = asyncio.Event()

        async def stalled(message: Any) -> None:
            if message["type"] == "http.response.body" and message.get("body"):
                received.append(message["body"])
                if len(received) == 2:  # the retry line, then the replay page
                    got_page.set()
                if len(received) == 3:
                    await asyncio.sleep(3600)  # the client stopped reading

        response = await streams.sse(key, request=_get())
        serving = asyncio.ensure_future(response(_ASGI, _wait_forever, stalled))
        await asyncio.wait_for(got_page.wait(), 5)
        missed = await add(real_async_redis, key, {"data": "3"})  # the send that stalls
        started = time.monotonic()
        await asyncio.wait_for(serving, 5)  # closed by the send timeout
        assert 0.8 <= time.monotonic() - started < 4
        assert streams._readers == 0

        last_seen = _ids(parse_sse(received[1].decode()))[-1]
        entries = await collect(streams, key, 1, after=last_seen)
        assert [(e.id, e.fields["data"]) for e in entries] == [(missed, "3")]

    async def test_shutdown_ends_a_live_response_at_its_next_read(
        self,
        real_async_redis: Any,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        key: str,
    ) -> None:
        settings_env(stream_heartbeat_interval=1)
        first = await add(real_async_redis, key, {"data": "a"})
        async with _Live(await streams.sse(key, request=_get())) as live:
            await live.until(lambda f: len(f) >= 1)
            await streams.aclose()
            started = time.monotonic()
            await live.ended()  # at most one blocking read later
            assert time.monotonic() - started < 3
            assert _ids(live.frames) == [first]
            assert _events(live.frames)[-1]["data"] == "a"  # no closing event
        assert streams._readers == 0
        with pytest.raises(StreamCapacityExceeded):
            await streams.sse(key, request=_get())

    async def test_a_reader_cap_refuses_then_frees(
        self,
        real_async_redis: Any,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        key: str,
    ) -> None:
        settings_env(stream_max_readers=1)
        await add(real_async_redis, key, {"data": "a"})
        async with _Live(await streams.sse(key, request=_get())) as live:
            await live.until(lambda f: len(f) >= 1)
            with pytest.raises(StreamCapacityExceeded):
                await streams.sse(key, request=_get())
            with pytest.raises(StreamCapacityExceeded):
                await streams.read(key)
        # The first client dropped: the slot is free again.
        async with _Live(await streams.sse(key, request=_get())) as live:
            await live.until(lambda f: len(f) >= 1)
            assert live.status == 200

    async def test_redis_down_past_the_retry_window_closes_with_no_event(
        self,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The outage is simulated: the client's xread raises ConnectionError.
        # No connection to Redis is dropped.
        settings_env(stream_read_retry_window=0)
        first = await add(real_async_redis, key, {"data": "a"})
        response = await streams.sse(key, request=_get())

        async def down(*args: Any, **kwargs: Any) -> Any:
            raise RedisConnectionError("Redis is down")

        patch_live_read(monkeypatch, real_async_redis, down)
        async with _Live(response) as live:
            await live.ended()  # no error reaches the server
            assert live.frames == [{"id": first, "data": "a"}]
        assert streams._readers == 0


# ---------------------------------------------------------------------------
# read(): the transport-neutral iterator
# ---------------------------------------------------------------------------


class TestRead:
    async def test_replay_then_live_in_one_iterator(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        old = [await add(real_async_redis, key, {"n": str(i)}) for i in range(2)]
        async with await streams.read(key) as entries:
            assert entries.cursor == "0-0"
            assert [(await _next(entries)).id for _ in old] == old
            waiting = asyncio.ensure_future(_next(entries))
            await asyncio.sleep(0.05)
            assert not waiting.done()  # caught up: it waits for the next entry
            live = await add(real_async_redis, key, {"n": "2"})
            entry = await waiting
            assert entry == StreamEntry(live, {"n": "2"})
            assert entries.cursor == live and entries.ended_by is None
        assert entries.ended_by == "closed" and streams._readers == 0

    async def test_resume_after_a_cursor(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        ids = [await add(real_async_redis, key, {"n": str(i)}) for i in range(4)]
        entries = await collect(streams, key, 2, after=ids[1])
        assert [e.id for e in entries] == ids[2:]
        # The last entry as the cursor is not ahead: it waits for the next.
        async with await streams.read(key, after=ids[-1]) as waiting:
            assert waiting.cursor == ids[-1]
            with pytest.raises(asyncio.TimeoutError):
                await _next(waiting, timeout=0.1)

    async def test_start_last_begins_at_the_last_generated_id(
        self,
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        sent: dict[str, int],
    ) -> None:
        ids = [await add(real_async_redis, key, {"n": str(i)}) for i in range(3)]
        # The last entry is gone, but its ID is still the stream's last.
        await real_async_redis.xdel(key, ids[-1])
        sent.clear()
        async with await streams.read(key, start="last") as entries:
            # The cursor is known before the first read: no "$".
            assert entries.cursor == ids[-1]
            assert sent == {"multi": 1, "type": 1, "xinfo|stream": 1, "exec": 1}
            new = await add(real_async_redis, key, {"n": "new"})
            assert (await _next(entries)).id == new

    async def test_the_checks_run_before_the_first_entry(
        self, streams: RedisStreams, real_async_redis: Any, key: str
    ) -> None:
        with pytest.raises(StreamNotFound):
            await streams.read(key)
        with pytest.raises(StreamInvalidCursor):
            await streams.read(key, after="$")
        with pytest.raises(StreamCredentialExpired):
            await streams.read(
                key, deadline=datetime.now(timezone.utc) - timedelta(seconds=1)
            )
        last = await add(real_async_redis, key, {"n": "0"})
        ms, seq = last.split("-")
        with pytest.raises(StreamCursorAhead):
            await streams.read(key, after=f"{ms}-{int(seq) + 1}")
        await real_async_redis.set(f"{key}:text", "not-a-stream")
        with pytest.raises(StreamWrongType):
            await streams.read(f"{key}:text")
        with pytest.raises(StreamWrongType):
            await streams.read(f"{key}:text", if_missing="wait", start="last")
        assert streams._readers == 0  # no refused read holds a slot

    async def test_until_yields_the_entry_then_ends(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        ids = [await add(real_async_redis, key, {"event": "delta", "data": "x"})]
        ids.append(await add(real_async_redis, key, {"event": "end", "data": "x"}))
        await add(real_async_redis, key, {"event": "late", "data": "x"})
        subscription = await streams.read(key, until=_is_end)
        seen = [entry.id async for entry in subscription]  # type: ignore[union-attr]
        assert seen == ids
        assert subscription.ended_by == "until" and subscription.cursor == ids[-1]
        assert streams._readers == 0

        # A reconnect whose cursor is that entry is over before it begins.
        again = await streams.read(key, after=ids[-1], until=_is_end)
        assert again.ended_by == "until" and streams._readers == 0
        assert [entry async for entry in again] == []
        # Without until, the same cursor just reads on.
        (late,) = await collect(streams, key, 1, after=ids[-1])
        assert late.fields["event"] == "late"

    async def test_until_matches_a_live_entry(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        await add(real_async_redis, key, {"event": "delta", "data": "x"})
        subscription = await streams.read(key, until=_is_end)
        await _next(subscription)
        waiting = asyncio.ensure_future(_next(subscription))
        end = await add(real_async_redis, key, {"event": "end", "data": "x"})
        assert (await waiting).id == end
        with pytest.raises(StopAsyncIteration):
            await _next(subscription)
        assert subscription.ended_by == "until" and streams._readers == 0

    async def test_skip_hides_entries_and_moves_the_cursor(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        ids = [
            await add(real_async_redis, key, {"event": event, "data": "x"})
            for event in ("delta", "internal", "internal")
        ]

        def internal(entry: StreamEntry) -> bool:
            return entry.fields["event"] == "internal"

        async with await streams.read(key, skip=internal) as entries:
            assert (await _next(entries)).id == ids[0]
            with pytest.raises(asyncio.TimeoutError):
                await _next(entries, timeout=0.2)
            assert entries.cursor == ids[-1]  # the last entry read

    async def test_a_deadline_ends_the_iteration_between_heartbeats(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        # The default 15 s heartbeat: the deadline bounds the blocking read.
        await add(real_async_redis, key, {"n": "0"})
        deadline = datetime.now(timezone.utc) + timedelta(seconds=0.4)
        started = time.monotonic()
        subscription = await streams.read(key, deadline=deadline, ticks=True)
        items = [item async for item in subscription]
        assert 0.3 <= time.monotonic() - started < 3
        # The read the deadline cut short yields no tick.
        assert [type(item) for item in items] == [StreamEntry]
        assert subscription.ended_by == "deadline" and streams._readers == 0

    async def test_fields_of_any_supported_type_come_back_as_text(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        entry_id = await add(
            real_async_redis,
            key,
            {"text": "ä", "raw": b"\xc3\xa4", "count": 3, "ratio": 0.5},
        )
        (entry,) = await collect(streams, key, 1)
        assert entry == StreamEntry(
            entry_id, {"text": "ä", "raw": "ä", "count": "3", "ratio": "0.5"}
        )

    async def test_leaving_early_closes_for_good(
        self, real_async_redis: Any, streams: RedisStreams, key: str
    ) -> None:
        for i in range(3):
            await add(real_async_redis, key, {"n": str(i)})
        subscription = await streams.read(key)
        async with subscription:
            async for entry in subscription:
                assert isinstance(entry, StreamEntry) and entry.fields == {"n": "0"}
                break
        assert [entry async for entry in subscription] == []
        assert streams._readers == 0


class TestTicks:
    @pytest.fixture()
    async def quiet(
        self,
        real_async_redis: Any,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        key: str,
    ) -> AsyncIterator[StreamSubscription]:
        """A subscription on a quiet stream, with a one-second heartbeat."""
        settings_env(stream_heartbeat_interval=1)
        await add(real_async_redis, key, {"n": "0"})
        subscription = await streams.read(key, start="last", ticks=True)
        yield subscription
        await subscription.aclose()

    async def test_one_tick_per_empty_read_growing_until_an_entry(
        self,
        quiet: StreamSubscription,
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # Counted here and not on the server: over two seconds, any other
        # user of the server would change its command statistics.
        original = real_async_redis.xread
        reads = 0

        async def counted(*args: Any, **kwargs: Any) -> Any:
            nonlocal reads
            reads += 1
            return await original(*args, **kwargs)

        patch_live_read(monkeypatch, real_async_redis, counted)
        first, second = await _next(quiet), await _next(quiet)
        assert isinstance(first, StreamTick) and isinstance(second, StreamTick)
        assert reads == 2  # one tick per empty read
        assert 0.8 <= first.quiet_for < 1.7
        assert 1.8 <= second.quiet_for < 2.7  # it grows across empty reads

        await add(real_async_redis, key, {"n": "1"})
        assert isinstance(await _next(quiet), StreamEntry)
        after = await _next(quiet)
        # Three seconds since the read began, but one since the entry.
        assert isinstance(after, StreamTick) and 0.8 <= after.quiet_for < 1.7

    async def test_a_failed_read_resets_quiet_for_and_yields_no_tick(
        self,
        quiet: StreamSubscription,
        real_async_redis: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The outage is simulated: the client's xread raises ConnectionError.
        # No connection to Redis is dropped.
        original = real_async_redis.xread
        failures = {"left": 1}

        async def flaky(*args: Any, **kwargs: Any) -> Any:
            if failures["left"]:
                failures["left"] -= 1
                raise RedisConnectionError("blip")
            return await original(*args, **kwargs)

        patch_live_read(monkeypatch, real_async_redis, flaky)
        started = time.monotonic()
        await asyncio.sleep(0.6)  # quiet time before the read fails
        tick = await _next(quiet)
        waited = time.monotonic() - started
        assert failures["left"] == 0
        # The failed read gave no tick: the first item is the tick of the
        # good read after it, a retry wait and a heartbeat later.
        assert isinstance(tick, StreamTick) and waited >= 2.4
        # And quiet_for began again at the failure.
        assert 0.8 <= tick.quiet_for < waited - 0.4


# ---------------------------------------------------------------------------
# Redis failures
# ---------------------------------------------------------------------------


class TestFailures:
    async def test_a_failed_read_is_retried_inside_the_window(
        self,
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # The outage is simulated: the client's xread raises ConnectionError.
        # No connection to Redis is dropped.
        first = await add(real_async_redis, key, {"n": "0"})
        # read() reads its first page now; the next entry comes later, so the
        # reader must XREAD for it, and that read is the one that fails.
        subscription = await streams.read(key)
        original = real_async_redis.xread
        failures = {"left": 1}

        async def flaky(*args: Any, **kwargs: Any) -> Any:
            if failures["left"]:
                failures["left"] -= 1
                raise RedisConnectionError("blip")
            return await original(*args, **kwargs)

        patch_live_read(monkeypatch, real_async_redis, flaky)
        second = await add(real_async_redis, key, {"n": "1"})
        async with subscription:
            seen = [(await _next(subscription)).id, (await _next(subscription)).id]
        assert failures["left"] == 0  # the failure happened, and was retried
        assert seen == [first, second]  # nothing lost, nothing twice

    async def test_a_read_that_fails_past_the_window_is_a_store_error(
        self,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        settings_env(stream_read_retry_window=0)
        await add(real_async_redis, key, {"n": "0"})
        subscription = await streams.read(key)
        attempts = 0

        async def down(*args: Any, **kwargs: Any) -> Any:
            nonlocal attempts
            attempts += 1
            raise RedisConnectionError("Redis is down")

        patch_live_read(monkeypatch, real_async_redis, down)
        assert isinstance(await _next(subscription), StreamEntry)
        with pytest.raises(StreamStoreError):
            await _next(subscription)
        assert attempts == 2  # one retry, then the window was over
        assert subscription.ended_by == "closed" and streams._readers == 0

    async def test_redis_unreachable_at_connect_is_a_store_error(
        self, settings_env: Callable[..., None], key: str
    ) -> None:
        settings_env()
        client = async_redis.Redis.from_url(
            "redis://127.0.0.1:1/0", socket_connect_timeout=1
        )
        streams = RedisStreams(lambda: client)
        try:
            with pytest.raises(StreamStoreError):
                await streams.read(key)
            assert streams._readers == 0
        finally:
            await client.aclose()


# ---------------------------------------------------------------------------
# The minimal reader ACL
# ---------------------------------------------------------------------------


class TestReaderAcl:
    async def test_a_user_with_only_the_reader_commands_can_read(
        self,
        settings_env: Callable[..., None],
        streams: RedisStreams,
        real_async_redis: Any,
        key: str,
    ) -> None:
        user = f"reader-{uuid.uuid4().hex[:8]}"
        await real_async_redis.execute_command(
            "ACL", "SETUSER", user, "on", ">secret", "~*", "-@all",
            "+xread", "+xrange", "+xinfo|stream", "+type", "+multi", "+exec",
        )  # fmt: skip
        client = async_redis.Redis.from_url(
            REDIS_URL, username=user, password="secret", decode_responses=True
        )
        reader = RedisStreams(lambda: client)
        try:
            ids = [await add(real_async_redis, key, {"data": str(i)}) for i in range(3)]
            # Replay, resume and "last", each through its connect transaction.
            assert [e.id for e in await collect(reader, key, 3)] == ids
            assert [e.id for e in await collect(reader, key, 1, after=ids[1])] == (
                ids[2:]
            )
            async with await reader.read(key, start="last", ticks=True) as entries:
                assert entries.cursor == ids[-1]
                live = await add(real_async_redis, key, {"data": "live"})
                assert (await _next(entries)).id == live
            # The same over SSE, with a missing key followed as empty.
            async with _Live(await reader.sse(key, request=_get())) as response:
                frames = await response.until(lambda f: len(f) >= 4)
                assert _ids(frames) == [*ids, live]
            waiting = await reader.read(f"{key}:later", if_missing="wait")
            await waiting.aclose()
            with pytest.raises(StreamNotFound):
                await reader.read(f"{key}:none")
            # The user really is that narrow: it cannot write.
            with pytest.raises(NoPermissionError):
                await client.xadd(key, {"data": "x"})
            assert await real_async_redis.xlen(key) == 4
        finally:
            await reader.aclose()
            await client.aclose()
            await real_async_redis.execute_command("ACL", "DELUSER", user)


# ---------------------------------------------------------------------------
# redis-py response modes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "client_options",
    [
        pytest.param({}, id="default"),
        pytest.param({"protocol": 2}, id="resp2"),
        pytest.param({"protocol": 3}, id="resp3-legacy"),
        pytest.param({"protocol": 3, "legacy_responses": False}, id="resp3-modern"),
    ],
)
@pytest.mark.parametrize("decode", [False, True], ids=["bytes", "text"])
async def test_client_response_modes_replay_and_live(
    settings_env: Callable[..., None],
    key: str,
    client_options: dict[str, Any],
    decode: bool,
) -> None:
    if (
        "legacy_responses" in client_options
        and "legacy_responses" not in inspect.signature(async_redis.Redis).parameters
    ):
        pytest.skip("This redis-py version has no modern-response option")
    settings_env()
    cluster_url = os.getenv("STREAMS_TEST_CLUSTER_URL")
    factory = async_redis.RedisCluster if cluster_url else async_redis.Redis
    async with factory.from_url(
        cluster_url or REDIS_URL, decode_responses=decode, **client_options
    ) as client:
        instance = RedisStreams(lambda: client)
        try:
            first = await add(client, key, {"event": "delta", "data": "1"})
            assert isinstance(first, str)
            async with await instance.read(key, until=_is_end) as entries:
                replay = await _next(entries)
                assert replay == StreamEntry(first, {"event": "delta", "data": "1"})
                waiting = asyncio.ensure_future(_next(entries))
                live = await add(client, key, {"event": "delta", "data": "2"})
                assert await waiting == StreamEntry(
                    live, {"event": "delta", "data": "2"}
                )
                end = await add(client, key, {"event": "end", "data": "3"})
                assert (await _next(entries)).id == end
                with pytest.raises(StopAsyncIteration):
                    await _next(entries)
            # The replies the connect transaction parses, in this mode: the
            # key's type, the last ID, the cursor's own entry, the first page.
            assert [e.id for e in await collect(instance, key, 2, after=first)] == [
                live,
                end,
            ]
            async with await instance.read(key, start="last") as entries:
                assert entries.cursor == end
            again = await instance.read(key, after=end, until=_is_end)
            assert again.ended_by == "until"
            with pytest.raises(StreamCursorAhead):
                await instance.read(key, after=f"{int(end.split('-')[0]) + 10**9}-0")
            with pytest.raises(StreamNotFound):
                await instance.read(f"{key}:none")
            async with _Live(await instance.sse(key, request=_get())) as response:
                frames = await response.until(lambda f: len(f) >= 3)
                assert _ids(frames) == [first, live, end]
                assert [f["data"] for f in frames] == ["1", "2", "3"]
            assert instance._readers == 0
        finally:
            await instance.aclose()
            await client.delete(key)
