"""The cookie must not expire before its record, against a real server.

See "Session clocks" in ``docs/guide/sessions.md``: the load refreshes the idle clock in Redis on
every request, but the cookie is sent only on writes. When the cookie's
``Max-Age`` followed the idle clock, a user who only read lost the cookie while
the record was alive. ``Max-Age`` now follows the absolute clock,
which never slides, and Redis alone enforces the idle clock.

``TestClient`` keeps cookies in an ``http.cookiejar`` jar, which drops a cookie
once its ``Max-Age`` has passed on its clock - as a browser does.  The two
tests that watch the cookie move that clock forward rather than sleep, and
shorten the TTL of the session key by the same time.  No test sleeps for a TTL
in Redis: the tests of the two expiries force them with
:func:`~tests.conftest.expire_now`.

The idle clock is the TTL of the session key. The absolute clock is the TTL
of the field ``s:created``.
"""

import http.cookiejar
import time
import types

import pytest
import redis as sync_redis
from fastapi import FastAPI
from fastapi.testclient import TestClient

from redis_fastapi.config import get_settings
from redis_fastapi.deps import SessionDep
from redis_fastapi.session_layout import FIELD_CREATED
from redis_fastapi.setup import FastAPIRedis
from tests.conftest import about, expire_now, requires_redis

pytestmark = [pytest.mark.integration, requires_redis]

IDLE = 6
ABSOLUTE = 600


@pytest.fixture()
def app(real_redis: sync_redis.Redis, test_prefix: str, monkeypatch) -> FastAPI:
    get_settings.cache_clear()
    monkeypatch.setenv("REDIS_SESSION_COOKIE_HTTPS_ONLY", "false")
    monkeypatch.setenv("REDIS_PREFIX", test_prefix)
    monkeypatch.setenv("REDIS_SESSION_IDLE_TTL", str(IDLE))
    monkeypatch.setenv("REDIS_SESSION_ABSOLUTE_TTL", str(ABSOLUTE))
    get_settings.cache_clear()

    application = FastAPI()
    FastAPIRedis(application).lifespan().sessions()

    @application.post("/login")
    async def login(session: SessionDep) -> dict:
        session["user_id"] = 42
        return {}

    @application.get("/read")
    async def read(session: SessionDep) -> dict:
        return {"user_id": session.get("user_id")}

    @application.post("/write")
    async def write(session: SessionDep) -> dict:
        session["n"] = session.get("n", 0) + 1
        return {"user_id": session.get("user_id")}

    yield application
    get_settings.cache_clear()


class _JarClock:
    """The cookie jar's clock, which a test moves forward instead of sleeping."""

    def __init__(self) -> None:
        self.offset = 0.0

    def time(self) -> float:
        return time.time() + self.offset

    def sleep(self, seconds: float) -> None:
        self.offset += seconds


@pytest.fixture()
def jar_clock(monkeypatch) -> _JarClock:
    clock = _JarClock()
    fake = types.SimpleNamespace(time=clock.time, localtime=time.localtime)
    monkeypatch.setattr(http.cookiejar, "time", fake)
    return clock


def _session_key(redis: sync_redis.Redis, session_id: str) -> str:
    keys = list(redis.scan_iter(match=f"*:s:{session_id}"))
    assert len(keys) == 1, keys
    return keys[0]


def _httl(redis: sync_redis.Redis, key: str, field: str) -> int:
    return int(redis.execute_command("HTTL", key, "FIELDS", 1, field)[0])


def _max_age(response) -> int:
    for part in response.headers["set-cookie"].split(";"):
        name, _, value = part.strip().partition("=")
        if name.lower() == "max-age":
            return int(value)
    raise AssertionError("no Max-Age on the cookie")


def _sign_in(client: TestClient) -> str:
    response = client.post("/login")
    # Rotation starts a new absolute clock, so the cookie gets all of it.
    assert _max_age(response) == ABSOLUTE
    session_id = client.cookies.get("session")
    assert session_id
    return session_id


def test_a_reading_user_stays_signed_in(
    app: FastAPI, real_redis: sync_redis.Redis, jar_clock: _JarClock
) -> None:
    """Read-only requests, each well inside the idle window.

    Every request arrives less than ``IDLE`` seconds after the previous one,
    so the user was never idle and must still be signed in at the end.
    """
    with TestClient(app) as client:
        session_id = _sign_in(client)
        key = _session_key(real_redis, session_id)

        for elapsed in range(1, 5):
            # One second passes on each of the three clocks.
            jar_clock.sleep(1)
            real_redis.expire(key, IDLE - 1)
            real_redis.execute_command(
                "HEXPIRE", key, ABSOLUTE - elapsed, "FIELDS", 1, FIELD_CREATED
            )
            response = client.get("/read")
            assert response.json() == {"user_id": 42}
            assert "set-cookie" not in response.headers
            # The load reset the idle clock in Redis, and no other clock.
            assert about(real_redis.ttl(key), IDLE)
            assert about(_httl(real_redis, key, FIELD_CREATED), ABSOLUTE - elapsed)

        # Last request was 4 s after sign-in; 3 s more pass. The user has been
        # idle for 3 s, inside the 6 s window, but 7 s have passed since the
        # only Set-Cookie.
        jar_clock.sleep(3)
        real_redis.expire(key, IDLE - 3)

        # The record is alive in Redis ...
        assert 0 < real_redis.ttl(key) <= IDLE - 2
        assert _httl(real_redis, key, FIELD_CREATED) > 0

        response = client.get("/read")
        sent_cookie = response.request.headers.get("cookie")

        # ... and the same ID still works when sent by hand ...
        by_hand = client.get("/read", headers={"cookie": f"session={session_id}"})
        assert by_hand.json() == {"user_id": 42}, "the session itself is alive"

        # ... so the user must still be signed in.
        assert sent_cookie is not None, (
            "the client dropped the cookie while the record was alive"
        )
        assert response.json() == {"user_id": 42}


def test_control_a_writing_user_stays_signed_in(
    app: FastAPI, real_redis: sync_redis.Redis, jar_clock: _JarClock
) -> None:
    """The same schedule with writes: each write resends the cookie.

    Shows that the harness honors ``Max-Age`` correctly, so a failure of the
    test above comes from the middleware and not from the client.
    """
    with TestClient(app) as client:
        _sign_in(client)
        for _ in range(4):
            jar_clock.sleep(1)
            response = client.post("/write")
            # The absolute remainder: never refreshed, so it only shrinks.
            assert ABSOLUTE - 10 <= _max_age(response) <= ABSOLUTE
        jar_clock.sleep(3)
        response = client.get("/read")
        assert response.request.headers.get("cookie") is not None
        assert response.json() == {"user_id": 42}


def test_an_idle_user_is_signed_out_although_the_cookie_lives(
    app: FastAPI, real_redis: sync_redis.Redis
) -> None:
    """The cookie now outlives the idle clock, so Redis must enforce it.

    When the idle TTL of the key ends, the client still holds the cookie and
    sends it, but the key is gone. The session is empty.
    """
    with TestClient(app) as client:
        session_id = _sign_in(client)
        key = _session_key(real_redis, session_id)
        assert about(real_redis.ttl(key), IDLE)

        expire_now(real_redis, key)
        assert real_redis.exists(key) == 0

        response = client.get("/read")
        assert response.request.headers.get("cookie") == f"session={session_id}"
        assert response.json() == {"user_id": None}
        assert real_redis.exists(key) == 0


def test_a_user_past_the_deadline_is_signed_out_although_the_key_lives(
    app: FastAPI, real_redis: sync_redis.Redis
) -> None:
    """The absolute clock, with the idle clock still running.

    At the deadline only ``s:created`` expires. The key and the cookie are
    both there, so the load must end the session: an empty session for the
    request, and no key after it.
    """
    with TestClient(app) as client:
        session_id = _sign_in(client)
        key = _session_key(real_redis, session_id)
        assert about(_httl(real_redis, key, FIELD_CREATED), ABSOLUTE)

        expire_now(real_redis, key, FIELD_CREATED)
        assert real_redis.hget(key, "a:user_id") == "42"

        response = client.get("/read")
        assert response.request.headers.get("cookie") == f"session={session_id}"
        assert response.json() == {"user_id": None}
        assert real_redis.exists(key) == 0


def test_a_write_sends_the_time_left_to_the_deadline(
    app: FastAPI, real_redis: sync_redis.Redis
) -> None:
    """``Max-Age`` is the ``HTTL`` of ``s:created``, the server's own number.

    The test moves the deadline in Redis. A ``Max-Age`` that this process
    computed from the settings would not follow it.
    """
    with TestClient(app) as client:
        session_id = _sign_in(client)
        key = _session_key(real_redis, session_id)
        real_redis.hexpire(key, 100, FIELD_CREATED)

        response = client.post("/write")

        assert about(_max_age(response), 100)
        assert about(_httl(real_redis, key, FIELD_CREATED), 100), (
            "the write moved the deadline"
        )


def _override_app(monkeypatch, prefix: str, settings: tuple[int, int], **overrides):
    """An app whose clocks come from ``.sessions()`` rather than the settings."""
    get_settings.cache_clear()
    monkeypatch.setenv("REDIS_SESSION_COOKIE_HTTPS_ONLY", "false")
    monkeypatch.setenv("REDIS_PREFIX", prefix)
    monkeypatch.setenv("REDIS_SESSION_IDLE_TTL", str(settings[0]))
    monkeypatch.setenv("REDIS_SESSION_ABSOLUTE_TTL", str(settings[1]))
    get_settings.cache_clear()

    application = FastAPI()
    FastAPIRedis(application).lifespan().sessions(**overrides)

    @application.post("/login")
    async def login(session: SessionDep) -> dict:
        session["user_id"] = 42
        return {}

    return application


def test_overrides_of_zero_give_a_browser_session_cookie(
    real_redis: sync_redis.Redis, test_prefix: str, monkeypatch
) -> None:
    """Both clocks disabled in ``.sessions()`` wins over the settings."""
    app = _override_app(
        monkeypatch, test_prefix, (IDLE, ABSOLUTE), idle_ttl=0, absolute_ttl=0
    )
    with TestClient(app) as client:
        response = client.post("/login")
    assert "max-age" not in response.headers["set-cookie"].lower()
    get_settings.cache_clear()


def test_overrides_give_a_max_age_when_the_settings_disable_both_clocks(
    real_redis: sync_redis.Redis, test_prefix: str, monkeypatch
) -> None:
    app = _override_app(
        monkeypatch, test_prefix, (0, 0), idle_ttl=60, absolute_ttl=ABSOLUTE
    )
    with TestClient(app) as client:
        response = client.post("/login")
    assert _max_age(response) == ABSOLUTE
    get_settings.cache_clear()
