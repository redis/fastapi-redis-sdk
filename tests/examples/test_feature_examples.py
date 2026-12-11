"""The feature examples, end to end, against real Redis.

Each test loads one app from ``examples/`` and follows the steps its
docstring gives, through the app's own routes.  The agent SDK apps have
their own module, ``test_agent_sdk_examples.py``.  The incident triage demo
is not run here.

Every test has a Redis prefix of its own, so the keys of one run, or of an
earlier run, never reach another.  Some examples need a package that is not
a dependency of this project, and those tests are skipped without it.
``nox -s examples`` installs them all and fails if one cannot be imported.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any
from uuid import uuid4

import pytest
import redis as sync_redis
from fastapi.testclient import TestClient

from redis_fastapi import get_settings
from tests.conftest import REDIS_URL, requires_redis
from tests.examples.support import load_example

pytestmark = [pytest.mark.integration, requires_redis]

# The session cookie is Secure by default, so the client speaks HTTPS.  The
# examples' docstrings turn that off instead, to run over plain HTTP.
HTTPS = "https://testserver"


@pytest.fixture()
def redis_client() -> Iterator[Any]:
    client = sync_redis.Redis.from_url(REDIS_URL)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture(autouse=True)
def prefix(monkeypatch: pytest.MonkeyPatch, redis_client: Any) -> Iterator[str]:
    """A Redis prefix for this test alone, with its keys deleted after.

    The settings are read once and cached, so the cache is cleared around
    the test.
    """
    name = f"ex-{uuid4().hex[:12]}"
    monkeypatch.setenv("REDIS_PREFIX", name)
    get_settings.cache_clear()
    yield name
    for key in redis_client.scan_iter(match=f"{name}:*", count=1000):
        redis_client.delete(key)
    get_settings.cache_clear()


# ---------------------------------------------------------------------------
# Caching
# ---------------------------------------------------------------------------


def check_catalogue(client: TestClient) -> None:
    first = client.get("/products")
    assert first.headers["x-redis-cache"] == "MISS"
    again = client.get("/products")
    assert again.headers["x-redis-cache"] == "HIT"
    assert again.json() == first.json()
    unchanged = client.get(
        "/products", headers={"If-None-Match": first.headers["etag"]}
    )
    assert unchanged.status_code == 304

    # A published product is cached.  A draft never is.
    assert client.get("/products/1").json()["source"] == "computed"
    assert client.get("/products/1").json()["source"] == "cache"
    assert client.get("/products/2").json()["source"] == "computed"
    assert client.get("/products/2").json()["source"] == "computed"

    # An edit evicts the listing and the pages.  A refused edit evicts nothing.
    assert client.put("/products/99", json={"price": 1}).status_code == 404
    assert client.get("/products").headers["x-redis-cache"] == "HIT"
    assert client.put("/products/1", json={"price": 9.5}).status_code == 200
    listing = client.get("/products")
    assert listing.headers["x-redis-cache"] == "MISS"
    assert {p["id"]: p["price"] for p in listing.json()["products"]}[1] == 9.5
    page = client.get("/products/1").json()
    assert (page["source"], page["price"]) == ("computed", 9.5)


def test_catalogue_example() -> None:
    example = load_example("caching.catalogue")
    with TestClient(example.app) as client:
        check_catalogue(client)


# ---------------------------------------------------------------------------
# Rate limiting
# ---------------------------------------------------------------------------


def check_search_budget(client: TestClient) -> None:
    """Search and autocomplete share five requests a minute."""
    for _ in range(5):
        assert client.get("/search", params={"q": "tea"}).status_code == 200
    refused = client.get("/search", params={"q": "tea"})
    assert refused.status_code == 429
    assert refused.json()["error"] == "rate limit exceeded"
    assert 0 < refused.json()["retry_after"] <= 60
    assert client.get("/search/suggest", params={"q": "te"}).status_code == 429
    internal = client.get("/search", params={"q": "tea"}, headers={"X-Internal": "1"})
    assert internal.status_code == 200


def test_public_api_example_search() -> None:
    example = load_example("rate_limiting.public_api")
    with TestClient(example.app) as client:
        check_search_budget(client)


def test_public_api_example_login() -> None:
    example = load_example("rate_limiting.public_api")

    def login(client: TestClient, username: str, password: str) -> Any:
        body = {"username": username, "password": password}
        return client.post("/login", json=body)

    with TestClient(example.app) as client:
        # Only a failure counts, and a success sets the count back.
        first = login(client, "alice", "wrong")
        assert (first.status_code, first.json()["detail"]) == (
            401,
            "invalid credentials (4 left)",
        )
        assert login(client, "alice", "correct-horse").status_code == 200
        assert "(4 left)" in login(client, "alice", "wrong").json()["detail"]

        # Five failures lock the username, even for the right password.
        for _ in range(5):
            assert login(client, "bob", "wrong").status_code == 401
        assert login(client, "bob", "correct-horse").status_code == 429
        assert login(client, "carol", "correct-horse").status_code == 200


def test_public_api_example_token_budget() -> None:
    example = load_example("rate_limiting.public_api")
    with TestClient(example.app) as client:
        haiku = {"api_key": "k1", "prompt": "Write a haiku about Redis"}
        assert client.post("/complete", json=haiku).json() == {
            "charged": 6,
            "remaining": 94,
        }
        # A prompt that costs more than what is left is refused.
        long = {"api_key": "k1", "prompt": "x" * 400}
        assert client.post("/complete", json=long).status_code == 429
        other = {"api_key": "k2", "prompt": "x" * 400}
        assert client.post("/complete", json=other).json()["remaining"] == 0


# ---------------------------------------------------------------------------
# Sessions
# ---------------------------------------------------------------------------


def test_csrf_example() -> None:
    example = load_example("sessions.csrf", "multipart")
    with TestClient(example.app, base_url=HTTPS) as client:
        assert client.post("/login").json() == {"signed_in": True}
        token = client.get("/form").json()["csrf_token"]
        assert client.get("/form").json()["csrf_token"] == token

        assert client.post("/transfer", data={"amount": 10}).status_code == 403
        forged = {"amount": 10, "csrf_token": "guess"}
        assert client.post("/transfer", data=forged).status_code == 403
        sent = client.post("/transfer", data={"amount": 10, "csrf_token": token})
        assert sent.json() == {"transferred": 10}

        # A sign-in gets a fresh token, and the old one stops working.
        client.post("/login")
        fresh = client.get("/form").json()["csrf_token"]
        assert fresh != token
        stale = client.post("/transfer", data={"amount": 10, "csrf_token": token})
        assert stale.status_code == 403


def test_encryption_example(
    monkeypatch: pytest.MonkeyPatch, prefix: str, redis_client: Any
) -> None:
    monkeypatch.setenv("SESSION_KEY", os.urandom(32).hex())
    example = load_example("sessions.encryption", "cryptography")
    with TestClient(example.app, base_url=HTTPS) as client:
        assert client.post("/login").json() == {"signed_in": True}
        assert client.get("/me").json() == {
            "user_id": "alice",
            "tax_id": "123-45-6789",
        }
    # Redis holds the name of each attribute, and ciphertext for its value.
    stored = [
        redis_client.hget(key, "a:tax_id")
        for key in redis_client.scan_iter(match=f"{prefix}:s:*")
    ]
    values = [value for value in stored if value is not None]
    assert len(values) == 1
    assert b"123-45-6789" not in values[0]


def test_oauth_challenge_example() -> None:
    example = load_example("sessions.oauth_challenge", "authlib")
    with TestClient(example.app, base_url=HTTPS) as client:
        refused = client.get("/me")
        assert refused.status_code == 401
        assert refused.headers["www-authenticate"] == 'Bearer realm="demo"'

        # The sign-in: the provider's page, the callback, then /me.
        signed_in = client.get("/login")
        assert signed_in.url.path == "/me"
        assert signed_in.json() == {"user_id": "alice"}
        assert client.get("/settings").json()["can_change_password"] is True

        # A step-up is a sign-in too, and the user stays signed in.
        stepped_up = client.get("/login", params={"max_age": example.RECENT})
        assert stepped_up.json() == {"user_id": "alice"}
        assert client.get("/settings").status_code == 200

        # A callback with a state the session does not hold is refused.
        forged = client.get("/callback", params={"code": "demo", "state": "forged"})
        assert forged.status_code == 400

    # The headers for the refusals this test does not wait for.
    request: Any = None
    assert example.challenge(request, "unavailable") is None
    assert example.challenge(request, "expired") == (
        'Bearer realm="demo", error="invalid_token"'
    )
    assert example.challenge(request, "stale") == (
        'Bearer realm="demo", error="insufficient_user_authentication", max_age=10'
    )


# ---------------------------------------------------------------------------
# The deployable demo
# ---------------------------------------------------------------------------


def test_main_example() -> None:
    # main.py includes the routers of these two, so load them afresh first.
    load_example("caching.catalogue")
    load_example("rate_limiting.public_api")
    example = load_example("main")
    with TestClient(example.app) as client:
        assert client.get("/").json()["status"] == "ok"
        assert client.get("/ping").json() == {"ping": "True"}
        check_catalogue(client)
        check_search_budget(client)


# ---------------------------------------------------------------------------
# Observability
# ---------------------------------------------------------------------------


def test_observability_example() -> None:
    """The app of the Docker Compose stack.  The stack itself is not run."""
    from redis_fastapi import telemetry

    example = load_example("observability.app", "opentelemetry.sdk")
    try:
        assert telemetry.is_enabled()
        with TestClient(example.app) as client:
            assert client.get("/").json() == {"status": "ok"}
            first = client.get("/products/7")
            assert first.headers["x-redis-cache"] == "MISS"
            cached = client.get("/products/7")
            assert cached.headers["x-redis-cache"] == "HIT"
            assert cached.json() == first.json()
            for _ in range(5):
                assert client.get("/limited").status_code == 200
            assert client.get("/limited").status_code == 429
    finally:
        telemetry.disable_telemetry()
