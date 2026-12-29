"""The incident triage demo: an agent that streams its answer through Redis.

One app shows the SDK's features in one story: sessions, caching, rate
limiting and Resumable Streams, which stream over SSE and resume.

Run locally (Redis 8.0 or later; sign out everywhere needs its Query Engine)::

    docker compose -f examples/incident_triage_app/compose.yaml up -d redis
    export REDIS_URL=redis://localhost:6379/0 REDIS_SESSION_COOKIE_HTTPS_ONLY=false
    uv run --with "fastapi[standard]" --with anthropic \\
        fastapi dev examples/incident_triage_app/main.py

Then open http://localhost:8000.  Without ``ANTHROPIC_API_KEY`` the scripted
planner answers.
"""

from __future__ import annotations

import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

# Ensure redis_fastapi and the examples package are importable when the
# package isn't installed (e.g. FastAPI Cloud deploys the source directly).
_root = Path(__file__).resolve().parents[2]
for _path in (str(_root / "src"), str(_root)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

# A pool of 20 fits the free database's 30 connections (spec, section 8.2).
os.environ.setdefault("REDIS_MAX_CONNECTIONS", "20")

# The demo's stream and run clocks and limits.  Set before anything reads the
# settings: tools.py builds its cache() dependencies at import time, and the
# settings are read once and cached.  A short heartbeat and silence timeout
# make a lost producer show within seconds; 8 readers fit the free database; a
# 60-second connection cap makes a revoked phone lose its stream within a
# minute even without the page's poll.
for _name, _value in {
    "REDIS_RUN_MAX_LIFETIME": "600",
    "REDIS_RUN_DONE_TTL": "120",
    "REDIS_STREAM_HEARTBEAT_INTERVAL": "5",
    "REDIS_RUN_SILENCE_TIMEOUT": "15",
    "REDIS_STREAM_MAX_READERS": "8",
    "REDIS_STREAM_MAX_CONNECTION_DURATION": "60",
}.items():
    os.environ.setdefault(_name, _value)

from fastapi import FastAPI
from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from examples.incident_triage_app import config, lens, planner, runs, session, tools
from examples.incident_triage_app.devices import DeviceCookies
from redis_fastapi import FastAPIRedis


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # The SDK's lifespan wraps this one: after this returns it cancels the
    # running producers, so their runs end as cancelled, and then closes the
    # pool.
    planner.connect(app)
    try:
        yield
    finally:
        await planner.disconnect()


class FreshPage:
    """Make the browser check the page's files with the server on each load.

    The files carry no ``Cache-Control``, so a browser may keep them for days.
    After a deploy an old ``app.js`` would then call routes the new app does
    not have.  With ``no-cache`` the browser sends the ``ETag`` each time and
    gets a ``304`` when nothing changed.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"].startswith("/api/"):
            await self.app(scope, receive, send)
            return

        async def send_fresh(message: Message) -> None:
            if message["type"] == "http.response.start":
                message["headers"] = [
                    *message["headers"],
                    (b"cache-control", b"no-cache"),
                ]
            await send(message)

        await self.app(scope, receive, send_fresh)


def _everyone(request: Request) -> str:
    return "all"


def _no_session(request: Request) -> bool:
    """Static files, the health check and the shared tools need no session."""
    path = request.url.path
    return (
        not path.startswith("/api/")
        or path.startswith("/api/tools/")
        or path == "/api/health"
    )


app = FastAPI(
    title="Incident triage demo",
    description="An on-call agent on fastapi-redis-sdk: sessions, caching, "
    "rate limiting and Resumable Streams.",
    lifespan=lifespan,
)
FastAPIRedis(app).lifespan().caching().rate_limiting(
    global_rate=config.GLOBAL_RATE, identifier=_everyone
).sessions(
    idle_ttl=config.SESSION_IDLE_TTL,
    absolute_ttl=config.SESSION_ABSOLUTE_TTL,
    skip=_no_session,
).streams().runs()
app.add_middleware(DeviceCookies)  # outermost: before the session middleware
app.add_middleware(FreshPage)

app.include_router(session.router)
app.include_router(tools.router)
app.include_router(runs.router)
app.include_router(lens.router)
app.frontend("/", directory=str(Path(__file__).parent / "web"))
