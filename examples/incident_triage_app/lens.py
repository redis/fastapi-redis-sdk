"""The Redis lens and the health check.

``GET /api/lens`` shows the Redis keys behind the caller's own state, and
nothing else.  ``GET /api/health`` reports each feature as available or not,
with a reason, so an old Redis disables the chat instead of crashing the app.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, Request

from examples.incident_triage_app import config
from examples.incident_triage_app.health import features
from examples.incident_triage_app.runs import text
from examples.incident_triage_app.session import subject_of
from examples.incident_triage_app.tools import SERVICES, TOOL_TTL, cache_keys
from redis_fastapi import (
    AsyncRedisDep,
    RateLimitBackendDep,
    SessionStoreDep,
    TasksDep,
    get_settings,
)
from redis_fastapi.session_layout import FIELD_CREATED
from redis_fastapi.sessions import session_state_of

router = APIRouter(prefix="/api", tags=["lens"])

# Written by deploy/bundle.py: the commit a deployed app runs.  Absent locally.
_BUILD = Path(__file__).with_name("build.json")
BUILD = json.loads(_BUILD.read_text()) if _BUILD.exists() else None


@router.get("/health")
async def health(health: dict[str, Any] = Depends(features)) -> dict[str, Any]:
    from examples.incident_triage_app.model import MODEL, model_configured

    return {
        **health,
        "planner": f"model · {MODEL}" if model_configured() else "scripted",
        "services": SERVICES,
        "build": BUILD,
    }


def _key(name: str, type: str, fields: dict[str, Any] | None) -> dict[str, Any]:
    return {"name": name, "type": type, "fields": fields}


async def _task_keys(redis: Any, context_id: str, task_id: str) -> list[dict[str, Any]]:
    """The task's Redis keys, read as they are, under the SDK's key layout.

    The layout is the one the SDK documents: one stream of events and one
    status hash per task, named from the SDK's prefix setting, the context ID
    and the task ID.
    """
    stream = f"{get_settings().pattern_prefix('task')}:{{{context_id}}}:task:{task_id}"
    if not await redis.exists(stream):
        return []
    last = await redis.xrevrange(stream, count=1)
    status = f"{stream}:status"
    return [
        _key(
            stream,
            "Stream",
            {
                "XLEN": await redis.xlen(stream),
                "last ID": text(last[0][0]) if last else None,
                "TTL": await redis.ttl(stream),
            },
        ),
        _key(status, "Hash", {"state": text(await redis.hget(status, "state"))}),
    ]


@router.get("/lens")
async def lens(
    request: Request,
    tasks: TasksDep,
    store: SessionStoreDep,
    redis: AsyncRedisDep,
    limits: RateLimitBackendDep,
    subject: str = Depends(subject_of),
    task_id: str | None = None,
) -> dict[str, Any]:
    # One list per group of the page's Telemetry pane.
    run: list[dict[str, Any]] = []
    session: list[dict[str, Any]] = []

    # The run: the task the page follows, or the engineer's current one,
    # which this app keeps itself (runs.py).
    from examples.incident_triage_app.runs import _context, _current

    current = _current(subject)
    current_id = text(await redis.get(current))
    if current_id is not None:
        run.append(
            _key(
                current,
                "String",
                {"value": current_id, "TTL": await redis.ttl(current)},
            )
        )
    # The pointer holds "<taskId> <messageId>".
    task_id = task_id or (current_id.partition(" ")[0] if current_id else None)
    # get_task() is the access check: another engineer's task ID finds nothing.
    context = _context(subject)
    if task_id and await tasks.get_task(task_id, context_id=context):
        run.extend(await _task_keys(redis, context, task_id))

    # The session: the key's TTL is the idle clock, and the TTL of the field
    # s:created is the absolute one.
    session_id = session_state_of(request).session_id
    session_key = getattr(store, "session_key", None)
    if session_id and session_key is not None:
        name = session_key(session_id)
        idle = await redis.ttl(name)
        created = await redis.execute_command("HTTL", name, "FIELDS", 1, FIELD_CREATED)
        absolute = int(created[0])
        session.append(
            _key(
                name,
                "Hash",
                {
                    "idle TTL": f"{idle} s of {config.SESSION_IDLE_TTL}",
                    "absolute TTL": f"{absolute:,} s of {config.SESSION_ABSOLUTE_TTL:,}",
                },
            )
        )

    # The cache: the tools' answers, one entry per tool and service.  No
    # entry holds the engineer's name, so every engineer reads the same ones.
    cached = []
    for name in cache_keys():
        ttl = await redis.ttl(name)
        if ttl > 0:
            cached.append({"key": name, "ttl": ttl})

    # The two counters this engineer can see.  The global limit (main.py) has
    # a counter too, which the lens leaves out.
    quota = await limits.peek(
        subject,
        limit=config.RUN_LIMIT,
        window=config.RUN_WINDOW,
        scope=config.RUN_SCOPE,
    )
    budget = await limits.peek(
        "all",
        limit=config.MODEL_LIMIT,
        window=config.MODEL_WINDOW,
        scope=config.MODEL_SCOPE,
    )
    # The counters' keys, under the SDK's documented layout:
    # <prefix>:r:<scope>:<identifier>.
    counters = get_settings().pattern_prefix("ratelimit")
    meters = [
        {
            "key": f"{counters}:{config.RUN_SCOPE}:{subject}",
            "label": "Runs this minute",
            "used": quota.limit - quota.remaining,
            "limit": quota.limit,
            "ttl": quota.reset_after if quota.remaining < quota.limit else None,
        },
        {
            "key": f"{counters}:{config.MODEL_SCOPE}:all",
            "label": "Model runs today",
            "used": budget.limit - budget.remaining,
            "limit": budget.limit,
            "ttl": budget.reset_after if budget.remaining < budget.limit else None,
        },
    ]
    return {
        "subject": subject,
        "task_id": task_id,
        "run": run,
        "session": session,
        "cache": {"ttl": TOOL_TTL, "entries": cached},
        "meters": meters,
    }
