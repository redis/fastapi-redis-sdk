"""Start, find, follow and cancel a triage run.

Each run is one SDK task.  An engineer runs one triage at a time, and a second
device finds it.  The SDK keeps only the task itself, so this app keeps the
pointer to each engineer's current task: one key, claimed when a run starts
and freed when it ends.  ``Tasks.get_task()`` tells a stale claim from a live
one.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response

from examples.incident_triage_app.config import (
    MODEL_LIMIT,
    MODEL_SCOPE,
    MODEL_WINDOW,
    RUN_LIMIT,
    RUN_SCOPE,
    RUN_WINDOW,
)
from examples.incident_triage_app.health import require_streams
from examples.incident_triage_app.model import MODEL_PLANNER, model_configured
from examples.incident_triage_app.planner import (
    SCRIPTED,
    Planner,
    TriageRequest,
    run_planner,
)
from examples.incident_triage_app.session import by_subject, subject_of
from redis_fastapi import (
    AsyncRedisDep,
    Message,
    Part,
    RateLimitBackendDep,
    TaskNotCancelable,
    TaskRequest,
    Tasks,
    TasksDep,
    TaskWriter,
    get_settings,
    rate_limit,
    session_expiry,
)

router = APIRouter(prefix="/api", tags=["runs"])
logger = logging.getLogger(__name__)

run_quota = rate_limit(
    limit=RUN_LIMIT,
    window=RUN_WINDOW,
    scope=RUN_SCOPE,
    identifier=by_subject,
    ietf_headers=True,
)

# Compare-and-set and compare-and-delete on the pointer.  Scripts, so they
# run on every Redis the SDK supports.
_SWAP = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
end
return false
"""
_FREE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


def _context(subject: str) -> str:
    """The context of an engineer's tasks.

    It is the first part of every task ID, and it comes from the session, so
    another engineer's task ID names no task here.
    """
    return f"triage-{subject}"


def _current(subject: str) -> str:
    """The key naming the engineer's current task."""
    return f"{get_settings().prefix}:triage-current:{subject}"


async def _run_over(tasks: Tasks, subject: str, task_id: str) -> bool:
    """Whether the task no longer holds the engineer's slot: ended, or gone.

    A task whose producer was lost comes back as failed, so it is over too.
    """
    task = await tasks.get_task(task_id, context_id=_context(subject))
    return task is None or task.status.state.terminal


async def _claim(redis: Any, tasks: Tasks, subject: str, task_id: str) -> None:
    """Make *task_id* the engineer's current task, or answer 409.

    Called after the task's send(), so a claim always names a task that
    exists.  A claim whose task ended without freeing it - its process died -
    is taken over.
    """
    key = _current(subject)
    lifetime = get_settings().task_max_lifetime
    if await redis.set(key, task_id, nx=True, ex=lifetime):
        return
    holder = await redis.get(key)
    if holder is None:  # released a moment ago: try once more
        if await redis.set(key, task_id, nx=True, ex=lifetime):
            return
        holder = await redis.get(key)
    holder = text(holder)
    if holder == task_id:
        return
    if holder is not None and await _run_over(tasks, subject, holder):
        # Only while the stale claim still holds: a concurrent start wins once.
        if await redis.eval(_SWAP, 1, key, holder, task_id, lifetime):
            return
    raise HTTPException(409, "A triage run is already active")


async def _release(redis: Any, subject: str, task_id: str) -> None:
    await redis.eval(_FREE, 1, _current(subject), task_id)


@router.post(
    "/triage/runs",
    status_code=202,
    # In this order: a signed-out caller gets 401 before the quota counts it.
    dependencies=[Depends(subject_of), Depends(require_streams), Depends(run_quota)],
)
async def start(
    body: TriageRequest,
    tasks: TasksDep,
    limits: RateLimitBackendDep,
    redis: AsyncRedisDep,
    subject: str = Depends(subject_of),
) -> dict[str, str]:
    # send() creates the task and starts the producer at once, so the producer
    # first waits here for its planner: the route still has to claim the
    # engineer's slot and ask for the model budget.
    plan: asyncio.Future[tuple[Planner, str | None]] = (
        asyncio.get_running_loop().create_future()
    )

    async def produce(task: TaskWriter, request: TaskRequest) -> None:
        try:
            planner, note = await plan
            await run_planner(planner, body, task, note)
        finally:
            await _release(redis, subject, task.task_id)

    # A retried start has the same message ID and finds the same task with
    # created=False: no second producer, no second claim, no second budget
    # slot.  A second run while one goes on is cancelled and gets 409, before
    # any budget is spent.
    message = Message(
        message_id=body.message_id or uuid.uuid4().hex, parts=[Part(text=body.prompt)]
    )
    sent = await tasks.send(produce, message, context_id=_context(subject))
    if not sent.created:
        return {"task_id": sent.task_id}
    planner = SCRIPTED
    note = None
    try:
        await _claim(redis, tasks, subject, sent.task_id)
        if model_configured():
            budget = await limits.hit(
                "all",
                limit=MODEL_LIMIT,
                window=MODEL_WINDOW,
                scope=MODEL_SCOPE,
                fail_closed=True,
            )
            if budget.allowed:
                planner = MODEL_PLANNER
            else:
                note = f"Daily model budget spent; back in {budget.retry_after} s"
    except BaseException:
        # No planner will run: cancel the task, which stops the producer.
        # It frees its own claim, and never another task's.  A Redis failure
        # that got us here may fail the cancel too; the producer is stopped
        # whatever happens, and the first error is the one raised.
        try:
            await tasks.cancel(sent.task_id)
        except Exception:
            logger.warning("Could not end task %s", sent.task_id, exc_info=True)
        finally:
            plan.cancel()
        raise
    plan.set_result((planner, note))
    return {"task_id": sent.task_id, "planner": planner.name}


@router.get("/triage/runs/active")
async def active(
    redis: AsyncRedisDep, tasks: TasksDep, subject: str = Depends(subject_of)
) -> dict[str, str | None]:
    current = text(await redis.get(_current(subject)))
    if current is None or await _run_over(tasks, subject, current):
        return {"task_id": None}
    return {"task_id": current}


def text(value: Any) -> str | None:
    """A reply value as text; the SDK's pool returns bytes."""
    if value is None:
        return None
    return value.decode() if isinstance(value, bytes) else str(value)


@router.get("/tasks/{task_id}/events")
async def events(
    task_id: str,
    request: Request,
    tasks: TasksDep,
    subject: str = Depends(subject_of),
) -> Response:
    # Never behind cache(): the task is private to one engineer.  subject_of
    # is the access check.  The context comes from the session, so another
    # engineer's task ID gets a 404.  The response ends when the session does,
    # and the reconnect runs subject_of again.
    return await tasks.sse(
        task_id,
        context_id=_context(subject),
        request=request,
        deadline=session_expiry(request),  # sse() reads the cursor itself
    )


@router.post("/tasks/{task_id}/cancel", status_code=204)
async def cancel(
    task_id: str,
    tasks: TasksDep,
    redis: AsyncRedisDep,
    subject: str = Depends(subject_of),
) -> Response:
    try:
        await tasks.cancel(task_id, context_id=_context(subject))
    except TaskNotCancelable:
        pass  # it already ended: nothing to stop
    await _release(redis, subject, task_id)
    return Response(status_code=204)
