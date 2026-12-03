"""Start, find, follow and cancel a triage run.

Each run is one SDK task.  An engineer runs one triage at a time, and a second
device finds it.  The SDK keeps only the task itself, so this app keeps the
pointer to each engineer's current task: one key, claimed when a run starts
and freed when it ends.  ``Tasks.get_task()`` tells a stale claim from a live
one.

The start route checks only what needs no task: the session, the quota, and
whether the engineer's slot looks free.  ``send()`` then creates the task and
starts its producer at once.  What concerns the task is checked inside the
producer, which runs once per task however often the start is retried: it
claims the slot, and refuses with ``reject()`` if another run took it; then
it asks for the model budget and chooses the planner.
"""

from __future__ import annotations

import logging
import uuid
from functools import partial
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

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
    RateLimitBackend,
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
from redis_fastapi.a2a import Message, Part

router = APIRouter(prefix="/api", tags=["runs"])
logger = logging.getLogger(__name__)

run_quota = rate_limit(
    limit=RUN_LIMIT,
    window=RUN_WINDOW,
    scope=RUN_SCOPE,
    identifier=by_subject,
    ietf_headers=True,
)

# Compare-and-set and compare-and-delete on the pointer.  From Redis 8.4 one
# command does each: SET ... IFEQ and DELEX ... IFEQ.  These scripts are for
# a server that refuses those, where nothing else compares and writes at
# once.  The pointer holds "<taskId> <messageId>"; _FREE compares the task ID
# alone.
_SWAP = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
end
return false
"""
_FREE = """
local held = redis.call('GET', KEYS[1])
if held and string.sub(held, 1, #ARGV[1] + 1) == ARGV[1] .. ' ' then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


def _context(subject: str) -> str:
    """The context of an engineer's tasks.

    It is the first part of every task ID, and it comes from the session, so
    another engineer's task ID names no task here.
    """
    return f"triage-{subject}"


def _current(subject: str) -> str:
    """The key naming the engineer's current task.

    Its value is ``"<taskId> <messageId>"``: the task, and the message that
    started it, by which a retried start knows its own run.
    """
    return f"{get_settings().prefix}:triage-current:{subject}"


def _last(subject: str) -> str:
    """The key naming the engineer's most recent task, running or ended.

    The slot's key goes when a run ends.  This one stays as long as a task
    can, so a device that signs in after the run still finds the answer.
    """
    return f"{get_settings().prefix}:triage-last:{subject}"


async def _holder(redis: Any, subject: str) -> tuple[str, str] | None:
    """The task that holds the engineer's slot, and the message that started it."""
    held = text(await redis.get(_current(subject)))
    if held is None:
        return None
    task_id, _, message_id = held.partition(" ")
    return task_id, message_id


async def _run_over(tasks: Tasks, subject: str, task_id: str) -> bool:
    """Whether the task no longer holds the engineer's slot: ended, or gone.

    A task whose producer was lost comes back as failed, so it is over too.
    """
    task = await tasks.get_task(task_id, context_id=_context(subject))
    return task is None or task.status.state.terminal


async def _busy(redis: Any, tasks: Tasks, subject: str, message_id: str) -> bool:
    """Whether another run of the engineer's is going on.  A look, not a claim.

    The start route asks, so that a busy start gets its 409 before any task
    exists.  Two starts at the same instant can both pass; the producer's
    claim then lets one through.  A retried start names the message of the
    run that holds the slot, and passes: ``send()`` finds its task.
    """
    holder = await _holder(redis, subject)
    if holder is None or holder[1] == message_id:
        return False
    return not await _run_over(tasks, subject, holder[0])


async def _claim(
    redis: Any, tasks: Tasks, subject: str, task_id: str, message_id: str
) -> bool:
    """Make *task_id* the engineer's current task.  ``False``: another run has it.

    Called by the task's own producer, so a claim always names a task that
    exists.  A claim whose task ended without freeing it - its process died -
    is taken over.
    """
    key = _current(subject)
    claim = f"{task_id} {message_id}"
    lifetime = get_settings().task_max_lifetime
    if await redis.set(key, claim, nx=True, ex=lifetime):
        return True
    held = text(await redis.get(key))
    if held is None:  # released a moment ago: try once more
        if await redis.set(key, claim, nx=True, ex=lifetime):
            return True
        held = text(await redis.get(key))
    if held == claim:
        return True
    if held is not None and await _run_over(tasks, subject, held.partition(" ")[0]):
        # Only while the stale claim still holds: a concurrent start wins once.
        if await _compare(redis, "SET", key, claim, "IFEQ", held, "EX", lifetime):
            return True
        if not _compares and await redis.eval(_SWAP, 1, key, held, claim, lifetime):
            return True
    return False


async def _release(redis: Any, subject: str, task_id: str) -> None:
    key = _current(subject)
    if _compares:
        held = text(await redis.get(key))
        if held is None or not held.startswith(f"{task_id} "):
            return
        await _compare(redis, "DELEX", key, "IFEQ", held)
    if not _compares:
        await redis.eval(_FREE, 1, key, task_id)


# Whether Redis compares and writes in one command.  On until it refuses one.
_compares = True


async def _compare(redis: Any, *command: Any) -> Any:
    """Run a compare-and-write command.  A refusal turns the scripts on."""
    global _compares
    if not _compares:
        return None
    try:
        return await redis.execute_command(*command)
    except (RedisConnectionError, RedisTimeoutError):
        raise
    except RedisError:
        _compares = False  # Redis before 8.4, or an ACL without the command
        return None


async def _choose_planner(limits: RateLimitBackend) -> tuple[Planner, str | None]:
    """The planner for a new run, and a note for the engineer if it is a fallback.

    The model planner costs one slot of the daily budget.  With the budget
    spent, or not to be had because Redis did not answer, the scripted
    planner writes the report: a run is not refused for want of a model.
    """
    if not model_configured():
        return SCRIPTED, None
    try:
        budget = await limits.hit(
            "all",
            limit=MODEL_LIMIT,
            window=MODEL_WINDOW,
            scope=MODEL_SCOPE,
            fail_closed=True,
        )
    except Exception:
        logger.warning("Could not ask for the model budget", exc_info=True)
        return SCRIPTED, "The model budget could not be checked; using the script"
    if budget.allowed:
        return MODEL_PLANNER, None
    return SCRIPTED, f"Daily model budget spent; back in {budget.retry_after} s"


async def _triage(
    task: TaskWriter,
    request: TaskRequest,
    *,
    body: TriageRequest,
    subject: str,
    redis: Any,
    tasks: Tasks,
    limits: RateLimitBackend,
) -> None:
    """The producer of one run: claim the slot, choose the planner, run it.

    It runs once per task: a retried start has the same message ID, finds
    the same task, and starts no second producer.  So there is no second
    claim and no second budget slot.
    """
    message_id = request.message.message_id
    if not await _claim(redis, tasks, subject, task.task_id, message_id):
        task.reject([Part(text="A triage run is already active")])
        return
    await redis.set(_last(subject), task.task_id, ex=get_settings().task_max_lifetime)
    try:
        planner, note = await _choose_planner(limits)
        await task.status([Part(data={"type": "planner", "name": planner.name})])
        await run_planner(planner, body, task, note)
    finally:
        await _release(redis, subject, task.task_id)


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
    message_id = body.message_id or uuid.uuid4().hex
    # A look at the slot, so a busy start gets 409 and creates no task.  The
    # producer's claim is what holds: see _busy().
    if await _busy(redis, tasks, subject, message_id):
        raise HTTPException(409, "A triage run is already active")

    produce = partial(
        _triage, body=body, subject=subject, redis=redis, tasks=tasks, limits=limits
    )
    message = Message(message_id=message_id, parts=[Part(text=body.prompt)])
    sent = await tasks.send(produce, message, context_id=_context(subject))
    return {"task_id": sent.task_id}


@router.get("/triage/runs/active")
async def active(
    redis: AsyncRedisDep, tasks: TasksDep, subject: str = Depends(subject_of)
) -> dict[str, str | None]:
    """The engineer's run in progress, and their most recent run.

    ``last_task_id`` names a task that Redis still holds: the active one, or
    one that ended less than ``REDIS_TASK_DONE_TTL`` seconds ago.
    """
    holder = await _holder(redis, subject)
    running = holder is not None and not await _run_over(tasks, subject, holder[0])
    last = text(await redis.get(_last(subject)))
    if last and await tasks.get_task(last, context_id=_context(subject)) is None:
        last = None  # it has expired
    return {"task_id": holder[0] if holder and running else None, "last_task_id": last}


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
