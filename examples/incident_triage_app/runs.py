"""Start, find, follow and cancel a triage run.

Each triage is one SDK run.  An engineer runs one triage at a time, and a
second device finds it.  The SDK keeps only the run itself, so this app keeps
the pointer to each engineer's current run: one key, claimed when a run
starts and freed when it ends.  ``Runs.get_run()`` tells a stale claim from a
live one.

The start route checks only what needs no run: the session, the quota, and
whether the engineer's slot looks free.  ``send()`` then creates the run and
starts its producer at once.  What concerns the run is checked inside the
producer, which runs once per run however often the start is retried: it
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
    RunNotCancelable,
    RunRequest,
    Runs,
    RunsDep,
    RunWriter,
    get_settings,
    rate_limit,
    session_expiry,
)
from redis_fastapi.events import Message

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
# once.  The pointer holds "<runId> <messageId>"; _FREE compares the run ID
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


def _thread(subject: str) -> str:
    """The thread of an engineer's runs.

    It is the first part of every run ID, and it comes from the session, so
    another engineer's run ID names no run here.
    """
    return f"triage-{subject}"


def _current(subject: str) -> str:
    """The key naming the engineer's current run.

    Its value is ``"<runId> <messageId>"``: the run, and the message that
    started it, by which a retried start knows its own run.
    """
    return f"{get_settings().prefix}:triage-current:{subject}"


def _last(subject: str) -> str:
    """The key naming the engineer's most recent run, running or ended.

    The slot's key goes when a run ends.  This one stays as long as a run
    can, so a device that signs in after the run still finds the answer.
    """
    return f"{get_settings().prefix}:triage-last:{subject}"


async def _holder(redis: Any, subject: str) -> tuple[str, str] | None:
    """The run that holds the engineer's slot, and the message that started it."""
    held = text(await redis.get(_current(subject)))
    if held is None:
        return None
    run_id, _, message_id = held.partition(" ")
    return run_id, message_id


async def _run_over(runs: Runs, subject: str, run_id: str) -> bool:
    """Whether the run no longer holds the engineer's slot: ended, or gone.

    A run whose producer was lost comes back as an error, so it is over too.
    """
    run = await runs.get_run(run_id, thread_id=_thread(subject))
    return run is None or run.status.ended


async def _busy(redis: Any, runs: Runs, subject: str, message_id: str) -> bool:
    """Whether another run of the engineer's is going on.  A look, not a claim.

    The start route asks, so that a busy start gets its 409 before any run
    exists.  Two starts at the same instant can both pass; the producer's
    claim then lets one through.  A retried start names the message of the
    run that holds the slot, and passes: ``send()`` finds its run.
    """
    holder = await _holder(redis, subject)
    if holder is None or holder[1] == message_id:
        return False
    return not await _run_over(runs, subject, holder[0])


async def _claim(
    redis: Any, runs: Runs, subject: str, run_id: str, message_id: str
) -> bool:
    """Make *run_id* the engineer's current run.  ``False``: another run has it.

    Called by the run's own producer, so a claim always names a run that
    exists.  A claim whose run ended without freeing it - its process died -
    is taken over.
    """
    key = _current(subject)
    claim = f"{run_id} {message_id}"
    lifetime = get_settings().run_max_lifetime
    if await redis.set(key, claim, nx=True, ex=lifetime):
        return True
    held = text(await redis.get(key))
    if held is None:  # released a moment ago: try once more
        if await redis.set(key, claim, nx=True, ex=lifetime):
            return True
        held = text(await redis.get(key))
    if held == claim:
        return True
    if held is not None and await _run_over(runs, subject, held.partition(" ")[0]):
        # Only while the stale claim still holds: a concurrent start wins once.
        if await _compare(redis, "SET", key, claim, "IFEQ", held, "EX", lifetime):
            return True
        if not _compares and await redis.eval(_SWAP, 1, key, held, claim, lifetime):
            return True
    return False


async def _release(redis: Any, subject: str, run_id: str) -> None:
    key = _current(subject)
    if _compares:
        held = text(await redis.get(key))
        if held is None or not held.startswith(f"{run_id} "):
            return
        await _compare(redis, "DELEX", key, "IFEQ", held)
    if not _compares:
        await redis.eval(_FREE, 1, key, run_id)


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
    run: RunWriter,
    request: RunRequest,
    *,
    body: TriageRequest,
    subject: str,
    redis: Any,
    runs: Runs,
    limits: RateLimitBackend,
) -> None:
    """The producer of one run: claim the slot, choose the planner, run it.

    It runs once per run: a retried start has the same message ID, finds
    the same run, and starts no second producer.  So there is no second
    claim and no second budget slot.
    """
    message_id = request.message.id
    if not await _claim(redis, runs, subject, run.run_id, message_id):
        run.reject("A triage run is already active")
        return
    await redis.set(_last(subject), run.run_id, ex=get_settings().run_max_lifetime)
    try:
        planner, note = await _choose_planner(limits)
        await run.custom("planner", {"name": planner.name})
        await run_planner(planner, body, run, note)
    finally:
        await _release(redis, subject, run.run_id)


@router.post(
    "/triage/runs",
    status_code=202,
    # In this order: a signed-out caller gets 401 before the quota counts it.
    dependencies=[Depends(subject_of), Depends(require_streams), Depends(run_quota)],
)
async def start(
    body: TriageRequest,
    runs: RunsDep,
    limits: RateLimitBackendDep,
    redis: AsyncRedisDep,
    subject: str = Depends(subject_of),
) -> dict[str, str]:
    message_id = body.message_id or uuid.uuid4().hex
    # A look at the slot, so a busy start gets 409 and creates no run.  The
    # producer's claim is what holds: see _busy().
    if await _busy(redis, runs, subject, message_id):
        raise HTTPException(409, "A triage run is already active")

    produce = partial(
        _triage, body=body, subject=subject, redis=redis, runs=runs, limits=limits
    )
    message = Message(id=message_id, content=body.prompt)
    sent = await runs.send(produce, message, thread_id=_thread(subject))
    return {"run_id": sent.run_id}


@router.get("/triage/runs/active")
async def active(
    redis: AsyncRedisDep, runs: RunsDep, subject: str = Depends(subject_of)
) -> dict[str, str | None]:
    """The engineer's run in progress, and their most recent run.

    ``last_run_id`` names a run that Redis still holds: the active one, or
    one that ended less than ``REDIS_RUN_DONE_TTL`` seconds ago.
    """
    holder = await _holder(redis, subject)
    running = holder is not None and not await _run_over(runs, subject, holder[0])
    last = text(await redis.get(_last(subject)))
    if last and await runs.get_run(last, thread_id=_thread(subject)) is None:
        last = None  # it has expired
    return {"run_id": holder[0] if holder and running else None, "last_run_id": last}


def text(value: Any) -> str | None:
    """A reply value as text; the SDK's pool returns bytes."""
    if value is None:
        return None
    return value.decode() if isinstance(value, bytes) else str(value)


@router.get("/runs/{run_id}/events")
async def events(
    run_id: str,
    request: Request,
    runs: RunsDep,
    subject: str = Depends(subject_of),
) -> Response:
    # Never behind cache(): the run is private to one engineer.  subject_of
    # is the access check.  The thread comes from the session, so another
    # engineer's run ID gets a 404.  The response ends when the session does,
    # and the reconnect runs subject_of again.
    return await runs.sse(
        run_id,
        thread_id=_thread(subject),
        request=request,
        deadline=session_expiry(request),  # sse() reads the cursor itself
    )


@router.post("/runs/{run_id}/cancel", status_code=204)
async def cancel(
    run_id: str,
    runs: RunsDep,
    redis: AsyncRedisDep,
    subject: str = Depends(subject_of),
) -> Response:
    try:
        await runs.cancel(run_id, thread_id=_thread(subject))
    except RunNotCancelable:
        pass  # it already ended: nothing to stop
    await _release(redis, subject, run_id)
    return Response(status_code=204)
