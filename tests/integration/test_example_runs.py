"""The incident triage example's current-run claim, against real Redis.

The SDK keeps only each task; the example keeps a pointer to each engineer's
current task.  These tests check that the claim refuses a second run, takes
over one that ended or whose task is gone, and is not fooled by writes after
a run's end.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from fastapi import HTTPException

from examples.incident_triage_app.runs import (
    _claim,
    _context,
    _current,
    _release,
    _run_over,
)
from redis_fastapi import (
    Message,
    Part,
    RedisStreams,
    TaskEnded,
    TaskRequest,
    Tasks,
    TaskState,
    TaskWriter,
)
from tests.conftest import requires_redis

pytestmark = [pytest.mark.integration, requires_redis]

Case = tuple[Tasks, Any]
SUBJECT = "alex"
CONTEXT = _context(SUBJECT)
# Well-formed task IDs that name no task.
GONE_A = f"{CONTEXT}-{'a' * 32}"
GONE_B = f"{CONTEXT}-{'b' * 32}"


@pytest.fixture()
async def case(stream_case: tuple[RedisStreams, Any, str]) -> AsyncIterator[Case]:
    streams, client, _ = stream_case
    tasks = Tasks(streams, lambda: client)
    try:
        yield tasks, client
    finally:
        await tasks.aclose()


async def start(tasks: Tasks, message_id: str, *, hold: bool) -> str:
    """Start a run and return its task ID.

    With *hold* the producer works until it is cancelled.  Without it the
    producer returns at once, and the run is over when this returns.
    """

    async def produce(task: TaskWriter, request: TaskRequest) -> None:
        if hold:
            await asyncio.Event().wait()

    message = Message(message_id=message_id, parts=[Part(text="Why?")])
    sent = await tasks.send(produce, message, context_id=CONTEXT)
    if not hold:
        async for _ in await tasks.events(sent.task_id):
            pass
    return sent.task_id


async def test_a_retried_claim_finds_its_own(case: Case) -> None:
    tasks, client = case
    await _claim(client, tasks, SUBJECT, GONE_A)
    await _claim(client, tasks, SUBJECT, GONE_A)
    assert await client.get(_current(SUBJECT)) == GONE_A


async def test_a_running_run_keeps_its_claim(case: Case) -> None:
    tasks, client = case
    running = await start(tasks, "m1", hold=True)
    await _claim(client, tasks, SUBJECT, running)
    second = await start(tasks, "m2", hold=True)
    with pytest.raises(HTTPException) as refused:
        await _claim(client, tasks, SUBJECT, second)
    assert refused.value.status_code == 409
    assert await client.get(_current(SUBJECT)) == running


async def test_a_claim_whose_run_is_gone_is_taken_over(case: Case) -> None:
    tasks, client = case
    await _claim(client, tasks, SUBJECT, GONE_A)  # its task expired, or never was
    await _claim(client, tasks, SUBJECT, GONE_B)
    assert await client.get(_current(SUBJECT)) == GONE_B


async def test_an_ended_run_hands_over_its_claim(case: Case) -> None:
    tasks, client = case
    ended = await start(tasks, "m1", hold=False)
    await _claim(client, tasks, SUBJECT, ended)  # its process died before releasing
    await _claim(client, tasks, SUBJECT, GONE_B)
    assert await client.get(_current(SUBJECT)) == GONE_B


async def test_writes_after_the_end_do_not_revive_a_run(case: Case) -> None:
    tasks, client = case
    cancelled = asyncio.Event()
    refused = asyncio.Event()

    async def produce(task: TaskWriter, request: TaskRequest) -> None:
        await cancelled.wait()
        try:
            await task.artifact("answer", [Part(text="late")])
        except TaskEnded:
            refused.set()
            raise

    message = Message(message_id="m1", parts=[Part(text="Why?")])
    sent = await tasks.send(produce, message, context_id=CONTEXT)
    # Another process cancels: this one's producer is not told at once.
    await Tasks(RedisStreams(lambda: client), lambda: client).cancel(sent.task_id)
    cancelled.set()
    await asyncio.wait_for(refused.wait(), 5)
    assert await _run_over(tasks, SUBJECT, sent.task_id)
    events = [event async for event in await tasks.events(sent.task_id)]
    assert events[-1].status_update is not None
    assert events[-1].status_update.status.state is TaskState.CANCELED
    assert all(event.artifact_update is None for event in events)


async def test_release_frees_only_its_own_claim(case: Case) -> None:
    tasks, client = case
    await _claim(client, tasks, SUBJECT, GONE_A)
    await _release(client, SUBJECT, GONE_B)
    assert await client.get(_current(SUBJECT)) == GONE_A
    await _release(client, SUBJECT, GONE_A)
    assert await client.get(_current(SUBJECT)) is None
