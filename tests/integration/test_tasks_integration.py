"""Integration tests for agent tasks against a real Redis server.

Most tests drive a ``Tasks`` object on a real async client, with no HTTP
server between: a second ``Tasks`` on its own client stands for a second
process.  ``SSEReader`` runs a ``Tasks.sse()`` response on the test's loop,
so a test can act while the response is open.  A few tests go through a
FastAPI app and its lifespan.

Every test runs with a heartbeat of one second and a silence timeout of
three, the shortest the settings allow.  Tests that must wait out a
heartbeat or the silence timeout are few, and say so.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from typing import Any

import pytest
import redis as sync_redis
import redis.asyncio as async_redis
from fastapi import FastAPI, Request, WebSocket
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import NoPermissionError
from starlette.websockets import WebSocketDisconnect

from redis_fastapi import (
    FastAPIRedis,
    RedisStreams,
    SendResult,
    StreamCapacityExceeded,
    StreamCursorAhead,
    StreamInvalidCursor,
    StreamStoreError,
    TaskInvalidId,
    TaskMessageConflict,
    TaskNotCancelable,
    TaskNotFound,
    TaskNotInterrupted,
    TaskRequest,
    Tasks,
    TasksDep,
    TaskWriter,
)
from redis_fastapi.a2a import Artifact as A2AArtifact
from redis_fastapi.a2a import (
    Message,
    Part,
    Role,
    StreamResponse,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
)
from redis_fastapi.task_backend import EVENT_PING, context_of
from tests.conftest import REDIS_URL, about, aexpire_now, requires_redis
from tests.stream_support import (
    command_calls,
    parse_sse,
    redis_version,
    stream_client,
)
from tests.task_support import (
    SSEReader,
    change_state,
    cut_off,
    data_of,
    keys_of,
    message_key,
    producer_ended,
    response_of,
    settled,
    shutdown_grace,
    start_again,
    tap_change,
    user_message,
    write_ping,
)

pytestmark = [pytest.mark.integration, requires_redis]

_LOST = {"redisFastapi": {"lost": True}}
Entry = tuple[str, dict[str, str]]
Process = Callable[..., tuple[Tasks, Any]]


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def prefix(settings_env: Callable[..., None]) -> str:
    """A key prefix of this test's own, with the shortest timeouts allowed."""
    name = f"tasks-test-{uuid.uuid4().hex[:12]}"
    settings_env(prefix=name, stream_heartbeat_interval=1, task_silence_timeout=3)
    return name


@pytest.fixture()
async def process(prefix: str) -> AsyncIterator[Process]:
    """Make a ``Tasks`` on its own client: one process, as Redis sees it.

    Stops every producer and removes the test's keys afterwards.
    """
    made: list[tuple[Tasks, Any]] = []

    def make(client: Any = None) -> tuple[Tasks, Any]:
        client = client or stream_client()
        tasks = Tasks(RedisStreams(lambda: client), lambda: client)
        made.append((tasks, client))
        return tasks, client

    yield make
    for tasks, _ in made:
        await tasks.aclose()
    cleaner = stream_client()
    try:
        async for key in cleaner.scan_iter(match=f"{prefix}:*"):
            await cleaner.delete(key)
    finally:
        await cleaner.aclose()
        for _, client in made:
            await client.aclose()


@pytest.fixture()
def first(process: Process) -> tuple[Tasks, Any]:
    return process()


@pytest.fixture()
def tasks(first: tuple[Tasks, Any]) -> Tasks:
    return first[0]


@pytest.fixture()
def client(first: tuple[Tasks, Any]) -> Any:
    """The client under ``tasks``.  Replies are text."""
    return first[1]


# ---------------------------------------------------------------------------
# Producers
# ---------------------------------------------------------------------------


async def hello(task: TaskWriter, request: TaskRequest) -> None:
    await task.artifact("answer", [Part(text="hello")])


async def ask(task: TaskWriter, request: TaskRequest) -> None:
    task.require_input([Part(text="Which region?")])


class Counted:
    """A producer that records each run, then answers as ``hello`` does.

    For a send that must start nothing: ``requests`` stays empty.
    """

    def __init__(self) -> None:
        self.requests: list[TaskRequest] = []

    async def __call__(self, task: TaskWriter, request: TaskRequest) -> None:
        self.requests.append(request)
        await hello(task, request)


class Held:
    """A producer that waits until the test lets it go.

    Attributes:
        started: Set when the producer runs.
        release: Set it to let the producer go on.
        cancelled: Set when the producer is cancelled.
        writers: The ``TaskWriter`` of every run.
        requests: The ``TaskRequest`` of every run.
    """

    def __init__(
        self,
        then: Callable[[TaskWriter], Awaitable[None]] | None = None,
        on_cancel: Callable[[TaskWriter], Awaitable[None]] | None = None,
    ) -> None:
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.writers: list[TaskWriter] = []
        self.requests: list[TaskRequest] = []
        self._then = then
        self._on_cancel = on_cancel

    async def __call__(self, task: TaskWriter, request: TaskRequest) -> None:
        self.writers.append(task)
        self.requests.append(request)
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            if self._on_cancel is not None:
                await self._on_cancel(task)
            raise
        if self._then is not None:
            await self._then(task)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def entries(client: Any, task_id: str, *, pings: bool = False) -> list[Entry]:
    """The task's stream entries.  Pings are left out unless asked for."""
    raw = await client.xrange(keys_of(task_id)[0])
    return [e for e in raw if pings or e[1]["event"] != EVENT_PING]


def kinds(raw: list[Entry]) -> list[str]:
    """Each entry as its state, or its event name when it has no state."""
    return [
        fields["state"].removeprefix("TASK_STATE_")
        if "state" in fields
        else fields["event"]
        for _, fields in raw
    ]


async def stored(client: Any, task_id: str) -> dict[str, str]:
    """The task's status hash."""
    fields: dict[str, str] = await client.hgetall(keys_of(task_id)[1])
    return fields


async def stored_state(client: Any, task_id: str) -> str | None:
    state = (await stored(client, task_id)).get("state")
    return state.removeprefix("TASK_STATE_") if state else None


async def read_all(
    tasks: Tasks, task_id: str, timeout: float = 5.0, **options: Any
) -> list[StreamResponse]:
    """Every event of ``tasks.events()``, read to its end."""

    async def run() -> list[StreamResponse]:
        return [event async for event in await tasks.events(task_id, **options)]

    return await asyncio.wait_for(run(), timeout)


def states(events: list[StreamResponse]) -> list[str]:
    return [
        event.status_update.status.state.name
        for event in events
        if event.status_update is not None
    ]


async def no_reader_left(
    tasks: Tasks, task_id: str, settings_env: Callable[..., None]
) -> None:
    """Check that *tasks* holds no reader slot.  The task must have ended.

    With room for one reader, a new read works only when no slot is taken.
    """
    settings_env(stream_max_readers=1)
    await read_all(tasks, task_id)


async def interrupted(
    tasks: Tasks, context_id: str = "chat-1", producer: Any = ask
) -> SendResult:
    """Start a task and wait until it asks for input."""
    result = await tasks.send(producer, user_message("hi"), context_id=context_id)
    await read_all(tasks, result.task_id, stop_at_interrupt=True)
    await settled(tasks)
    return result


async def completed(tasks: Tasks, context_id: str = "chat-1") -> SendResult:
    """Run a task to its end."""
    result = await tasks.send(hello, user_message("hi"), context_id=context_id)
    await read_all(tasks, result.task_id)
    await settled(tasks)
    return result


@contextmanager
def commands(*clients: Any) -> Iterator[dict[str, Any]]:
    """Record the commands *clients* send, and fail them while ``down`` is set.

    Yields ``{"sent": [...], "down": False}``.  A pipeline's commands are not
    recorded, but no pipeline can be made while ``down`` is set.
    """
    control: dict[str, Any] = {"sent": [], "down": False}

    def wrap(original: Any) -> Any:
        async def execute_command(*args: Any, **options: Any) -> Any:
            if control["down"]:
                raise RedisConnectionError("Redis is down")
            control["sent"].append(str(args[0]).upper())
            return await original(*args, **options)

        return execute_command

    def wrap_pipeline(original: Any) -> Any:
        def pipeline(*args: Any, **options: Any) -> Any:
            if control["down"]:
                raise RedisConnectionError("Redis is down")
            return original(*args, **options)

        return pipeline

    for client in clients:
        client.execute_command = wrap(client.execute_command)
        client.pipeline = wrap_pipeline(client.pipeline)
    try:
        yield control
    finally:
        for client in clients:
            del client.execute_command
            del client.pipeline


# ---------------------------------------------------------------------------
# Send
# ---------------------------------------------------------------------------


class TestSend:
    async def test_a_new_task_is_created_and_runs_one_producer(
        self, tasks: Tasks, client: Any, prefix: str
    ) -> None:
        runs: list[TaskRequest] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            runs.append(request)
            await hello(task, request)

        message = user_message("Why is checkout slow?")
        result = await tasks.send(producer, message, context_id="chat-1")
        events = await read_all(tasks, result.task_id)

        assert result == SendResult(result.task_id, "chat-1", True)
        assert context_of(result.task_id) == "chat-1"
        assert len(runs) == 1
        assert runs[0].continuation is False
        assert runs[0].message.text() == "Why is checkout slow?"

        raw = await entries(client, result.task_id)
        assert [fields["event"] for _, fields in raw] == [
            "task",
            "status-update",
            "artifact-update",
            "status-update",
        ]
        assert kinds(raw) == ["task", "WORKING", "artifact-update", "COMPLETED"]
        # Every entry is one A2A StreamResponse, with the task's IDs in it.
        assert [list(data_of(entry)) for entry in raw] == [
            ["task"],
            ["statusUpdate"],
            ["artifactUpdate"],
            ["statusUpdate"],
        ]
        submitted = events[0].task
        assert submitted is not None
        assert (submitted.id, submitted.context_id) == (result.task_id, "chat-1")
        assert submitted.status.state is TaskState.SUBMITTED
        assert submitted.history == [
            message.model_copy(
                update={"task_id": result.task_id, "context_id": "chat-1"}
            )
        ]
        for event in events[1:]:
            update = event.status_update or event.artifact_update
            assert update is not None
            assert (update.task_id, update.context_id) == (result.task_id, "chat-1")

        status = await stored(client, result.task_id)
        assert set(status) == {"state", "status", "owner"}
        assert status["state"] == "TASK_STATE_COMPLETED"
        assert json.loads(status["status"])["state"] == "TASK_STATE_COMPLETED"
        claim = await client.get(message_key("chat-1", message.message_id))
        assert claim == f"{result.task_id} {status['owner']}"
        assert keys_of(result.task_id)[0] == (
            f"{prefix}:a2a:{{chat-1}}:task:{result.task_id}"
        )

    @pytest.mark.parametrize("when", ["working", "ended"])
    async def test_a_retried_send_finds_the_task_and_starts_nothing(
        self, when: str, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        message = user_message()
        result = await tasks.send(held, message, context_id="chat-1")
        await held.started.wait()
        if when == "ended":
            held.release.set()
            await read_all(tasks, result.task_id)
        before = await entries(client, result.task_id)

        extra = Counted()

        again = await tasks.send(held, message, context_id="chat-1")
        # A message may name the context, when it is the one the call passes.
        twice = await tasks.send(
            extra,
            message.model_copy(update={"context_id": "chat-1"}),
            context_id="chat-1",
        )

        assert again == SendResult(result.task_id, "chat-1", False)
        assert twice == again
        assert await entries(client, result.task_id) == before
        # The first producer still runs, when it had not ended.
        assert held.cancelled.is_set() is False
        assert held.release.is_set() is (when == "ended")
        held.release.set()
        await settled(tasks)
        assert len(held.requests) == 1
        assert extra.requests == []

    async def test_the_same_message_id_in_another_context_is_another_task(
        self, tasks: Tasks
    ) -> None:
        message = user_message()

        one = await tasks.send(hello, message, context_id="chat-1")
        two = await tasks.send(hello, message, context_id="chat-2")

        assert two.created
        assert two.task_id != one.task_id

    async def test_concurrent_sends_of_one_message_start_one_producer(
        self, tasks: Tasks, process: Process
    ) -> None:
        other, _ = process()
        held = Held()
        message = user_message()

        results = await asyncio.gather(
            *(
                t.send(held, message, context_id="chat-1")
                for t in (tasks, other, tasks, other, tasks, other)
            )
        )

        assert len({result.task_id for result in results}) == 1
        assert [result.created for result in results].count(True) == 1
        # Let every producer that started run to its end, then count them.
        await asyncio.wait_for(held.started.wait(), 3)
        held.release.set()
        events = await read_all(tasks, results[0].task_id)
        await settled(tasks)
        await settled(other)
        assert len(held.requests) == 1
        assert states(events) == ["WORKING", "COMPLETED"]

    async def test_a_lost_reply_still_counts_as_created(
        self, tasks: Tasks, client: Any
    ) -> None:
        runs: list[TaskRequest] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            runs.append(request)

        with tap_change(client, "send_new", lose=1) as tap:
            result = await tasks.send(producer, user_message(), context_id="chat-1")
        await read_all(tasks, result.task_id)

        assert len(tap.calls) == 2  # the SDK retried
        assert result.created
        assert len(runs) == 1
        assert kinds(await entries(client, result.task_id)) == [
            "task",
            "WORKING",
            "COMPLETED",
        ]

    async def test_a_lost_reply_of_a_continuation_still_counts_as_created(
        self, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks)

        with tap_change(client, "send_continue", lose=1) as tap:
            result = await tasks.send(hello, user_message(), task_id=waiting.task_id)
        await read_all(tasks, result.task_id)

        assert len(tap.calls) == 2
        assert result.created
        assert kinds(await entries(client, result.task_id))[3:] == [
            "message",
            "WORKING",
            "artifact-update",
            "COMPLETED",
        ]

    async def test_a_send_that_never_gets_its_reply_leaves_a_failed_task(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Redis holds the task, and the SDK cannot tell: it must not leave a
        # working task that no producer will ever end.
        message = user_message()
        never = Counted()

        with tap_change(client, "send_new", lose=3):
            with pytest.raises(StreamStoreError):
                await tasks.send(never, message, context_id="chat-1")

        await settled(tasks)
        assert never.requests == []
        claim = await client.get(message_key("chat-1", message.message_id))
        task_id = claim.split(" ")[0]
        assert kinds(await entries(client, task_id)) == ["task", "WORKING", "FAILED"]
        task = await tasks.get_task(task_id)
        assert task is not None
        assert task.status.state is TaskState.FAILED
        last = (await read_all(tasks, task_id))[-1].status_update
        assert last is not None
        assert last.metadata == {"redisFastapi": {"code": "start_failed"}}
        # The client's own retry finds that task, and starts nothing.
        assert await tasks.send(never, message, context_id="chat-1") == SendResult(
            task_id, "chat-1", False
        )
        await settled(tasks)
        assert never.requests == []


# ---------------------------------------------------------------------------
# Continue
# ---------------------------------------------------------------------------


class TestContinue:
    async def test_a_task_with_no_lifetime_left_is_not_continued(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The send reads the stream's TTL before it writes.  Without one it
        # cannot date the message key, so it must stop with nothing written.
        waiting = await interrupted(tasks)
        stream, _ = keys_of(waiting.task_id)
        await client.persist(stream)
        before = await entries(client, waiting.task_id)

        with pytest.raises(TaskNotFound):
            await tasks.send(hello, user_message("eu"), task_id=waiting.task_id)

        assert await entries(client, waiting.task_id) == before
        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"

    async def test_a_message_to_a_waiting_task_starts_a_new_producer(
        self, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks)
        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"
        first_owner = (await stored(client, waiting.task_id))["owner"]
        held = Held(then=lambda task: task.artifact("answer", [Part(text="eu-1")]))
        reply = user_message("eu")

        result = await tasks.send(held, reply, task_id=waiting.task_id)
        await held.started.wait()

        assert result == SendResult(waiting.task_id, "chat-1", True)
        working = await stored(client, waiting.task_id)
        assert working["state"] == "TASK_STATE_WORKING"
        assert working["owner"] not in ("", first_owner)
        (request,) = held.requests
        assert request.continuation is True
        assert request.message.text() == "eu"
        assert request.message.task_id == waiting.task_id
        assert request.message.context_id == "chat-1"

        held.release.set()
        events = await read_all(tasks, waiting.task_id)
        assert kinds(await entries(client, waiting.task_id)) == [
            "task",
            "WORKING",
            "INPUT_REQUIRED",
            "message",
            "WORKING",
            "artifact-update",
            "COMPLETED",
        ]
        assert events[3].message == request.message
        assert events[3].message is not None
        assert events[3].message.role is Role.USER

    async def test_auth_required_is_continued_the_same_way(
        self, tasks: Tasks, client: Any
    ) -> None:
        async def login(task: TaskWriter, request: TaskRequest) -> None:
            task.require_auth([Part(text="Sign in.")])

        waiting = await interrupted(tasks, producer=login)
        assert await stored_state(client, waiting.task_id) == "AUTH_REQUIRED"

        result = await tasks.send(hello, user_message(), task_id=waiting.task_id)
        await read_all(tasks, waiting.task_id)

        assert result.created
        assert await stored_state(client, waiting.task_id) == "COMPLETED"

    async def test_a_retried_continuation_starts_nothing(
        self, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks)
        held = Held()
        reply = user_message("eu")
        await tasks.send(held, reply, task_id=waiting.task_id)
        await held.started.wait()
        before = await entries(client, waiting.task_id)

        again = await tasks.send(held, reply, task_id=waiting.task_id)

        assert again == SendResult(waiting.task_id, "chat-1", False)
        assert len(held.requests) == 1
        assert await entries(client, waiting.task_id) == before

    async def test_a_message_to_a_working_task_is_refused(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        before = await entries(client, result.task_id)
        reply = user_message()
        extra = Counted()

        with pytest.raises(TaskNotInterrupted) as caught:
            await tasks.send(extra, reply, task_id=result.task_id)

        assert caught.value.status_code == 409
        assert await entries(client, result.task_id) == before
        # The refused message took nothing: it can be sent again later.
        assert not await client.exists(message_key("chat-1", reply.message_id))
        # The first producer still runs, and no other started.
        assert not held.cancelled.is_set()
        held.release.set()
        await settled(tasks)
        assert (len(held.requests), extra.requests) == (1, [])
        assert await stored_state(client, result.task_id) == "COMPLETED"

    @pytest.mark.parametrize("end", ["completed", "canceled"])
    async def test_a_message_to_an_ended_task_is_refused(
        self, end: str, tasks: Tasks, client: Any
    ) -> None:
        if end == "completed":
            result = await completed(tasks)
        else:
            result = await interrupted(tasks)
            await tasks.cancel(result.task_id)
        before = await entries(client, result.task_id)
        extra = Counted()

        with pytest.raises(TaskNotInterrupted):
            await tasks.send(extra, user_message(), task_id=result.task_id)

        await settled(tasks)
        assert extra.requests == []
        assert await entries(client, result.task_id) == before

    async def test_a_message_to_an_unknown_task_is_not_found(
        self, tasks: Tasks, client: Any, prefix: str
    ) -> None:
        unknown = f"chat-1-{uuid.uuid4().hex}"
        extra = Counted()

        with pytest.raises(TaskNotFound) as caught:
            await tasks.send(extra, user_message(), task_id=unknown)

        assert caught.value.status_code == 404
        await settled(tasks)
        assert extra.requests == []
        assert [key async for key in client.scan_iter(match=f"{prefix}:*")] == []

    async def test_a_message_id_of_another_task_is_a_conflict(
        self, tasks: Tasks, client: Any
    ) -> None:
        taken = user_message()
        other = await tasks.send(hello, taken, context_id="chat-1")
        await read_all(tasks, other.task_id)
        waiting = await interrupted(tasks)
        before = await entries(client, waiting.task_id)
        extra = Counted()

        with pytest.raises(TaskMessageConflict) as caught:
            await tasks.send(
                extra,
                Message(message_id=taken.message_id, parts=[Part(text="hi")]),
                task_id=waiting.task_id,
            )

        assert caught.value.status_code == 409
        await settled(tasks)
        assert extra.requests == []
        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"
        assert await entries(client, waiting.task_id) == before

    async def test_ids_that_disagree_with_the_call_are_a_422(
        self, tasks: Tasks, client: Any
    ) -> None:
        other = await completed(tasks)
        waiting = await interrupted(tasks)
        before = await entries(client, waiting.task_id)

        for wrong in (
            user_message(task_id=other.task_id),
            user_message(context_id="chat-2"),
        ):
            with pytest.raises(TaskInvalidId) as caught:
                await tasks.send(hello, wrong, task_id=waiting.task_id)
            assert caught.value.status_code == 422
        with pytest.raises(TaskInvalidId):  # only the SDK chooses a task ID
            await tasks.send(
                hello, user_message(task_id=waiting.task_id), context_id="chat-1"
            )

        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"
        assert await entries(client, waiting.task_id) == before

    async def test_racing_continuations_start_one_producer(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        other, _ = process()
        waiting = await interrupted(tasks)
        held = Held()

        outcomes = await asyncio.gather(
            *(
                t.send(held, user_message(f"answer {n}"), task_id=waiting.task_id)
                for n, t in enumerate((tasks, other, tasks, other))
            ),
            return_exceptions=True,
        )

        started = [o for o in outcomes if isinstance(o, SendResult)]
        refused = [o for o in outcomes if isinstance(o, TaskNotInterrupted)]
        assert (len(started), len(refused)) == (1, 3)
        assert started[0].created
        await asyncio.wait_for(held.started.wait(), 3)
        assert kinds(await entries(client, waiting.task_id))[3:] == [
            "message",
            "WORKING",
        ]
        # Let every producer that started run to its end, then count them.
        held.release.set()
        await settled(tasks)
        await settled(other)
        assert len(held.requests) == 1
        assert kinds(await entries(client, waiting.task_id))[3:] == [
            "message",
            "WORKING",
            "COMPLETED",
        ]

    async def test_a_message_that_names_its_own_task_is_accepted(
        self, tasks: Tasks
    ) -> None:
        waiting = await interrupted(tasks)

        result = await tasks.send(
            hello,
            user_message(task_id=waiting.task_id, context_id="chat-1"),
            task_id=waiting.task_id,
            context_id="chat-1",
        )

        assert result.created


# ---------------------------------------------------------------------------
# Ownership
# ---------------------------------------------------------------------------


class TestOwnership:
    async def test_an_earlier_attempt_is_refused_after_a_continuation(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The first producer's interrupt reaches Redis, but its reply is
        # lost.  Before it retries, the user answers and a second producer
        # starts.  The retry, and any other state the first producer asks
        # for, must not touch the task.
        earlier: list[TaskWriter] = []

        async def asks(task: TaskWriter, request: TaskRequest) -> None:
            earlier.append(task)
            task.require_input([Part(text="Which region?")])

        held = Held(then=lambda task: task.artifact("answer", [Part(text="eu-1")]))
        with tap_change(client, "transition", hold_reply=1) as tap:
            result = await tasks.send(asks, user_message(), context_id="chat-1")
            await asyncio.wait_for(tap.entered.wait(), 3)
            first_owner = (await stored(client, result.task_id))["owner"]
            await tasks.send(held, user_message("eu"), task_id=result.task_id)
            await held.started.wait()
            before = await entries(client, result.task_id)
            owner = (await stored(client, result.task_id))["owner"]

            tap.release.set()
            await producer_ended(earlier[0])
            retried = [call["state"] for call in tap.calls]

        assert retried == ["TASK_STATE_INPUT_REQUIRED"] * 2
        for state in (TaskState.FAILED, TaskState.COMPLETED, TaskState.INPUT_REQUIRED):
            change = await change_state(tasks, result.task_id, state, owner=first_owner)
            assert (change.result, change.state) == ("not_owner", "TASK_STATE_WORKING")

        # The new producer's task is untouched, and still its own.
        assert await entries(client, result.task_id) == before
        assert await stored(client, result.task_id) == {
            **(await stored(client, result.task_id)),
            "state": "TASK_STATE_WORKING",
            "owner": owner,
        }
        assert owner not in ("", first_owner)  # the second attempt's
        assert not held.cancelled.is_set()
        held.release.set()
        await read_all(tasks, result.task_id)
        assert kinds(await entries(client, result.task_id))[-2:] == [
            "artifact-update",
            "COMPLETED",
        ]

    async def test_a_producer_that_lost_its_task_stops_within_a_heartbeat(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat.  Another attempt owns the task: the producer
        # of this one must stop, and must not end the task as CANCELED.
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        # What a continuation stores: the new owner, and the lease in its name.
        await client.hset(
            keys_of(result.task_id)[1],
            mapping={"owner": "another-attempt", "alive": "another-attempt"},
        )
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        await settled(tasks)

        assert kinds(await entries(client, result.task_id, pings=True)) == [
            "task",
            "WORKING",
        ]
        assert await stored_state(client, result.task_id) == "WORKING"


# ---------------------------------------------------------------------------
# States
# ---------------------------------------------------------------------------


class _Coded(Exception):
    code = "model_overloaded"


async def _returns(task: TaskWriter, request: TaskRequest) -> None:
    await task.message([Part(text="done")])


async def _needs_auth(task: TaskWriter, request: TaskRequest) -> None:
    task.require_auth([Part(text="Sign in.")])


async def _rejects(task: TaskWriter, request: TaskRequest) -> None:
    task.reject([Part(text="Not allowed.")])


async def _raises(task: TaskWriter, request: TaskRequest) -> None:
    raise RuntimeError("secret detail")


async def _raises_coded(task: TaskWriter, request: TaskRequest) -> None:
    raise _Coded("secret detail")


class TestStates:
    @pytest.mark.parametrize(
        ("producer", "state", "text", "metadata"),
        [
            (_returns, TaskState.COMPLETED, None, None),
            (ask, TaskState.INPUT_REQUIRED, "Which region?", None),
            (_needs_auth, TaskState.AUTH_REQUIRED, "Sign in.", None),
            (_rejects, TaskState.REJECTED, "Not allowed.", None),
            (
                _raises,
                TaskState.FAILED,
                "The agent failed.",
                {"redisFastapi": {"code": "producer_error"}},
            ),
            (
                _raises_coded,
                TaskState.FAILED,
                "The agent failed.",
                {"redisFastapi": {"code": "producer_error"}},  # masked
            ),
        ],
        ids=["return", "require_input", "require_auth", "reject", "raise", "code"],
    )
    async def test_how_the_producer_finishes_sets_the_state(
        self,
        producer: Any,
        state: TaskState,
        text: str | None,
        metadata: dict[str, Any] | None,
        tasks: Tasks,
        client: Any,
    ) -> None:
        result = await tasks.send(producer, user_message(), context_id="chat-1")
        events = await read_all(tasks, result.task_id, stop_at_interrupt=True)
        await settled(tasks)

        last = events[-1].status_update
        assert last is not None
        assert last.status.state is state
        assert last.metadata == metadata
        assert (last.status.message.text() if last.status.message else None) == text
        if last.status.message is not None:
            assert last.status.message.role is Role.AGENT
            assert last.status.message.task_id == result.task_id
        assert "secret detail" not in json.dumps(await entries(client, result.task_id))
        assert (await stored(client, result.task_id))["state"] == state.value
        task = await tasks.get_task(result.task_id)
        assert task is not None
        assert task.status == last.status
        assert states(events).count(state.name) == 1

    async def test_a_cancel_stops_the_producer_and_leaves_canceled(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        task = await tasks.cancel(result.task_id)
        await asyncio.wait_for(held.cancelled.wait(), 1)  # in this process: at once
        await settled(tasks)

        assert (task.id, task.context_id) == (result.task_id, "chat-1")
        assert task.status.state is TaskState.CANCELED
        # The producer's own CANCELED found the task ended, and added nothing.
        assert kinds(await entries(client, result.task_id, pings=True)) == [
            "task",
            "WORKING",
            "CANCELED",
        ]
        assert await stored_state(client, result.task_id) == "CANCELED"

    @pytest.mark.parametrize("producer", [_returns, _rejects, _raises])
    async def test_a_terminal_state_never_changes(
        self, producer: Any, tasks: Tasks, client: Any
    ) -> None:
        result = await tasks.send(producer, user_message(), context_id="chat-1")
        await read_all(tasks, result.task_id)
        await settled(tasks)
        before = await entries(client, result.task_id)
        status = await stored(client, result.task_id)

        for state in TaskState:
            for owner in ("", status["owner"]):
                change = await change_state(tasks, result.task_id, state, owner=owner)
                assert (change.result, change.state) == ("terminal", status["state"])
        with pytest.raises(TaskNotCancelable):
            await tasks.cancel(result.task_id)
        with pytest.raises(TaskNotInterrupted):
            await tasks.send(hello, user_message(), task_id=result.task_id)

        assert await entries(client, result.task_id) == before
        assert await stored(client, result.task_id) == status

    async def test_a_cancel_that_lands_first_beats_the_producers_end(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The producer has returned and is about to write COMPLETED.  The
        # cancel must not interrupt that write, and the write must find the
        # task already ended.
        with tap_change(client, "transition", hold_before=1) as tap:
            result = await tasks.send(_returns, user_message(), context_id="chat-1")
            await asyncio.wait_for(tap.entered.wait(), 3)

            task = await tasks.cancel(result.task_id)
            tap.release.set()
            await settled(tasks)
            asked = [call["state"] for call in tap.calls]

        assert task.status.state is TaskState.CANCELED
        assert asked == ["TASK_STATE_COMPLETED", "TASK_STATE_CANCELED"]
        assert kinds(await entries(client, result.task_id)) == [
            "task",
            "WORKING",
            "message",
            "CANCELED",
        ]
        assert await stored_state(client, result.task_id) == "CANCELED"

    async def test_racing_ends_leave_exactly_one(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        other, _ = process()
        results = [
            await tasks.send(_returns, user_message(), context_id=f"chat-{n}")
            for n in range(12)
        ]

        cancels = await asyncio.gather(
            *(
                (tasks if n % 2 else other).cancel(result.task_id)
                for n, result in enumerate(results)
            ),
            return_exceptions=True,
        )
        await settled(tasks)

        for result, cancel in zip(results, cancels, strict=True):
            ends = [
                kind
                for kind in kinds(await entries(client, result.task_id))
                if kind in ("COMPLETED", "CANCELED", "FAILED", "REJECTED")
            ]
            assert len(ends) == 1
            assert await stored_state(client, result.task_id) == ends[0]
            if isinstance(cancel, Task):
                assert ends == ["CANCELED"]
            else:
                assert isinstance(cancel, TaskNotCancelable)
                assert ends == ["COMPLETED"]
            assert kinds(await entries(client, result.task_id))[-1] == ends[0]


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------


class TestCancel:
    @pytest.mark.parametrize("end", ["completed", "canceled", "failed"])
    async def test_a_terminal_task_is_not_cancelable_and_gets_no_entry(
        self, end: str, tasks: Tasks, client: Any
    ) -> None:
        if end == "completed":
            result = await completed(tasks)
        elif end == "failed":
            result = await tasks.send(_raises, user_message(), context_id="chat-1")
            await read_all(tasks, result.task_id)
        else:
            result = await interrupted(tasks)
            await tasks.cancel(result.task_id)
        before = await entries(client, result.task_id, pings=True)
        status = await stored(client, result.task_id)

        with pytest.raises(TaskNotCancelable) as caught:
            await tasks.cancel(result.task_id)

        assert caught.value.status_code == 409
        assert await entries(client, result.task_id, pings=True) == before
        assert await stored(client, result.task_id) == status

    async def test_an_unknown_task_is_not_found(self, tasks: Tasks) -> None:
        with pytest.raises(TaskNotFound):
            await tasks.cancel(f"chat-1-{uuid.uuid4().hex}")

    @pytest.mark.parametrize("producer", [ask, _needs_auth])
    async def test_an_interrupted_task_is_canceled_and_its_readers_end(
        self, producer: Any, tasks: Tasks, client: Any
    ) -> None:
        result = await interrupted(tasks, producer=producer)
        reader = await SSEReader.open(tasks, result.task_id)
        await reader.until(producer is ask and "INPUT_REQUIRED" or "AUTH_REQUIRED")

        task = await tasks.cancel(result.task_id)
        await reader.finished(2)

        assert task.status.state is TaskState.CANCELED
        assert task == Task(id=result.task_id, context_id="chat-1", status=task.status)
        assert reader.states()[-1] == "CANCELED"
        assert await stored_state(client, result.task_id) == "CANCELED"
        assert json.loads((await stored(client, result.task_id))["status"]) == (
            json.loads(task.status.to_json())
        )
        with pytest.raises(TaskNotInterrupted):
            await tasks.send(hello, user_message(), task_id=result.task_id)

    async def test_racing_cancels_add_one_entry(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        other, _ = process()
        waiting = await interrupted(tasks)

        outcomes = await asyncio.gather(
            *(t.cancel(waiting.task_id) for t in (tasks, other, tasks, other)),
            return_exceptions=True,
        )

        assert [type(o) for o in outcomes].count(Task) == 1
        assert [type(o) for o in outcomes].count(TaskNotCancelable) == 3
        assert kinds(await entries(client, waiting.task_id)) == [
            "task",
            "WORKING",
            "INPUT_REQUIRED",
            "CANCELED",
        ]

    async def test_a_write_after_a_cancel_from_another_process_reaches_no_reader(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        # A write checks nothing, so one that comes before the producer's
        # next status check lands after the terminal state.  No reader goes
        # that far, and the task stays cancelled.
        other, _ = process()
        held = Held(then=lambda task: task.artifact("answer", [Part(text="late")]))
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        await other.cancel(result.task_id)
        held.release.set()  # before the producer's next status check
        await settled(tasks)

        assert kinds(await entries(client, result.task_id, pings=True)) == [
            "task",
            "WORKING",
            "CANCELED",
            "artifact-update",
        ]
        events = await read_all(tasks, result.task_id)
        assert states(events) == ["WORKING", "CANCELED"]
        assert all(event.artifact_update is None for event in events)
        task = await tasks.get_task(result.task_id, include_artifacts=True)
        assert task is not None and task.status.state is TaskState.CANCELED
        assert not task.artifacts
        assert await stored_state(client, result.task_id) == "CANCELED"

    async def test_a_cancel_from_another_process_stops_the_producer_in_a_heartbeat(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        # Waits one heartbeat.
        other, _ = process()
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        began = time.monotonic()
        await other.cancel(result.task_id)
        assert not held.cancelled.is_set()  # nothing in this process told it
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        waited = time.monotonic() - began
        await settled(tasks)

        # Within about one heartbeat.  The bound is loose, so a stalled CI
        # runner does not fail it; the wait_for above is the hard limit.
        assert waited < 2.5
        raw = kinds(await entries(client, result.task_id, pings=True))
        assert raw[-1] == "CANCELED"
        assert raw.count("CANCELED") == 1
        assert await stored_state(client, result.task_id) == "CANCELED"

    async def test_a_cancel_retried_after_a_lost_reply_succeeds(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        with tap_change(client, "transition", lose=1) as tap:
            task = await tasks.cancel(result.task_id)
            cancels = len(tap.calls)
        await asyncio.wait_for(held.cancelled.wait(), 1)
        await settled(tasks)

        assert cancels == 2
        assert task.status.state is TaskState.CANCELED
        assert kinds(await entries(client, result.task_id, pings=True)) == [
            "task",
            "WORKING",
            "CANCELED",
        ]
        with pytest.raises(TaskNotCancelable):
            await tasks.cancel(result.task_id)

    async def test_a_retried_cancel_does_not_claim_another_callers_cancel(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The first try fails before it reaches Redis, and the task is
        # completed by then: the retry must say so.
        result = await completed(tasks)

        with tap_change(client, "transition", lose=1):
            with pytest.raises(TaskNotCancelable):
                await tasks.cancel(result.task_id)


# ---------------------------------------------------------------------------
# Retried writes
# ---------------------------------------------------------------------------


class TestRetriedWrites:
    @pytest.mark.parametrize(
        ("producer", "state"),
        [(_returns, "COMPLETED"), (ask, "INPUT_REQUIRED"), (_raises, "FAILED")],
        ids=["end", "interrupt", "failure"],
    )
    async def test_a_retried_end_or_interrupt_adds_no_second_entry(
        self, producer: Any, state: str, tasks: Tasks, client: Any
    ) -> None:
        with tap_change(client, "transition", lose=1) as tap:
            result = await tasks.send(producer, user_message(), context_id="chat-1")
            await settled(tasks)
            asked = [call["state"] for call in tap.calls]

        assert asked == [f"TASK_STATE_{state}"] * 2
        raw = kinds(await entries(client, result.task_id, pings=True))
        assert raw.count(state) == 1
        assert raw[-1] == state
        assert await stored_state(client, result.task_id) == state

    async def test_a_status_whose_reply_is_lost_is_stored_once(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Before Redis 8.6 the write is not sent again, and the task fails.
        # From 8.6 it is, with IDMP, and the producer never sees the loss.
        again = await redis_version(client) >= (8, 6)
        caught: list[BaseException] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            try:
                await task.status([Part(text="Calling the search tool")])
            except StreamStoreError as exc:
                caught.append(exc)
                raise

        with tap_change(client, "write", lose=1) as tap:
            result = await tasks.send(producer, user_message(), context_id="chat-1")
            await settled(tasks)
            writes = len(tap.calls)

        # Before 8.6 the first is the write with IDMP, which Redis refused.
        assert (len(caught), writes) == ((0, 2) if again else (1, 2))
        assert kinds(await entries(client, result.task_id)) == [
            "task",
            "WORKING",
            "WORKING",
            "COMPLETED" if again else "FAILED",
        ]

    async def test_an_artifact_whose_reply_is_lost_is_stored_once(
        self, tasks: Tasks, client: Any
    ) -> None:
        again = await redis_version(client) >= (8, 6)
        with tap_change(client, "write", lose=1) as tap:
            result = await tasks.send(hello, user_message(), context_id="chat-1")
            await settled(tasks)
            writes = len(tap.calls)

        assert writes == 2  # sent again, or refused with IDMP and sent without
        assert kinds(await entries(client, result.task_id)) == [
            "task",
            "WORKING",
            "artifact-update",
            "COMPLETED" if again else "FAILED",
        ]

    async def test_progress_statuses_each_add_an_entry(
        self, tasks: Tasks, client: Any
    ) -> None:
        ids: list[str] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            ids.append(await task.status([Part(text="step 1")]))
            ids.append(await task.status([Part(text="step 2")]))
            ids.append(await task.artifact("answer", [Part(text="hello")]))

        result = await tasks.send(producer, user_message(), context_id="chat-1")
        await read_all(tasks, result.task_id)

        raw = await entries(client, result.task_id)
        assert kinds(raw) == [
            "task",
            "WORKING",
            "WORKING",
            "WORKING",
            "artifact-update",
            "COMPLETED",
        ]
        assert ids == [entry_id for entry_id, _ in raw[2:5]]


# ---------------------------------------------------------------------------
# TTLs
# ---------------------------------------------------------------------------


async def _ttls(client: Any, task_id: str) -> tuple[int, int]:
    """The remaining lifetime of the stream and the status hash, in ms."""
    async with client.pipeline(transaction=True) as pipe:
        for key in keys_of(task_id):
            pipe.pttl(key)
        stream, status = await pipe.execute()
    return stream, status


class TestTTLs:
    async def test_a_task_lives_for_task_max_lifetime_then_task_done_ttl(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        settings_env(task_max_lifetime=900, task_done_ttl=40)
        held = Held()
        message = user_message()
        result = await tasks.send(held, message, context_id="chat-1")
        await held.started.wait()
        stream, status = keys_of(result.task_id)
        claim = message_key("chat-1", message.message_id)

        assert about(await client.ttl(stream), 900)
        assert about(await client.ttl(status), 900)
        assert about(await client.ttl(claim), 900)

        held.release.set()
        await read_all(tasks, result.task_id)

        assert about(await client.ttl(stream), 40)
        assert about(await client.ttl(status), 40)
        assert about(await client.ttl(claim), 900)

    @pytest.mark.parametrize("end", ["return", "cancel", "interrupt-cancel"])
    async def test_the_stream_and_the_status_expire_together(
        self, end: str, tasks: Tasks, client: Any
    ) -> None:
        held = Held(then=ask if end == "interrupt-cancel" else None)  # type: ignore[arg-type]
        if end == "interrupt-cancel":
            result = await interrupted(tasks)
        else:
            result = await tasks.send(held, user_message(), context_id="chat-1")
            await held.started.wait()
        stream, status = await _ttls(client, result.task_id)
        assert 0 < stream and abs(stream - status) <= 2

        if end == "return":
            held.release.set()
            await read_all(tasks, result.task_id)
        else:
            await tasks.cancel(result.task_id)
            await settled(tasks)

        stream, status = await _ttls(client, result.task_id)
        assert about(-(-stream // 1000), 120)
        assert abs(stream - status) <= 2

    async def test_an_end_near_the_lifetime_does_not_extend_it(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        # task_done_ttl is longer than what is left of the task's lifetime.
        settings_env(task_max_lifetime=30, task_done_ttl=120)
        ended = await completed(tasks)
        waiting = await interrupted(tasks)
        await tasks.cancel(waiting.task_id)

        for result in (ended, waiting):
            stream, status = keys_of(result.task_id)
            assert about(await client.ttl(stream), 30)
            assert about(await client.ttl(status), 30)

    async def test_repeated_cancels_and_ends_do_not_extend_the_ttl(
        self, tasks: Tasks, client: Any
    ) -> None:
        result = await completed(tasks)
        stream, status = keys_of(result.task_id)
        owner = (await stored(client, result.task_id))["owner"]
        assert about(await client.ttl(stream), 120)
        # As if the task ended 110 seconds ago.
        await client.expire(stream, 10)
        await client.expire(status, 10)

        for _ in range(3):
            with pytest.raises(TaskNotCancelable):
                await tasks.cancel(result.task_id)
            for state in (TaskState.COMPLETED, TaskState.FAILED):
                await change_state(
                    tasks, result.task_id, state, owner=owner, retry=True
                )

        assert about(await client.ttl(stream), 10)
        assert about(await client.ttl(status), 10)

    async def test_an_interrupt_and_a_continuation_do_not_extend_the_lifetime(
        self, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks)
        stream, status = keys_of(waiting.task_id)
        assert about(await client.ttl(stream), 3600)
        # As if the task has waited for most of its lifetime.
        await client.expire(stream, 50)
        await client.expire(status, 50)
        held = Held()
        reply = user_message("eu")

        await tasks.send(held, reply, task_id=waiting.task_id)
        await held.started.wait()

        assert about(await client.ttl(stream), 50)
        assert about(await client.ttl(status), 50)
        # The new messageId lives as long as its task, not a full lifetime.
        assert about(await client.ttl(message_key("chat-1", reply.message_id)), 50)

        held.release.set()
        await read_all(tasks, waiting.task_id)
        assert about(await client.ttl(stream), 50)
        assert about(await client.ttl(status), 50)

    async def test_a_duplicate_message_id_after_an_early_end_is_not_found(
        self, tasks: Tasks, client: Any, prefix: str
    ) -> None:
        message = user_message()
        result = await tasks.send(hello, message, context_id="chat-1")
        await read_all(tasks, result.task_id)
        stream, status = keys_of(result.task_id)
        claim = message_key("chat-1", message.message_id)
        assert about(await client.ttl(stream), 120)
        assert about(await client.ttl(status), 120)
        await aexpire_now(client, stream)
        await aexpire_now(client, status)
        # The messageId outlives the task that ended early.
        assert about(await client.ttl(claim), 3600)

        extra = Counted()

        with pytest.raises(TaskNotFound):
            await tasks.send(extra, message, context_id="chat-1")

        await settled(tasks)
        assert extra.requests == []
        assert [key async for key in client.scan_iter(match=f"{prefix}:*")] == [claim]
        assert await tasks.get_task(result.task_id) is None


# ---------------------------------------------------------------------------
# Expiry
# ---------------------------------------------------------------------------


class TestExpiry:
    async def test_an_interrupted_task_that_expires_ends_its_readers(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat: a reader sees the expiry at its next read.
        result = await interrupted(tasks)
        stream, status = keys_of(result.task_id)
        reader = await SSEReader.open(tasks, result.task_id)
        await reader.until("INPUT_REQUIRED")
        parsed = asyncio.create_task(read_all(tasks, result.task_id))
        await asyncio.sleep(0.1)
        last_id = reader.frames[-1]["id"]
        assert about(await client.ttl(stream), 3600)

        await aexpire_now(client, stream)
        await aexpire_now(client, status)
        await reader.finished(3)

        # The response ends with no event: the task is not reported lost.
        assert reader.states() == ["WORKING", "INPUT_REQUIRED"]
        assert states(await parsed) == ["WORKING", "INPUT_REQUIRED"]
        with pytest.raises(TaskNotFound) as caught:
            await SSEReader.open(tasks, result.task_id, last_event_id=last_id)
        assert caught.value.status_code == 404
        with pytest.raises(TaskNotFound):
            await read_all(tasks, result.task_id, after=last_id)
        assert await tasks.get_task(result.task_id) is None
        with pytest.raises(TaskNotFound):
            await tasks.cancel(result.task_id)
        with pytest.raises(TaskNotFound):
            await tasks.send(hello, user_message(), task_id=result.task_id)

    async def test_a_working_task_that_expires_stops_its_producer(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat.
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        for key in keys_of(result.task_id):
            await aexpire_now(client, key)
        await asyncio.wait_for(held.cancelled.wait(), 2.5)
        await settled(tasks)

        # Nothing brings the task back.
        for key in keys_of(result.task_id):
            assert not await client.exists(key)


# ---------------------------------------------------------------------------
# SSE
# ---------------------------------------------------------------------------


class TestSSE:
    async def test_frames_are_a2a_stream_responses_with_ids_and_no_event_line(
        self, tasks: Tasks, client: Any
    ) -> None:
        result = await completed(tasks)

        reader = await SSEReader.open(tasks, result.task_id)
        await reader.finished()

        assert reader.status == 200
        assert reader.headers["content-type"].startswith("text/event-stream")
        assert reader.headers["cache-control"] == "no-store"
        head, *frames = reader.frames
        assert list(head) == ["retry"]
        assert "event:" not in reader.text
        assert [list(frame) for frame in frames] == [["id", "data"]] * 4
        raw = await entries(client, result.task_id)
        assert [frame["id"] for frame in frames] == [entry_id for entry_id, _ in raw]
        assert [frame["data"] for frame in frames] == [e[1]["data"] for e in raw]
        events = [response_of(frame) for frame in frames]
        assert events[0].task is not None
        assert events[2].artifact_update is not None
        assert events[2].artifact_update.artifact.parts == [Part(text="hello")]
        assert reader.states() == ["WORKING", "COMPLETED"]

    async def test_a_replay_page_is_one_chunk_and_hides_its_pings(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("answer", [Part(text="a")])
            await write_ping(task)
            await task.artifact("answer", [Part(text="b")], append=True)
            await task.artifact("answer", [Part(text="c")], append=True)
            await write_ping(task)
            await task.artifact("answer", [Part(text="d")], append=True)

        result = await tasks.send(producer, user_message("hi"), context_id="chat-1")
        await read_all(tasks, result.task_id)
        await settled(tasks)
        raw = await entries(client, result.task_id, pings=True)
        pings = [i for i, entry in enumerate(raw) if entry[1]["event"] == EVENT_PING]
        shown = [entry_id for i, (entry_id, _) in enumerate(raw) if i not in pings]
        assert len(pings) == 2 and len(shown) == 7
        assert 0 < pings[0] < pings[1] < len(raw) - 1

        # The whole task fits in one page: one chunk after the retry line.
        reader = await SSEReader.open(tasks, result.task_id)
        await reader.finished()
        retry, replay = reader.chunks
        assert parse_sse(retry) == [{"retry": retry.split()[1]}]
        frames = parse_sse(replay)
        # An entry follows each ping, so no ping has a frame of its own.
        assert [list(frame) for frame in frames] == [["id", "data"]] * 7
        assert [frame["id"] for frame in frames] == shown

        # A page that ends at the second ping: the ping is the last ID of its
        # chunk, so it goes out as an id-only frame.  The first ping, in the
        # middle of the same page, still has none.
        settings_env(stream_replay_page=pings[1] + 1)
        reader = await SSEReader.open(tasks, result.task_id)
        await reader.finished()
        retry, first, second = reader.chunks
        ids = [entry_id for entry_id, _ in raw]
        assert [frame.get("id") for frame in parse_sse(first)] == [
            entry_id for i, entry_id in enumerate(ids[: pings[1] + 1]) if i != pings[0]
        ]
        assert list(parse_sse(first)[-1]) == ["id"]
        assert [frame["id"] for frame in parse_sse(second)] == ids[pings[1] + 1 :]
        assert f"id: {ids[pings[0]]}\n" not in reader.text
        assert reader.events[-1].status_update is not None
        assert [f["data"] for f in reader.frames if "data" in f] == [
            entry[1]["data"] for i, entry in enumerate(raw) if i not in pings
        ]

    async def test_a_reconnect_at_the_terminal_event_gets_204(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await completed(tasks)
        last_id = (await entries(client, result.task_id))[-1][0]

        by_header = await SSEReader.open(tasks, result.task_id, last_event_id=last_id)
        await by_header.finished()
        by_query = await SSEReader.open(tasks, result.task_id, query=f"after={last_id}")
        await by_query.finished()

        assert (by_header.status, by_header.text) == (204, "")
        assert (by_query.status, by_query.text) == (204, "")
        assert await read_all(tasks, result.task_id, after=last_id) == []
        await no_reader_left(tasks, result.task_id, settings_env)

    async def test_a_reconnect_resumes_after_last_event_id(
        self, tasks: Tasks, client: Any
    ) -> None:
        result = await completed(tasks)
        raw = await entries(client, result.task_id)

        reader = await SSEReader.open(
            tasks,
            result.task_id,
            last_event_id=raw[1][0],
            query=f"after={raw[0][0]}",  # the header wins
        )
        await reader.finished()

        frames = [frame for frame in reader.frames if "data" in frame]
        assert [frame["id"] for frame in frames] == [raw[2][0], raw[3][0]]
        assert [
            list(json.loads(e.to_json()))
            for e in await read_all(tasks, result.task_id, after=raw[1][0])
        ] == [["artifactUpdate"], ["statusUpdate"]]

    async def test_a_bad_cursor_is_refused_before_the_first_byte(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await completed(tasks)

        with pytest.raises(StreamInvalidCursor):
            await SSEReader.open(tasks, result.task_id, last_event_id="latest")
        with pytest.raises(StreamCursorAhead):
            await SSEReader.open(tasks, result.task_id, last_event_id="9999999999999-0")
        with pytest.raises(TaskNotFound):
            await SSEReader.open(tasks, f"chat-1-{uuid.uuid4().hex}")
        await no_reader_left(tasks, result.task_id, settings_env)

    async def test_the_response_stays_open_across_an_interrupt(
        self, tasks: Tasks, client: Any, settings_env: Callable[..., None]
    ) -> None:
        result = await tasks.send(ask, user_message(), context_id="chat-1")
        reader = await SSEReader.open(tasks, result.task_id)
        await reader.until("INPUT_REQUIRED")
        await asyncio.sleep(0.2)
        assert not reader.done

        await tasks.send(hello, user_message("eu"), task_id=result.task_id)
        await reader.finished()

        assert reader.states() == ["WORKING", "INPUT_REQUIRED", "WORKING", "COMPLETED"]
        texts = [e.message.text() for e in reader.events if e.message is not None]
        assert texts == ["eu"]
        assert [f["id"] for f in reader.frames if "data" in f] == [
            entry_id for entry_id, _ in await entries(client, result.task_id)
        ]
        await no_reader_left(tasks, result.task_id, settings_env)

    async def test_a_live_reader_gets_each_event_as_it_is_written(
        self, tasks: Tasks
    ) -> None:
        step = asyncio.Event()

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("answer", [Part(text="Hel")])
            await step.wait()
            await task.artifact("answer", [Part(text="lo")], append=True)

        result = await tasks.send(producer, user_message(), context_id="chat-1")
        reader = await SSEReader.open(tasks, result.task_id)
        for _ in range(100):
            if any(e.artifact_update for e in reader.events):
                break
            await asyncio.sleep(0.01)

        assert [e.artifact_update is not None for e in reader.events][-1]
        assert not reader.done
        step.set()
        await reader.finished()
        chunks = [e.artifact_update for e in reader.events if e.artifact_update]
        assert [(c.artifact.parts[0].text, c.append) for c in chunks] == [
            ("Hel", False),
            ("lo", True),
        ]

    async def test_stop_at_interrupt_ends_events_at_a_waiting_task_only(
        self, tasks: Tasks
    ) -> None:
        waiting = await interrupted(tasks)

        assert states(
            await read_all(tasks, waiting.task_id, stop_at_interrupt=True)
        ) == ["WORKING", "INPUT_REQUIRED"]

        await tasks.send(hello, user_message(), task_id=waiting.task_id)
        await read_all(tasks, waiting.task_id)

        # A replay passes the interrupt the task has since left.
        assert states(
            await read_all(tasks, waiting.task_id, stop_at_interrupt=True)
        ) == ["WORKING", "INPUT_REQUIRED", "WORKING", "COMPLETED"]

    async def test_stop_at_interrupt_stops_at_the_interrupt_the_task_is_in(
        self, tasks: Tasks
    ) -> None:
        # The task asks, gets an answer, and asks again.  A read from the
        # start must pass the first question, which the task has left.
        waiting = await interrupted(tasks)
        await tasks.send(ask, user_message("eu"), task_id=waiting.task_id)
        await settled(tasks)

        events = await read_all(tasks, waiting.task_id, stop_at_interrupt=True)

        assert states(events) == [
            "WORKING",
            "INPUT_REQUIRED",
            "WORKING",
            "INPUT_REQUIRED",
        ]
        assert [e.message.text() for e in events if e.message] == ["eu"]

    async def test_a_quiet_producer_pings_and_is_never_reported_lost(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        # Waits past the silence timeout, set to three heartbeats: the
        # tightest setting the SDK accepts.
        other, _ = process()
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        reader = await SSEReader.open(other, result.task_id)
        parsed = asyncio.create_task(read_all(other, result.task_id, timeout=10))

        await asyncio.sleep(4.3)

        assert not reader.done
        task = await other.get_task(result.task_id)
        assert task is not None
        assert task.status.state is TaskState.WORKING
        assert task.metadata is None
        pings = [
            entry
            for entry in await entries(client, result.task_id, pings=True)
            if entry[1]["event"] == EVENT_PING
        ]
        assert len(pings) >= 2
        assert all(fields == {"event": "ping", "data": ""} for _, fields in pings)
        # A ping reaches the client as an id-only frame: it moves the
        # client's Last-Event-ID and dispatches no event.
        id_only = [frame for frame in reader.frames if list(frame) == ["id"]]
        assert len(id_only) >= 2
        assert {frame["id"] for frame in id_only} <= {entry_id for entry_id, _ in pings}
        assert reader.states() == ["WORKING"]

        held.release.set()
        await reader.finished()
        assert reader.states() == ["WORKING", "COMPLETED"]
        assert "event:" not in reader.text
        events = await parsed
        assert [list(json.loads(e.to_json())) for e in events] == [
            ["task"],
            ["statusUpdate"],
            ["statusUpdate"],
        ]
        # A replay hides the pings too.
        replay = await SSEReader.open(other, result.task_id)
        await replay.finished()
        assert len([f for f in replay.frames if "data" in f]) == 3
        assert response_of(replay.frames[-1]).status_update is not None


# ---------------------------------------------------------------------------
# Lost producers
# ---------------------------------------------------------------------------


async def _lease(client: Any, task_id: str) -> int:
    """What is left of the producer's lease, in ms.  Negative: there is none."""
    reply = await client.execute_command(
        "HPTTL", keys_of(task_id)[1], "FIELDS", 1, "alive"
    )
    return int(reply[0])


class TestLease:
    """The ``alive`` field of the status hash: the producer's lease.

    The fixture sets ``task_silence_timeout`` to 3 seconds.  No test here
    waits for it: each sets the field's TTL itself.  Two wait one heartbeat.
    """

    async def test_a_working_task_holds_a_lease_of_the_silence_timeout(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()

        assert 2000 < await _lease(client, result.task_id) <= 3000
        # The lease holds its owner's token.
        fields = await stored(client, result.task_id)
        assert fields["alive"] == fields["owner"]

    async def test_the_keepalive_renews_the_lease_each_heartbeat(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        status = keys_of(result.task_id)[1]
        await client.execute_command("HPEXPIRE", status, 1900, "FIELDS", 1, "alive")
        assert await _lease(client, result.task_id) <= 1900

        async def renewed() -> None:
            while await _lease(client, result.task_id) <= 2000:
                await asyncio.sleep(0.05)

        await asyncio.wait_for(renewed(), 1.8)
        assert 2000 < await _lease(client, result.task_id) <= 3000

    async def test_from_redis_8_0_the_keepalive_renews_with_one_command(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        if await redis_version(client) < (8, 0):
            pytest.skip("the server has no HGETEX: Redis before 8.0")
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        status = keys_of(result.task_id)[1]
        await client.execute_command("HPEXPIRE", status, 1900, "FIELDS", 1, "alive")
        before = await command_calls(client)

        async def renewed() -> None:
            while await _lease(client, result.task_id) <= 2000:
                await asyncio.sleep(0.05)

        await asyncio.wait_for(renewed(), 1.8)

        after = await command_calls(client)
        assert after["hgetex"] > before.get("hgetex", 0)
        # No transaction: the one command read the lease and renewed it.
        assert after.get("exec", 0) == before.get("exec", 0)

    async def test_a_write_does_not_touch_the_status(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        before = await stored(client, result.task_id)
        writer = held.writers[0]

        with commands(client) as redis:
            await writer.artifact("answer", [Part(text="1")])
            await writer.message([Part(text="1")])
            await writer.status([Part(text="1")])

        # Before Redis 8.6 the first write of a process is sent twice: with
        # IDMP, which Redis refuses, then without.
        refused = 0 if await redis_version(client) >= (8, 6) else 1
        assert redis["sent"] == ["XADD"] * (3 + refused)
        assert await stored(client, result.task_id) == before

    async def test_an_expired_lease_reports_the_task_lost_until_the_next_heartbeat(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Waits one heartbeat, of one second.
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        await aexpire_now(client, keys_of(result.task_id)[1], "alive")

        task = await tasks.get_task(result.task_id)

        assert task is not None and task.status.state is TaskState.FAILED
        assert task.metadata == _LOST
        # Nothing was stored: the producer was only stalled, and its
        # keepalive takes the lease again.
        assert await stored_state(client, result.task_id) == "WORKING"

        async def recovered() -> Task:
            while True:
                found = await tasks.get_task(result.task_id)
                assert found is not None
                if found.status.state is TaskState.WORKING:
                    return found
                await asyncio.sleep(0.05)

        task = await asyncio.wait_for(recovered(), 1.8)
        assert task.metadata is None

    @pytest.mark.parametrize("end", ["interrupt", "return", "cancel"])
    async def test_a_task_with_no_producer_holds_no_lease(
        self, end: str, tasks: Tasks, client: Any
    ) -> None:
        if end == "interrupt":
            result = await interrupted(tasks)
        elif end == "return":
            result = await completed(tasks)
        else:
            held = Held()
            result = await tasks.send(held, user_message(), context_id="chat-1")
            await held.started.wait()
            await tasks.cancel(result.task_id)

        assert "alive" not in await stored(client, result.task_id)
        task = await tasks.get_task(result.task_id)
        assert task is not None and task.metadata is None
        assert task.status.state is not TaskState.FAILED

    async def test_a_continued_task_takes_a_new_lease(
        self, tasks: Tasks, client: Any
    ) -> None:
        held = Held()

        async def ask_then_hold(task: TaskWriter, request: TaskRequest) -> None:
            if not request.continuation:
                task.require_input([Part(text="Which region?")])
                return
            await held(task, request)

        waiting = await interrupted(tasks, producer=ask_then_hold)
        assert await _lease(client, waiting.task_id) < 0

        await tasks.send(ask_then_hold, user_message("eu"), task_id=waiting.task_id)
        await held.started.wait()

        assert 2000 < await _lease(client, waiting.task_id) <= 3000


@pytest.fixture()
async def read_only_client(client: Any) -> AsyncIterator[Any]:
    """A client whose ACL user may not run a write command."""
    name = f"reader-{uuid.uuid4().hex[:8]}"
    await client.execute_command(
        "ACL", "SETUSER", name, "on", ">secret", "~*", "&*", "+@all", "-@write"
    )
    reader = async_redis.Redis.from_url(
        REDIS_URL,
        username=name,
        password="secret",  # noqa: S106
        decode_responses=True,
        protocol=3,
    )
    try:
        yield reader
    finally:
        await reader.aclose()
        await client.execute_command("ACL", "DELUSER", name)


class TestReaderAcl:
    async def test_a_user_with_only_the_reader_commands_can_read_a_task(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The commands the guide lists for a process that only serves task
        # readers: the stream reader's, two more for sse() and events(), and
        # one more for get_task().
        result = await completed(tasks)
        name = f"task-reader-{uuid.uuid4().hex[:8]}"
        await client.execute_command(
            "ACL", "SETUSER", name, "on", ">secret", "~*", "-@all",
            "+xread", "+xrange", "+xinfo|stream", "+type", "+multi", "+exec",
            "+hget", "+exists",
            "+hmget",
        )  # fmt: skip
        narrow = async_redis.Redis.from_url(
            REDIS_URL,
            username=name,
            password="secret",  # noqa: S106
            decode_responses=True,
        )
        reader = Tasks(RedisStreams(lambda: narrow), lambda: narrow)
        try:
            assert states(await read_all(reader, result.task_id)) == [
                "WORKING",
                "COMPLETED",
            ]
            sse = await SSEReader.open(reader, result.task_id)
            await sse.finished(2)
            assert sse.states() == ["WORKING", "COMPLETED"]
            task = await reader.get_task(
                result.task_id, include_artifacts=True, history_length=None
            )
            assert task is not None and task.status.state is TaskState.COMPLETED
            assert task.artifacts is not None and task.history is not None
            # The user really is that narrow: it cannot write or cancel.
            with pytest.raises(StreamStoreError):
                await reader.cancel(result.task_id)
        finally:
            await narrow.aclose()
            await client.execute_command("ACL", "DELUSER", name)


class TestLostProducer:
    async def test_a_dead_producer_is_reported_lost_and_no_reader_writes(
        self, tasks: Tasks, client: Any, process: Process, read_only_client: Any
    ) -> None:
        # Waits out the silence timeout once, for three tasks at a time: one
        # whose producer died, one that waits for input, and one that
        # expired while it worked.
        with pytest.raises(NoPermissionError):
            await read_only_client.set("any-key", "1")
        readers, _ = process(read_only_client)
        dead, _ = process()
        held = Held()
        lost = await dead.send(held, user_message(), context_id="chat-lost")
        await held.started.wait()
        cut_off(dead)  # the process is gone, mid-task
        waiting = await interrupted(tasks, "chat-waiting")
        gone = await tasks.send(Held(), user_message(), context_id="chat-gone")
        before = (
            await entries(client, lost.task_id, pings=True),
            await stored(client, lost.task_id),
        )

        one = await SSEReader.open(readers, lost.task_id)
        two = await SSEReader.open(readers, lost.task_id)
        parsed = asyncio.create_task(read_all(readers, lost.task_id, timeout=8))
        patient = await SSEReader.open(readers, waiting.task_id)
        orphan = await SSEReader.open(readers, gone.task_id)
        for key in keys_of(gone.task_id):
            await aexpire_now(client, key)
        began = time.monotonic()
        await one.finished(6)
        await two.finished(6)
        waited = time.monotonic() - began

        # Not before the silence timeout of 3 s.  The upper bound is loose:
        # finished(6) above is the hard limit.
        assert 2.5 < waited < 6
        reports = [one.frames[-1], two.frames[-1]]
        for frame in reports:
            # The update is not stored, so it has no id: a reconnect resumes
            # from the last real entry.
            assert list(frame) == ["data"]
        updates = [response_of(frame).status_update for frame in reports]
        updates.append((await parsed)[-1].status_update)
        for update in updates:
            assert update is not None
            assert update.status.state is TaskState.FAILED
            assert update.metadata == _LOST
            assert (update.task_id, update.context_id) == (lost.task_id, "chat-lost")
            assert update.status.message is not None
            assert update.status.message.message_id == f"lost-{lost.task_id}"
        assert one.states() == two.states() == ["WORKING", "FAILED"]

        # get_task() reports the same, from the lease Redis let expire.
        task = None
        for _ in range(30):
            task = await readers.get_task(lost.task_id)
            assert task is not None
            if task.status.state is TaskState.FAILED:
                break
            await asyncio.sleep(0.1)
        assert task is not None
        assert task.status.state is TaskState.FAILED
        assert task.metadata == _LOST
        assert task.status.message is not None
        assert task.status.message.message_id == f"lost-{lost.task_id}"

        # No reader wrote: the task is stored as its producer left it, but
        # for the lease, which ran out by itself.
        after = await stored(client, lost.task_id)
        assert before[1]["alive"] == before[1]["owner"] and "alive" not in after
        assert before == (
            await entries(client, lost.task_id, pings=True),
            {**after, "alive": before[1]["owner"]},
        )
        assert after["state"] == "TASK_STATE_WORKING"

        # A task that waits for input has no producer by design.
        assert not patient.done
        assert patient.states() == ["WORKING", "INPUT_REQUIRED"]
        task = await readers.get_task(waiting.task_id)
        assert task is not None
        assert task.status.state is TaskState.INPUT_REQUIRED
        assert task.metadata is None
        await patient.close()

        # A task that expired ends its readers, and is not reported lost.
        await orphan.finished(3)
        assert orphan.states() == ["WORKING"]

    async def test_a_redis_outage_longer_than_the_timeout_is_not_a_lost_producer(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        # Waits past the silence timeout.  Redis is out for the producer and
        # the reader alike: silence then proves nothing.  The outage is
        # simulated: both clients raise ConnectionError for every command,
        # and no connection is dropped.
        other, other_client = process()
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        await held.started.wait()
        reader = await SSEReader.open(other, result.task_id)
        await reader.until("WORKING")

        with commands(client, other_client) as redis:
            redis["down"] = True
            await asyncio.sleep(3.6)
            redis["down"] = False
            await asyncio.sleep(1.6)

        assert not reader.done
        assert reader.states() == ["WORKING"]
        assert not held.cancelled.is_set()
        task = await other.get_task(result.task_id)
        assert task is not None
        assert task.status.state is TaskState.WORKING
        held.release.set()
        await reader.finished()
        assert reader.states() == ["WORKING", "COMPLETED"]


# ---------------------------------------------------------------------------
# get_task()
# ---------------------------------------------------------------------------


class TestGetTask:
    async def test_the_status_is_one_plain_read(
        self, tasks: Tasks, client: Any
    ) -> None:
        result = await interrupted(tasks)

        with commands(client) as redis:
            task = await tasks.get_task(result.task_id)
            by_default = list(redis["sent"])
            await tasks.get_task(result.task_id, context_id="chat-1")
            await tasks.get_task(result.task_id, history_length=0)
            cheap = list(redis["sent"])
            await tasks.get_task(result.task_id, include_artifacts=True)
            with_artifacts = redis["sent"][len(cheap) :]

        assert by_default == ["HMGET"]
        assert cheap == ["HMGET"] * 3
        assert with_artifacts == ["HMGET", "XRANGE"]
        assert task is not None
        assert (task.id, task.context_id) == (result.task_id, "chat-1")
        assert task.status.state is TaskState.INPUT_REQUIRED
        assert task.status.message is not None
        assert task.status.message.text() == "Which region?"
        assert task.status.timestamp is not None
        assert (task.artifacts, task.history, task.metadata) == (None, None, None)

    async def test_an_unknown_task_is_none(self, tasks: Tasks) -> None:
        assert await tasks.get_task(f"chat-1-{uuid.uuid4().hex}") is None

    async def test_a_working_task_reports_working(self, tasks: Tasks) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")

        task = await tasks.get_task(result.task_id)

        assert task is not None
        assert task.status.state is TaskState.WORKING
        assert task.metadata is None

    async def test_artifacts_are_joined_in_order_up_to_the_terminal_entry(
        self,
        tasks: Tasks,
        client: Any,
        settings_env: Callable[..., None],
    ) -> None:
        settings_env(stream_replay_page=2)  # the read takes several pages

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("answer", [Part(text="Hel")], name="Answer")
            await task.artifact("table", [Part(data={"rows": 1})])
            await task.artifact("answer", [Part(text="lo, ")], append=True)
            await task.message([Part(text="Almost done.")])
            await task.artifact("table", [Part(data={"rows": 2})])  # replaces
            await task.artifact(
                "answer", [Part(text="world")], append=True, last_chunk=True
            )

        result = await tasks.send(producer, user_message("hi"), context_id="chat-1")
        await read_all(tasks, result.task_id)
        # Entries after the terminal one are not the task's.
        late = TaskArtifactUpdateEvent(
            task_id=result.task_id,
            context_id="chat-1",
            artifact=A2AArtifact(artifact_id="answer", parts=[Part(text="!!!")]),
            append=True,
        )
        stream = keys_of(result.task_id)[0]
        await client.xadd(
            stream,
            {
                "event": "artifact-update",
                "data": StreamResponse(artifact_update=late).to_json(),
            },
        )
        await client.xadd(
            stream,
            {
                "event": "message",
                "data": StreamResponse(message=user_message("late")).to_json(),
            },
        )

        task = await tasks.get_task(
            result.task_id, include_artifacts=True, history_length=None
        )

        assert task is not None
        assert task.status.state is TaskState.COMPLETED
        assert task.artifacts is not None
        assert [a.artifact_id for a in task.artifacts] == ["answer", "table"]
        assert task.artifacts[0].name == "Answer"
        assert task.artifacts[0].parts == [
            Part(text="Hel"),
            Part(text="lo, "),
            Part(text="world"),
        ]
        assert task.artifacts[1].parts == [Part(data={"rows": 2})]
        assert task.history is not None
        assert [m.text() for m in task.history] == ["hi", "Almost done."]

    async def test_history_length_returns_the_newest_messages(
        self, tasks: Tasks
    ) -> None:
        async def talks(task: TaskWriter, request: TaskRequest) -> None:
            await task.message([Part(text=f"agent to {request.message.text()}")])
            if not request.continuation:
                task.require_input([Part(text="Which region?")])

        waiting = await interrupted(tasks, producer=talks)
        await tasks.send(talks, user_message("eu"), task_id=waiting.task_id)
        await read_all(tasks, waiting.task_id)
        everything = ["hi", "agent to hi", "eu", "agent to eu"]

        async def history(length: int | None) -> Any:
            task = await tasks.get_task(waiting.task_id, history_length=length)
            assert task is not None
            assert task.artifacts is None
            return task.history and [message.text() for message in task.history]

        assert await history(0) is None
        assert await history(None) == everything
        assert await history(1) == everything[-1:]
        assert await history(3) == everything[-3:]
        assert await history(4) == everything
        assert await history(50) == everything
        full = await tasks.get_task(waiting.task_id, history_length=None)
        assert full is not None and full.history is not None
        assert [m.role for m in full.history] == [
            Role.USER,
            Role.AGENT,
            Role.USER,
            Role.AGENT,
        ]

    async def test_artifacts_of_a_working_task_are_those_written_so_far(
        self, tasks: Tasks
    ) -> None:
        held = Held()

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("answer", [Part(text="Hel")])
            await held(task, request)

        result = await tasks.send(producer, user_message(), context_id="chat-1")
        await held.started.wait()

        task = await tasks.get_task(result.task_id, include_artifacts=True)

        assert task is not None
        assert task.status.state is TaskState.WORKING
        assert task.artifacts is not None
        assert [a.parts for a in task.artifacts] == [[Part(text="Hel")]]


# ---------------------------------------------------------------------------
# Shutdown
# ---------------------------------------------------------------------------


class TestShutdown:
    async def test_running_producers_end_canceled(
        self, tasks: Tasks, client: Any, process: Process
    ) -> None:
        other, _ = process()
        waiting = await interrupted(tasks, "chat-waiting")
        stopped: list[str] = []

        async def note(task: TaskWriter) -> None:
            stopped.append(task.task_id)

        held = Held(on_cancel=note)
        results = [
            await tasks.send(held, user_message(), context_id=f"chat-{n}")
            for n in range(3)
        ]
        reader = await SSEReader.open(other, results[0].task_id)
        await reader.until("WORKING")

        began = time.monotonic()
        await tasks.aclose()
        waited = time.monotonic() - began

        # At once, not after the grace period of 5 s.  Loose, for a slow runner.
        assert waited < 4
        # Every producer was cancelled, and none still runs.
        assert sorted(stopped) == sorted(result.task_id for result in results)
        await settled(tasks, 1)
        for result in results:
            assert kinds(await entries(client, result.task_id, pings=True)) == [
                "task",
                "WORKING",
                "CANCELED",
            ]
            assert await stored_state(client, result.task_id) == "CANCELED"
        # Readers get the end at once, not a lost producer after a timeout.
        await reader.finished(2)
        assert reader.states() == ["WORKING", "CANCELED"]
        # A task with no producer is left as it is.
        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"
        with pytest.raises(StreamStoreError, match="shutting down"):
            await tasks.send(hello, user_message(), context_id="chat-1")
        with pytest.raises(StreamStoreError, match="shutting down"):
            await tasks.send(hello, user_message(), task_id=waiting.task_id)
        assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"

    @pytest.mark.parametrize("kind", ["new", "continuation"])
    async def test_a_send_that_overlaps_shutdown_starts_no_producer(
        self, kind: str, tasks: Tasks, client: Any, prefix: str
    ) -> None:
        ran: list[TaskRequest] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            ran.append(request)
            await asyncio.Event().wait()

        if kind == "new":
            change, options = "send_new", {"context_id": "chat-1"}
        else:
            waiting = await interrupted(tasks)
            change, options = "send_continue", {"task_id": waiting.task_id}
        with tap_change(client, change, hold_before=1) as tap:
            send = asyncio.create_task(tasks.send(producer, user_message(), **options))
            await asyncio.wait_for(tap.entered.wait(), 3)
            close = asyncio.create_task(tasks.aclose())
            await asyncio.sleep(0.1)
            assert not close.done()  # shutdown waits for the send
            tap.release.set()
            outcome = (await asyncio.gather(send, return_exceptions=True))[0]
            await asyncio.wait_for(close, 3)

        await settled(tasks, 1)
        assert ran == []
        if isinstance(outcome, SendResult):
            # The task exists, so it must not be left working with no producer.
            assert kinds(await entries(client, outcome.task_id))[-1] == "CANCELED"
            assert await stored_state(client, outcome.task_id) == "CANCELED"
        else:
            assert isinstance(outcome, StreamStoreError)
            streams = [
                key
                async for key in client.scan_iter(match=f"{prefix}:*:task:*")
                if kind == "new"
            ]
            assert streams == []
            if kind == "continuation":
                assert await stored_state(client, waiting.task_id) == "INPUT_REQUIRED"

    async def test_shutdown_survives_a_lost_cancel(
        self, tasks: Tasks, client: Any
    ) -> None:
        # On Python 3.10 and 3.11 a cancel can be lost inside a socket write.
        # Shutdown repeats it, so the producer still ends as CANCELED.
        started = asyncio.Event()
        lost: list[str] = []

        async def loses_one_cancel(task: TaskWriter, request: TaskRequest) -> None:
            started.set()
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                lost.append("cancel")  # swallowed, as a lost one would be
            await asyncio.sleep(3600)

        result = await tasks.send(loses_one_cancel, user_message(), context_id="chat-1")
        await started.wait()

        await asyncio.wait_for(tasks.aclose(), 4)

        assert lost == ["cancel"]
        assert await stored_state(client, result.task_id) == "CANCELED"

    async def test_shutdown_right_after_a_send_still_ends_the_task(
        self, tasks: Tasks, client: Any
    ) -> None:
        # The producer's asyncio task exists but has not run yet.  Cancelled
        # at once, it would never write its last state.
        ran: list[str] = []

        async def producer(task: TaskWriter, request: TaskRequest) -> None:
            ran.append("started")
            await asyncio.sleep(3600)

        result = await tasks.send(producer, user_message(), context_id="chat-1")
        assert ran == []

        await tasks.aclose()

        assert ran == ["started"]
        assert await stored_state(client, result.task_id) == "CANCELED"

    async def test_shutdown_gives_up_on_a_producer_that_never_stops(
        self,
        tasks: Tasks,
        client: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        # A producer that swallows every cancel must not hold the shutdown,
        # and the pool close after it, for ever.  The grace period is cut
        # from 5 s for the test.
        shutdown_grace(monkeypatch, 0.6)
        started, let_go = asyncio.Event(), asyncio.Event()

        async def deaf(task: TaskWriter, request: TaskRequest) -> None:
            started.set()
            while not let_go.is_set():
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    pass

        result = await tasks.send(deaf, user_message(), context_id="chat-1")
        await started.wait()
        try:
            began = time.monotonic()
            with caplog.at_level("WARNING", logger="redis_fastapi.task_backend"):
                await tasks.aclose()
            waited = time.monotonic() - began

            assert 0.5 < waited < 4
            assert any("did not stop" in r.getMessage() for r in caplog.records)
            # Nothing ended the task: its readers will see the producer as lost.
            assert await stored_state(client, result.task_id) == "WORKING"
        finally:
            let_go.set()  # the fixture's own shutdown can now stop it

    async def test_tasks_work_again_after_a_new_startup(self, tasks: Tasks) -> None:
        await tasks.aclose()
        start_again(tasks)

        result = await completed(tasks)

        assert result.created


# ---------------------------------------------------------------------------
# Task IDs
# ---------------------------------------------------------------------------


class TestEvents:
    async def test_every_check_runs_at_the_await(
        self, tasks: Tasks, settings_env: Callable[..., None]
    ) -> None:
        # Before any event is asked for, so a WebSocket handler can refuse a
        # connection before it accepts it.
        with pytest.raises(TaskInvalidId):
            await tasks.events("not-a-task-id")
        with pytest.raises(TaskNotFound):
            await tasks.events("chat-1-" + "0" * 32)
        result = await completed(tasks)
        with pytest.raises(StreamCursorAhead):
            await tasks.events(result.task_id, after="9999999999999-0")
        with pytest.raises(StreamInvalidCursor):
            await tasks.events(result.task_id, after="soon")

        settings_env(stream_max_readers=1)
        async with await tasks.events(result.task_id):
            with pytest.raises(StreamCapacityExceeded):
                await tasks.events(result.task_id)  # the one slot is taken

    async def test_leaving_early_frees_the_slot_at_once(
        self, tasks: Tasks, settings_env: Callable[..., None]
    ) -> None:
        held = Held()
        result = await tasks.send(held, user_message(), context_id="chat-1")
        settings_env(stream_max_readers=1)

        async with await tasks.events(result.task_id) as events:
            first = await events.__anext__()
            assert first.task is not None  # left after one event of a live task

        again = await tasks.events(result.task_id)  # the slot is free
        # One that is never iterated is closed the same way.
        await again.aclose()
        await again.aclose()  # safe to call twice
        async with await tasks.events(result.task_id):
            pass
        held.release.set()

    async def test_a_cursor_at_the_terminal_entry_gives_no_events(
        self, tasks: Tasks, client: Any
    ) -> None:
        # As sse() answers 204 there: the read is over before it starts.
        result = await completed(tasks)
        terminal_id = (await entries(client, result.task_id))[-1][0]

        async with await tasks.events(result.task_id, after=terminal_id) as events:
            assert [event async for event in events] == []

    def test_a_websocket_route_refuses_before_it_accepts(
        self, sync_client: sync_redis.Redis
    ) -> None:
        app = _app(hello)

        @app.websocket("/tasks/{task_id}/ws")
        async def ws(websocket: WebSocket, task_id: str, tasks: TasksDep) -> None:
            try:
                events = await tasks.events(task_id)
            except TaskNotFound:
                await websocket.close(code=4404)  # refused: never accepted
                return
            async with events:
                await websocket.accept()
                async for event in events:
                    await websocket.send_text(event.to_json())
            await websocket.close()

        body = {"messageId": "m1", "parts": [{"text": "hi"}]}
        with TestClient(app) as http:
            task_id = http.post("/chats/chat-1/messages", json=body).json()["taskId"]
            with pytest.raises(WebSocketDisconnect) as refused:
                with http.websocket_connect("/tasks/chat-1-" + "0" * 32 + "/ws"):
                    pass
            assert refused.value.code == 4404

            with http.websocket_connect(f"/tasks/{task_id}/ws") as socket:
                received = []
                with pytest.raises(WebSocketDisconnect):
                    while True:
                        received.append(json.loads(socket.receive_text()))
            assert "task" in received[0]
            assert received[-1]["statusUpdate"]["status"]["state"] == (
                "TASK_STATE_COMPLETED"
            )


class TestTaskIds:
    @pytest.mark.parametrize(
        "context",
        [
            "team-a.chat-42_x",
            "0f8fad5b-d9cb-469f-a165-70867728950e",
            "a.b",
            "-.-",
        ],
    )
    async def test_every_call_works_from_the_task_id_alone(
        self, context: str, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks, context)
        task_id = waiting.task_id
        assert task_id.startswith(f"{context}-")
        assert context_of(task_id) == context

        found = await tasks.get_task(task_id)
        assert found is not None
        assert (found.id, found.context_id) == (task_id, context)
        assert found.status.state is TaskState.INPUT_REQUIRED

        continued = await tasks.send(hello, user_message("eu"), task_id=task_id)
        assert continued == SendResult(task_id, context, True)

        events = await read_all(tasks, task_id)
        assert states(events)[-1] == "COMPLETED"
        reader = await SSEReader.open(tasks, task_id)
        await reader.finished()
        assert reader.events == events

        other = await tasks.send(Held(), user_message(), context_id=context)
        canceled = await tasks.cancel(other.task_id)
        assert (canceled.id, canceled.context_id) == (other.task_id, context)
        assert await stored_state(client, other.task_id) == "CANCELED"

    async def test_the_right_context_id_passes_and_a_wrong_one_does_not(
        self, tasks: Tasks, client: Any
    ) -> None:
        waiting = await interrupted(tasks, "team-a.chat-42")
        task_id = waiting.task_id

        found = await tasks.get_task(task_id, context_id="team-a.chat-42")
        assert found is not None
        assert await read_all(
            tasks, task_id, context_id="team-a.chat-42", stop_at_interrupt=True
        )
        reader = await SSEReader.open(tasks, task_id, context_id="team-a.chat-42")
        await reader.until("INPUT_REQUIRED")
        await reader.close()

        with commands(client) as redis:
            for wrong in ("team-a.chat-4", "team-a", "chat-42", "team-a.chat-42-"):
                assert await tasks.get_task(task_id, context_id=wrong) is None
                with pytest.raises(TaskNotFound):
                    await tasks.cancel(task_id, context_id=wrong)
                with pytest.raises(TaskNotFound):
                    await tasks.send(
                        hello, user_message(), task_id=task_id, context_id=wrong
                    )
                with pytest.raises(TaskNotFound):
                    await read_all(tasks, task_id, context_id=wrong)
                with pytest.raises(TaskNotFound):
                    await SSEReader.open(tasks, task_id, context_id=wrong)
            for malformed in ("team-a.chat-42", task_id[:-1], task_id + "0"):
                with pytest.raises(TaskInvalidId):
                    await tasks.get_task(malformed)
                with pytest.raises(TaskInvalidId):
                    await tasks.cancel(malformed)
            sent = list(redis["sent"])

        assert sent == []  # answered before any Redis call
        assert await stored_state(client, task_id) == "INPUT_REQUIRED"

        result = await tasks.send(
            hello, user_message(), task_id=task_id, context_id="team-a.chat-42"
        )
        assert result.created
        await read_all(tasks, task_id)
        with pytest.raises(TaskNotCancelable):
            await tasks.cancel(task_id, context_id="team-a.chat-42")


# ---------------------------------------------------------------------------
# Other clients
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Findings of the review panel that were fixed: correctness and security
# ---------------------------------------------------------------------------
#
# Each test showed a finding of specs/resumable-streams-sse-review.md and
# failed until the fix.  They stay as regression tests.


class _ProviderError(Exception):
    code = "insufficient_quota_org_4711"


class TestReviewFindings:
    async def test_a_part_takes_raw_bytes_as_they_are(self, tasks: Tasks) -> None:
        # Fixed, so no longer marked.  ``raw`` is base64 in JSON only: bytes
        # from Python go into the stream and come back unchanged.
        async def attach(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("file", [Part(raw=b"hello")])

        result = await tasks.send(attach, user_message(), context_id="chat-1")
        await read_all(tasks, result.task_id)

        task = await tasks.get_task(result.task_id, include_artifacts=True)
        assert task is not None and task.status.state is TaskState.COMPLETED
        assert task.artifacts is not None
        assert task.artifacts[0].parts[0].raw == b"hello"

    async def test_a2a_fields_the_models_do_not_list_survive_a_round_trip(
        self, tasks: Tasks
    ) -> None:
        # Fixed, so no longer marked: the producer, the stream and the
        # task's history all carry a field the SDK does not declare.
        message = Message.model_validate(
            {
                "messageId": uuid.uuid4().hex,
                "parts": [{"text": "And the invoice?"}],
                "referenceTaskIds": ["chat-1-" + "0" * 32],
            }
        )
        reference = message.model_extra
        seen: list[Any] = []

        async def note(task: TaskWriter, request: TaskRequest) -> None:
            seen.append(request.message.model_extra)

        result = await tasks.send(note, message, context_id="chat-1")
        events = await read_all(tasks, result.task_id)

        assert seen == [reference]  # the producer
        assert events[0].task is not None and events[0].task.history is not None
        assert events[0].task.history[0].model_extra == reference  # readers
        task = await tasks.get_task(result.task_id, history_length=None)
        assert task is not None and task.history is not None
        assert task.history[0].model_extra == reference  # the stored history

    def test_a_message_without_parts_is_refused(
        self, sync_client: sync_redis.Redis, prefix: str
    ) -> None:
        # A2A requires ``parts``: the body is a 422, and no task is created.
        with TestClient(_app(hello)) as http:
            response = http.post("/chats/chat-1/messages", json={"messageId": "m1"})
        assert response.status_code == 422
        assert list(sync_client.scan_iter(match=f"{prefix}:a2a:*")) == []

    def test_a_message_too_large_is_a_client_error(
        self, sync_client: sync_redis.Redis, prefix: str
    ) -> None:
        # Fixed, so no longer marked: 413 with a stable code, and no task.
        body = {"messageId": "m1", "parts": [{"text": "x" * 70_000}]}
        with TestClient(_app(hello)) as http:
            response = http.post("/chats/chat-1/messages", json=body)
        assert response.status_code == 413
        assert response.json()["code"] == "task_message_too_large"
        assert list(sync_client.scan_iter(match=f"{prefix}:a2a:*")) == []

    async def test_a_client_cannot_choose_the_context_of_a_new_task(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Fixed, so no longer marked.  The application passes no context, as
        # a route without one in its path would, and the client's message
        # names another user's.  Nothing is created there.
        message = user_message("hi", context_id="another-users-chat")
        with pytest.raises(TaskInvalidId):
            await tasks.send(hello, message)
        assert [
            key async for key in client.scan_iter(match="*another-users-chat*")
        ] == []

        # Without a context in the message, the SDK generates one.
        result = await tasks.send(hello, user_message("hi"))
        await settled(tasks)
        assert result.context_id != "another-users-chat"
        assert context_of(result.task_id) == result.context_id

    async def test_a_third_party_error_code_does_not_reach_readers(
        self, tasks: Tasks, client: Any
    ) -> None:
        # Fixed, so no longer marked.  A provider's SDK raises an error with
        # a ``code`` and a message of its own; readers get neither.
        async def call_provider(task: TaskWriter, request: TaskRequest) -> None:
            raise _ProviderError("quota exhausted for org 4711")

        result = await tasks.send(call_provider, user_message(), context_id="chat-1")
        events = await read_all(tasks, result.task_id)

        failed = events[-1].status_update
        assert failed is not None and failed.status.state is TaskState.FAILED
        assert failed.metadata == {"redisFastapi": {"code": "producer_error"}}
        assert failed.status.message is not None
        assert failed.status.message.text() == "The agent failed."
        stored = json.dumps(await entries(client, result.task_id))
        assert "insufficient_quota" not in stored and "4711" not in stored


@pytest.mark.parametrize("kind", ["resp2", "bytes"])
async def test_the_lifecycle_works_on_other_reply_modes(
    kind: str, process: Process, client: Any
) -> None:
    if kind == "resp2":
        other_client = stream_client(protocol=2)
    else:
        other_client = async_redis.Redis.from_url(REDIS_URL, decode_responses=False)
    tasks, _ = process(other_client)

    async def producer(task: TaskWriter, request: TaskRequest) -> None:
        await task.artifact("answer", [Part(text="hé")])
        if not request.continuation:
            task.require_input([Part(text="Which region?")])

    message = user_message("hi")
    waiting = await tasks.send(producer, message, context_id="chat-1")
    await read_all(tasks, waiting.task_id, stop_at_interrupt=True)
    assert await tasks.send(producer, message, context_id="chat-1") == SendResult(
        waiting.task_id, "chat-1", False
    )
    reader = await SSEReader.open(tasks, waiting.task_id)
    await tasks.send(producer, user_message("eu"), task_id=waiting.task_id)
    await reader.finished()

    assert reader.states() == ["WORKING", "INPUT_REQUIRED", "WORKING", "COMPLETED"]
    task = await tasks.get_task(
        waiting.task_id, include_artifacts=True, history_length=None
    )
    assert task is not None
    assert task.status.state is TaskState.COMPLETED
    assert task.artifacts is not None
    assert task.artifacts[0].parts == [Part(text="hé")]
    assert task.history is not None
    assert [m.text() for m in task.history] == ["hi", "eu"]
    with pytest.raises(TaskNotCancelable):
        await tasks.cancel(waiting.task_id)
    held = Held()
    running = await tasks.send(held, user_message(), context_id="chat-1")
    await held.started.wait()
    assert (await tasks.cancel(running.task_id)).status.state is TaskState.CANCELED
    await settled(tasks)
    assert await stored_state(client, running.task_id) == "CANCELED"


# ---------------------------------------------------------------------------
# Through a FastAPI app
# ---------------------------------------------------------------------------


def _app(producer: Any) -> FastAPI:
    app = FastAPI()
    FastAPIRedis(app).lifespan().tasks()

    @app.post("/chats/{chat_id}/messages")
    async def send(chat_id: str, message: Message, tasks: TasksDep) -> Any:
        result = await tasks.send(producer, message, context_id=chat_id)
        return {"taskId": result.task_id, "created": result.created}

    @app.post("/tasks/{task_id}/messages")
    async def reply(task_id: str, message: Message, tasks: TasksDep) -> Any:
        result = await tasks.send(producer, message, task_id=task_id)
        return {"taskId": result.task_id, "created": result.created}

    @app.get("/tasks/{task_id}")
    async def get(task_id: str, tasks: TasksDep) -> Task | None:
        return await tasks.get_task(task_id, include_artifacts=True)

    @app.get("/tasks/{task_id}/events")
    async def events(task_id: str, request: Request, tasks: TasksDep) -> Any:
        return await tasks.sse(task_id, request=request)

    @app.post("/tasks/{task_id}/cancel")
    async def cancel(task_id: str, tasks: TasksDep) -> Task:
        return await tasks.cancel(task_id)

    return app


@pytest.fixture()
def sync_client(prefix: str) -> Iterator[sync_redis.Redis]:
    """A sync client, for a test whose app runs on another loop."""
    redis = sync_redis.Redis.from_url(REDIS_URL, decode_responses=True)
    yield redis
    for key in redis.scan_iter(match=f"{prefix}:*"):
        redis.delete(key)
    redis.close()


class TestApp:
    def test_the_routes_of_an_application(self, sync_client: sync_redis.Redis) -> None:
        body = {"messageId": "m1", "parts": [{"text": "Why is checkout slow?"}]}

        with TestClient(_app(hello)) as http:
            sent = http.post("/chats/chat-1/messages", json=body)
            task_id = sent.json()["taskId"]
            stream = http.get(f"/tasks/{task_id}/events")
            again = http.post("/chats/chat-1/messages", json=body)
            task = http.get(f"/tasks/{task_id}")
            frames = [f for f in parse_sse(stream.text) if "data" in f]
            done = http.get(
                f"/tasks/{task_id}/events", headers={"Last-Event-ID": frames[-1]["id"]}
            )
            cancel = http.post(f"/tasks/{task_id}/cancel")
            late = http.post(
                f"/tasks/{task_id}/messages",
                json={"messageId": "m2", "parts": [{"text": "hi"}]},
            )
            conflict = http.post(
                f"/tasks/{task_id}/messages",
                json={"messageId": "m1", "parts": [{"text": "hi"}]},
            )
            unknown = http.get(f"/tasks/chat-1-{uuid.uuid4().hex}/events")
            missing = http.get(f"/tasks/chat-1-{uuid.uuid4().hex}")
            malformed = http.get("/tasks/not-a-task/events")
            bad_message = http.post(
                "/chats/chat-1/messages",
                json={"messageId": "a:b", "parts": [{"text": "hi"}]},
            )

        assert sent.json() == {"taskId": task_id, "created": True}
        assert again.json() == {"taskId": task_id, "created": False}
        assert stream.status_code == 200
        assert stream.headers["content-type"].startswith("text/event-stream")
        assert "event:" not in stream.text
        events = [response_of(frame) for frame in frames]
        assert states(events) == ["WORKING", "COMPLETED"]
        assert task.json() == {
            "id": task_id,
            "contextId": "chat-1",
            "status": task.json()["status"],
            "artifacts": [{"artifactId": "answer", "parts": [{"text": "hello"}]}],
        }
        assert task.json()["status"]["state"] == "TASK_STATE_COMPLETED"
        assert (done.status_code, done.text) == (204, "")
        assert (cancel.status_code, cancel.json()["code"]) == (
            409,
            "task_not_cancelable",
        )
        assert (late.status_code, late.json()["code"]) == (409, "task_not_interrupted")
        # The same messageId, sent again to its own task, is a retried send.
        assert conflict.json() == {"taskId": task_id, "created": False}
        assert (unknown.status_code, unknown.json()["code"]) == (404, "task_not_found")
        assert (missing.status_code, missing.json()) == (200, None)
        assert (malformed.status_code, malformed.json()["code"]) == (
            422,
            "invalid_task_id",
        )
        assert (bad_message.status_code, bad_message.json()["code"]) == (
            422,
            "invalid_task_id",
        )

    def test_the_lifespan_cancels_running_producers_at_shutdown(
        self, sync_client: sync_redis.Redis
    ) -> None:
        async def forever(task: TaskWriter, request: TaskRequest) -> None:
            await task.artifact("answer", [Part(text="Hel")])
            await asyncio.Event().wait()

        with TestClient(_app(forever)) as http:
            task_id = http.post(
                "/chats/chat-1/messages",
                json={"messageId": "m1", "parts": [{"text": "hi"}]},
            ).json()["taskId"]
            stream, status = keys_of(task_id)
            for _ in range(100):
                if sync_client.xlen(stream) >= 3:
                    break
                time.sleep(0.01)
            assert sync_client.hget(status, "state") == "TASK_STATE_WORKING"

        assert sync_client.hget(status, "state") == "TASK_STATE_CANCELED"
        last = sync_client.xrevrange(stream, count=1)[0][1]
        assert last["state"] == "TASK_STATE_CANCELED"
        assert about(sync_client.ttl(stream), 120)
